use anyhow::{anyhow, Result};
use rand::Rng;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use crate::config::Settings;
use crate::db::{FrontierEntry, FrontierOp};
use crate::duolingo::{backoff_ms, DuolingoClient};
use crate::model::{Friend, Profile};
use crate::state::AppState;

#[derive(Clone, Debug)]
struct QueueItem {
    username: String,
    depth: u32,
    user_id_hint: Option<String>,
    retries: u32,
    seq: i64,
}

/// Incremental checkpoint operations collected since the last flush.
struct PendingCheckpoint {
    ops: Vec<FrontierOp>,
    next_seq: i64,
    min_seq: i64,
    crawled_delta: u64,
    reserved: Vec<String>,
}

impl PendingCheckpoint {
    fn new(first_seq: i64) -> Self {
        Self { ops: Vec::new(), next_seq: first_seq, min_seq: first_seq, crawled_delta: 0, reserved: Vec::new() }
    }

    fn note_reserved(&mut self, lower: &str) {
        self.reserved.push(lower.to_string());
    }

    fn note_removed(&mut self, lower: &str) {
        self.ops.push(FrontierOp::Remove(lower.to_string()));
    }

    fn note_visited(&mut self, lower: &str) {
        self.ops.push(FrontierOp::VisitedAdd(lower.to_string()));
    }

    fn note_unvisited(&mut self, lower: &str) {
        self.ops.push(FrontierOp::VisitedRemove(lower.to_string()));
    }

    fn alloc_back(&mut self) -> i64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        seq
    }

    fn alloc_front(&mut self) -> i64 {
        self.min_seq -= 1;
        self.min_seq
    }

    fn note_added(&mut self, entry: FrontierEntry) {
        self.ops.push(FrontierOp::Add(entry));
    }
}

fn queue_item_from_entry(e: FrontierEntry) -> QueueItem {
    QueueItem {
        username: e.username,
        depth: e.depth,
        user_id_hint: e.user_id_hint,
        retries: e.retries,
        seq: e.seq,
    }
}

fn frontier_entry_from_item(item: &QueueItem) -> FrontierEntry {
    FrontierEntry {
        username: item.username.clone(),
        depth: item.depth,
        user_id_hint: item.user_id_hint.clone(),
        retries: item.retries,
        seq: item.seq,
    }
}

async fn flush_checkpoint(state: &AppState, start: &str, pending: &mut PendingCheckpoint) {
    // Even with no frontier mutations, a final/periodic flush must persist
    // updated crawled_count metadata.
    let ops = std::mem::take(&mut pending.ops);
    let crawled_delta = std::mem::take(&mut pending.crawled_delta);
    let reserved = std::mem::take(&mut pending.reserved);
    let db = state.0.db.clone();
    let start_owned = start.to_string();
    let res = tokio::task::spawn_blocking(move || {
        db.save_frontier_delta(&start_owned, &ops, crawled_delta)
    })
    .await;
    // Release local first-party reservations only after the frontier removals
    // are committed, otherwise cluster workers could lease the row again while
    // it still exists in the checkpoint table.
    for key in &reserved {
        crate::cluster::release_local_lease(state, key);
    }
    match res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => state.log("warn", format!("Checkpoint save error: {:#}", e)).await,
        Err(e) => state.log("warn", format!("Checkpoint task error: {}", e)).await,
    }
}

/// Owned profile data queued for the background DB writer. Moving this data
/// out of `CrawlOutcome` keeps the crawler pipeline free of clones.
struct SaveItem {
    profile: Profile,
    followers: Vec<Friend>,
    following: Vec<Friend>,
    depth: u32,
    complete: bool,
}

impl SaveItem {
    fn edge_count(&self) -> usize {
        self.followers.len() + self.following.len()
    }
}

/// Buffered profile saves. Sending larger batches amortizes WAL commits and
/// lets SQLite rewrite shared B-tree pages once per batch instead of once per
/// profile, while the writer runs concurrently with HTTP fetching.
struct SavePipeline {
    items: Vec<SaveItem>,
    edges: usize,
    first_added: Option<Instant>,
}

impl SavePipeline {
    fn new() -> Self {
        Self { items: Vec::new(), edges: 0, first_added: None }
    }

    fn push(&mut self, item: SaveItem) {
        self.edges += item.edge_count();
        self.items.push(item);
        if self.first_added.is_none() {
            self.first_added = Some(Instant::now());
        }
    }

    fn should_flush(&self) -> bool {
        if self.items.is_empty() {
            return false;
        }
        self.items.len() >= 64
            || self.edges >= 24_000
            || self.first_added.map(|t| t.elapsed() >= Duration::from_millis(2000)).unwrap_or(false)
    }

    async fn flush(&mut self, state: &AppState, tx: &mpsc::Sender<WriteCmd>) {
        if self.items.is_empty() {
            return;
        }
        let batch = std::mem::take(&mut self.items);
        self.edges = 0;
        self.first_added = None;
        if tx.send(WriteCmd::SaveBatch(batch)).await.is_err() {
            state.log("error", "DB writer channel closed; dropping profile save batch").await;
        }
    }
}

enum WriteCmd {
    SaveBatch(Vec<SaveItem>),
    FlushCheckpoint {
        start: String,
        ops: Vec<FrontierOp>,
        crawled_delta: u64,
        reserved: Vec<String>,
        ack: Option<oneshot::Sender<()>>,
    },
    Barrier(oneshot::Sender<()>),
}

/// Single background writer preserves command order (profile saves before the
/// checkpoint flush that references them) without blocking the crawl
/// scheduler while SQLite commits.
async fn run_write_worker(state: AppState, mut rx: mpsc::Receiver<WriteCmd>) {
    while let Some(cmd) = rx.recv().await {
        match cmd {
            WriteCmd::SaveBatch(items) => {
                if items.is_empty() {
                    continue;
                }
                let db = state.0.db.clone();
                let res = tokio::task::spawn_blocking(move || {
                    let batch: Vec<(&Profile, &[Friend], &[Friend], u32, bool)> = items
                        .iter()
                        .map(|it| (
                            &it.profile,
                            it.followers.as_slice(),
                            it.following.as_slice(),
                            it.depth,
                            it.complete,
                        ))
                        .collect();
                    db.save_crawl_batch_refs_with_flags(&batch)
                })
                .await;
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => state.log("error", format!("DB save error for batch: {:#}", e)).await,
                    Err(e) => state.log("error", format!("DB save task error: {}", e)).await,
                }
            }
            WriteCmd::FlushCheckpoint { start, ops, crawled_delta, reserved, ack } => {
                let db = state.0.db.clone();
                let res = tokio::task::spawn_blocking(move || {
                    db.save_frontier_delta(&start, &ops, crawled_delta)
                })
                .await;
                // Release local first-party reservations only after the frontier
                // removals are committed, otherwise cluster workers could lease
                // the row again while it still exists in the checkpoint table.
                for key in &reserved {
                    crate::cluster::release_local_lease(&state, key);
                }
                match res {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => state.log("warn", format!("Checkpoint save error: {:#}", e)).await,
                    Err(e) => state.log("warn", format!("Checkpoint task error: {}", e)).await,
                }
                if let Some(tx) = ack {
                    let _ = tx.send(());
                }
            }
            WriteCmd::Barrier(ack) => {
                let _ = ack.send(());
            }
        }
    }
}

/// Queue a checkpoint delta on the ordered writer. When `wait` is set, resolve
/// only after every earlier save and this checkpoint commit.
async fn enqueue_checkpoint_flush(
    tx: &mpsc::Sender<WriteCmd>,
    start: &str,
    pending: &mut PendingCheckpoint,
    wait: bool,
) {
    let ops = std::mem::take(&mut pending.ops);
    let crawled_delta = std::mem::take(&mut pending.crawled_delta);
    let reserved = std::mem::take(&mut pending.reserved);
    if ops.is_empty() && crawled_delta == 0 && reserved.is_empty() {
        if wait {
            let (ack_tx, ack_rx) = oneshot::channel();
            if tx.send(WriteCmd::Barrier(ack_tx)).await.is_ok() {
                let _ = ack_rx.await;
            }
        }
        return;
    }
    let (ack_tx, ack_rx) = if wait {
        let (a, b) = oneshot::channel();
        (Some(a), Some(b))
    } else {
        (None, None)
    };
    if tx
        .send(WriteCmd::FlushCheckpoint {
            start: start.to_string(),
            ops,
            crawled_delta,
            reserved,
            ack: ack_tx,
        })
        .await
        .is_ok()
    {
        if let Some(rx) = ack_rx {
            let _ = rx.await;
        }
    }
}

fn take_save_items(outcomes: Vec<Result<CrawlOutcome>>) -> Vec<SaveItem> {
    outcomes
        .into_iter()
        .filter_map(|r| {
            let Ok(o) = r else { return None; };
            let CrawlOutcome { profile, followers, following, depth, error, .. } = o;
            let profile = profile?;
            Some(SaveItem { profile, followers, following, depth, complete: error.is_none() })
        })
        .collect()
}

pub async fn run_crawl(state: AppState, resume: bool) -> Result<()> {
    let settings = state.settings().await;
    let start = settings.start_username.trim().to_string();
    if start.is_empty() {
        return Err(anyhow!("Start username is empty"));
    }

    let mut visited: HashSet<String> = HashSet::new();
    let mut queued: HashSet<String> = HashSet::new();
    let mut queue: VecDeque<QueueItem> = VecDeque::new();
    let mut depth_counts: HashMap<u32, usize> = HashMap::new();
    let mut crawled_count: u64 = 0;

    if resume {
        match state.0.db.load_crawl_checkpoint()? {
            Some(cp) => {
                if !cp.normalized {
                    // One-time conversion of a legacy JSON checkpoint into the
                    // normalized frontier tables. The old JSON queue was huge
                    // and rewriting it every few seconds was a major bottleneck.
                    state.0.db.ensure_checkpoint_normalized()?;
                }
                for v in cp.visited {
                    visited.insert(v.to_lowercase());
                }
                let mut max_seq = -1i64;
                let mut min_seq = 0i64;
                for e in cp.queue {
                    max_seq = max_seq.max(e.seq);
                    min_seq = min_seq.min(e.seq);
                    let k = e.username.to_lowercase();
                    if visited.contains(&k) || !queued.insert(k) {
                        continue;
                    }
                    *depth_counts.entry(e.depth).or_insert(0) += 1;
                    queue.push_back(queue_item_from_entry(e));
                }
                crawled_count = cp.crawled_count;
                let first_seq = if max_seq >= 0 { max_seq + 1 } else { 1 };
                let pending_start = PendingCheckpoint { ops: Vec::new(), next_seq: first_seq, min_seq: min_seq.min(0), crawled_delta: 0, reserved: Vec::new() };
                state.0.runtime.crawled_this_run.fetch_add(crawled_count, Ordering::Relaxed);
                state.log("info", format!(
                    "Resuming crawl from checkpoint (start=@{}, visited={}, queue={})",
                    cp.start_username, visited.len(), queue.len()
                )).await;
                run_scheduler(state, settings, start, visited, queued, queue, depth_counts, crawled_count, pending_start).await
            }
            None => {
                state.log("warn", "No checkpoint found; starting fresh").await;
                run_fresh(state, settings, start).await
            }
        }
    } else {
        state.log("info", format!(
            "Starting crawl at @{} (depth={:?}, max_profiles={:?}, workers={})",
            start, settings.max_depth, settings.max_profiles, settings.workers
        )).await;
        run_fresh(state, settings, start).await
    }
}

async fn run_fresh(state: AppState, settings: Settings, start: String) -> Result<()> {
    state.0.db.clear_checkpoint()?;
    let mut visited: HashSet<String> = HashSet::new();
    let mut queued: HashSet<String> = HashSet::new();
    let mut queue: VecDeque<QueueItem> = VecDeque::new();
    let mut depth_counts: HashMap<u32, usize> = HashMap::new();
    let k = start.to_lowercase();
    queued.insert(k);
    let mut pending = PendingCheckpoint::new(1);
    let seq = pending.alloc_back();
    let item = QueueItem { username: start, depth: 0, user_id_hint: None, retries: 0, seq };
    pending.note_added(frontier_entry_from_item(&item));
    queue.push_back(item);
    *depth_counts.entry(0).or_insert(0) += 1;
    // start_crawl already reset the runtime counter; don't clobber any worker
    // submissions that arrive before the seed is written.
    // Persist the initial seed immediately so an immediate crash/restart still
    // resumes from the intended root.
    flush_checkpoint(&state, &settings.start_username, &mut pending).await;
    let start_username = settings.start_username.clone();
    run_scheduler(state, settings, start_username, visited, queued, queue, depth_counts, 0, pending).await
}

#[allow(clippy::too_many_arguments)]
async fn run_scheduler(
    state: AppState,
    settings: Settings,
    start: String,
    mut visited: HashSet<String>,
    mut queued: HashSet<String>,
    mut queue: VecDeque<QueueItem>,
    mut depth_counts: HashMap<u32, usize>,
    mut crawled_count: u64,
    mut pending: PendingCheckpoint,
) -> Result<()> {
    let client = DuolingoClient::new_config(&settings.jwt_token, settings.use_simulation)
        .unwrap_or_else(|_| state.0.http.clone());
    let scanned: HashSet<String> = if settings.skip_scanned {
        state.0.db.crawled_usernames().unwrap_or_default()
    } else {
        HashSet::new()
    };
    let mut joinset: JoinSet<Result<CrawlOutcome>> = JoinSet::new();
    let mut last_checkpoint = Instant::now();
    let checkpoint_interval = Duration::from_secs(10);
    let checkpoint_ops_limit = 30000usize;
    let cluster_primary = settings.plugin_cluster && settings.cluster_mode == "primary";
    let (write_tx, write_rx) = mpsc::channel::<WriteCmd>(4);
    let writer_task = tokio::spawn(run_write_worker(state.clone(), write_rx));
    let mut save_pipeline = SavePipeline::new();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        if state.0.runtime.stop_requested.load(Ordering::Relaxed) {
            break;
        }

        let mut limit_reached = false;

        // fill workers
        while joinset.len() < settings.workers {
            if let Some(max_profiles) = settings.max_profiles {
                let run_count = state.0.runtime.crawled_this_run.load(Ordering::Relaxed);
                if run_count + (joinset.len() as u64) >= max_profiles {
                    limit_reached = true;
                    break;
                }
            }
            if let Some(item) = next_item(&mut queue, &mut queued, &settings.crawl_order, &mut depth_counts) {
                let key = item.username.to_lowercase();
                if cluster_primary {
                    if visited.contains(&key) {
                        pending.note_removed(&key);
                        continue;
                    }
                    // Atomically claim the frontier row for local processing so
                    // workers can't lease it while it sits in our batch or while
                    // the pending frontier removal waits to be flushed.
                    if !crate::cluster::reserve_local_lease(&state, &key) {
                        continue;
                    }
                    // The local queue was loaded at start; a worker may have
                    // completed this entry since then.
                    if matches!(state.0.db.is_visited_lower(&key), Ok(true)) {
                        crate::cluster::release_local_lease(&state, &key);
                        continue;
                    }
                    pending.note_reserved(&key);
                }
                pending.note_removed(&key);
                if visited.contains(&key) {
                    continue;
                }
                if let Some(max_depth) = settings.max_depth {
                    if item.depth > max_depth {
                        continue;
                    }
                }

                // skip scanned: use the in-memory set first; only hit SQLite to
                // expand edges for accounts that were already crawled before.
                if settings.skip_scanned && scanned.contains(&key) {
                    if let Ok(Some(cached)) = state.0.db.get_cached_user_for_skip(&item.username) {
                        visited.insert(key.clone());
                        pending.note_visited(&key);
                        enqueue_cached(&settings, &mut queue, &mut queued, &visited, item.depth, &cached.followers, &cached.following, &mut depth_counts, &mut pending);
                        state.0.runtime.queue_size.store(queue.len() as u64, Ordering::Relaxed);
                        state.0.runtime.queue_depth_size.store(
                            *depth_counts.get(&(state.0.runtime.current_depth.load(Ordering::Relaxed) as u32)).unwrap_or(&0) as u64,
                            Ordering::Relaxed,
                        );
                        state.log("info", format!("skip scanned @{} (depth {})", cached.username, item.depth)).await;
                        continue;
                    }
                }

                visited.insert(key.clone());
                pending.note_visited(&key);
                // Legacy queue rows (and stubs discovered before a friend card
                // supplied an id) have no user_id hint. Looking it up now lets
                // crawl_one fire profile + courses + social requests in
                // parallel instead of serializing profile-first.
                let mut item = item;
                let needs_hint = item.user_id_hint.as_deref().map(|s| s.trim().is_empty()).unwrap_or(true);
                if needs_hint {
                    if let Ok(Some(uid)) = state.0.db.get_known_user_id(&item.username) {
                        item.user_id_hint = Some(uid);
                    }
                }
                state.0.runtime.in_flight.fetch_add(1, Ordering::Relaxed);
                let st = state.clone();
                let cl = client.clone();
                let direction = settings.crawl_direction.clone();
                let delay = settings.request_delay_ms;
                joinset.spawn(async move {
                    crawl_one(st, cl, item, direction, delay).await
                });
            } else {
                break;
            }
        }

        if joinset.is_empty() {
            if limit_reached {
                break;
            }
            if queue.is_empty() {
                // Wait for worker leases to resolve before finishing, and pick
                // up frontier entries discovered by workers (or left behind by
                // expired leases) so the primary doesn't clear an incomplete
                // checkpoint.
                if cluster_primary {
                    if crate::cluster::reclaim_expired_leases(&state) > 0 {
                        last_checkpoint = Instant::now();
                    }
                    if crate::cluster::lease_in_flight(&state) > 0 {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                    // Persist removals first so just-finished local items do
                    // not come back in the resync below.
                    save_pipeline.flush(&state, &write_tx).await;
                    enqueue_checkpoint_flush(&write_tx, &start, &mut pending, true).await;
                    last_checkpoint = Instant::now();
                    match state.0.db.load_frontier_entries() {
                        Ok(entries) => {
                            for e in entries {
                                let k = e.username.to_lowercase();
                                if visited.contains(&k) || queued.contains(&k) {
                                    continue;
                                }
                                if crate::cluster::is_leased(&state, &k) {
                                    continue;
                                }
                                if let Some(max_depth) = settings.max_depth {
                                    if e.depth > max_depth { continue; }
                                }
                                if settings.skip_scanned {
                                    if let Ok(true) = state.0.db.is_crawled(&e.username) {
                                        continue;
                                    }
                                }
                                queued.insert(k);
                                *depth_counts.entry(e.depth).or_insert(0) += 1;
                                queue.push_back(queue_item_from_entry(e));
                            }
                        }
                        Err(err) => state.log("warn", format!("Frontier resync error: {:#}", err)).await,
                    }
                    if !queue.is_empty() {
                        continue;
                    }
                }
                break;
            } else {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        }

        // Wait for one task, or wake periodically to flush time-based DB
        // batches/checkpoints even if requests are slow.
        let Some(first) = (tokio::select! {
            res = joinset.join_next() => res,
            _ = tick.tick() => {
                if save_pipeline.should_flush() {
                    save_pipeline.flush(&state, &write_tx).await;
                }
                if last_checkpoint.elapsed() >= checkpoint_interval {
                    save_pipeline.flush(&state, &write_tx).await;
                    enqueue_checkpoint_flush(&write_tx, &start, &mut pending, false).await;
                    last_checkpoint = Instant::now();
                }
                continue;
            }
        }) else { break };
        let mut completed: Vec<Result<CrawlOutcome>> = Vec::new();
        let mut handled = 1u64;
        match first {
            Ok(r) => completed.push(r),
            Err(e) => state.log("error", format!("Join error: {}", e)).await,
        }
        while let Some(res) = joinset.try_join_next() {
            handled += 1;
            match res {
                Ok(r) => completed.push(r),
                Err(e) => state.log("error", format!("Join error: {}", e)).await,
            }
        }
        state.0.runtime.in_flight.fetch_sub(handled, Ordering::Relaxed);

        process_outcomes(
            &state,
            &settings,
            &completed,
            &mut queue,
            &mut queued,
            &mut crawled_count,
            &mut visited,
            &mut depth_counts,
            &mut pending,
        ).await;
        for item in take_save_items(completed) {
            save_pipeline.push(item);
        }
        if save_pipeline.should_flush() {
            save_pipeline.flush(&state, &write_tx).await;
        }
        state.0.runtime.queue_size.store(queue.len() as u64, Ordering::Relaxed);
        let cur_depth = state.0.runtime.current_depth.load(Ordering::Relaxed) as u32;
        state.0.runtime.queue_depth_size.store(
            *depth_counts.get(&cur_depth).unwrap_or(&0) as u64,
            Ordering::Relaxed,
        );

        if pending.ops.len() >= checkpoint_ops_limit || last_checkpoint.elapsed() >= checkpoint_interval {
            // Enqueue any buffered profile saves first: the single ordered
            // writer commits them before this checkpoint delta.
            save_pipeline.flush(&state, &write_tx).await;
            enqueue_checkpoint_flush(&write_tx, &start, &mut pending, false).await;
            last_checkpoint = Instant::now();
        }
    }

    // drain remaining (on stop / max_profiles)
    let mut drained: Vec<Result<CrawlOutcome>> = Vec::new();
    while let Some(res) = joinset.join_next().await {
        state.0.runtime.in_flight.fetch_sub(1, Ordering::Relaxed);
        match res {
            Ok(r) => drained.push(r),
            Err(e) => state.log("error", format!("Join error: {}", e)).await,
        }
    }
    process_outcomes(
        &state,
        &settings,
        &drained,
        &mut queue,
        &mut queued,
        &mut crawled_count,
        &mut visited,
        &mut depth_counts,
        &mut pending,
    ).await;
    for item in take_save_items(drained) {
        save_pipeline.push(item);
    }
    save_pipeline.flush(&state, &write_tx).await;
    enqueue_checkpoint_flush(&write_tx, &start, &mut pending, true).await;
    drop(write_tx);
    let _ = writer_task.await;
    if queue.is_empty() && crate::cluster::lease_in_flight(&state) == 0 {
        state.0.db.clear_checkpoint()?;
        state.log("info", format!(
            "Crawl complete. crawled_this_run={}",
            state.0.runtime.crawled_this_run.load(Ordering::Relaxed)
        )).await;
    } else if queue.is_empty() {
        state.log("info", format!(
            "Crawl stopped with {} cluster leases in flight; checkpoint preserved.",
            crate::cluster::lease_in_flight(&state)
        )).await;
    } else {
        state.log("info", format!("Crawl paused/stopped. queue={} visited={}", queue.len(), visited.len())).await;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn process_outcomes(
    state: &AppState,
    settings: &Settings,
    outcomes: &[Result<CrawlOutcome>],
    queue: &mut VecDeque<QueueItem>,
    queued: &mut HashSet<String>,
    crawled_count: &mut u64,
    visited: &mut HashSet<String>,
    depth_counts: &mut HashMap<u32, usize>,
    pending: &mut PendingCheckpoint,
) {
    for outcome_res in outcomes {
        let outcome = match outcome_res {
            Ok(o) => o,
            Err(e) => {
                state.log("error", format!("Task error: {:#}", e)).await;
                continue;
            }
        };

        if let Some(profile) = outcome.profile.as_ref() {
            *crawled_count += 1;
            pending.crawled_delta += 1;
            state.0.runtime.crawled_this_run.fetch_add(1, Ordering::Relaxed);
            let prev_depth = state.0.runtime.current_depth.load(Ordering::Relaxed) as u32;
            if outcome.depth >= prev_depth {
                state.0.runtime.current_depth.store(outcome.depth as u64, Ordering::Relaxed);
                state.0.runtime.queue_depth_size.store(
                    *depth_counts.get(&outcome.depth).unwrap_or(&0) as u64,
                    Ordering::Relaxed,
                );
            }
            *state.0.runtime.last_user.write().await = profile.username.clone();

            if let Some(err) = &outcome.error {
                state.log("warn", format!(
                    "@{} social fetch issue: {} (saved uncrawled for retry; check JWT/token permissions)",
                    profile.username, err
                )).await;
            }

            // Live Gephi graph streaming for completed profiles (non-blocking)
            if settings.plugin_gephi && settings.gephi_enabled {
                let events = {
                    let mut tracker = state.0.gephi_tracker.lock();
                    tracker.profile_events(
                        profile,
                        &outcome.followers,
                        &outcome.following,
                        outcome.depth,
                        &settings.start_username,
                    )
                };
                if !events.is_empty() {
                    let gs = settings.clone();
                    tokio::spawn(async move {
                        if let Err(e) = crate::gephi::push_live_events(&gs, events).await {
                            tracing::debug!("Gephi live stream push failed: {}", e);
                        }
                    });
                }
            }

            let include_followers = settings.crawl_direction == "both" || settings.crawl_direction == "followers";
            let include_following = settings.crawl_direction == "both" || settings.crawl_direction == "following";
            if include_followers {
                for f in &outcome.followers {
                    enqueue_neighbor(settings, queue, queued, visited, outcome.depth, &f.username, f.user_id.as_deref(), depth_counts, pending);
                }
            }
            if include_following {
                for f in &outcome.following {
                    enqueue_neighbor(settings, queue, queued, visited, outcome.depth, &f.username, f.user_id.as_deref(), depth_counts, pending);
                }
            }

            state.log("info", format!(
                "crawled @{} (depth {}, +{} followers, +{} following, queue={})",
                profile.username, outcome.depth, outcome.followers.len(), outcome.following.len(), queue.len()
            )).await;
        } else if let Some(err) = &outcome.error {
            state.log("warn", format!("@{}: {}", outcome.username, err)).await;
            if outcome.rate_limited {
                let k = outcome.username.to_lowercase();
                let next_retries = outcome.retries.saturating_add(1);
                if next_retries <= 2 {
                    visited.remove(&k);
                    pending.note_unvisited(&k);
                    if queued.insert(k.clone()) {
                        let seq = pending.alloc_front();
                        let item = QueueItem {
                            username: outcome.username.clone(),
                            depth: outcome.depth,
                            user_id_hint: outcome.user_id.clone(),
                            retries: next_retries,
                            seq,
                        };
                        pending.note_added(frontier_entry_from_item(&item));
                        queue.push_front(item);
                        *depth_counts.entry(outcome.depth).or_insert(0) += 1;
                    }
                    backoff_ms(500, outcome.attempt.max(1)).await;
                } else {
                    state.log("warn", format!("@{}: giving up after repeated rate limits", outcome.username)).await;
                }
            }
        }
    }
}

struct CrawlOutcome {
    username: String,
    depth: u32,
    user_id: Option<String>,
    profile: Option<Profile>,
    followers: Vec<Friend>,
    following: Vec<Friend>,
    error: Option<String>,
    rate_limited: bool,
    attempt: u32,
    retries: u32,
}

async fn fetch_social_with_retry(client: &DuolingoClient, followers: bool, uid: &str) -> Result<Vec<Friend>> {
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        let res = if followers {
            client.fetch_followers(uid).await
        } else {
            client.fetch_following(uid).await
        };
        match res {
            Err(e) if e.to_string().contains("rate_limited:429") && attempt < 4 => {
                backoff_ms(600, attempt).await;
                continue;
            }
            other => return other,
        }
    }
}

async fn crawl_one(state: AppState, client: DuolingoClient, item: QueueItem, direction: String, delay_ms: u64) -> Result<CrawlOutcome> {
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    let username = item.username.clone();
    let want_followers = direction == "both" || direction == "followers";
    let want_following = direction == "both" || direction == "following";

    // When a friend list already gave us the numeric user id, the extra-course
    // and follower/following endpoints can start immediately alongside the
    // username lookup instead of waiting for it to finish.
    let hinted_uid = item
        .user_id_hint
        .clone()
        .filter(|s| !s.trim().is_empty());

    let profile_fut = async {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match client.fetch_profile_base(&username, item.user_id_hint.as_deref()).await {
                Ok(p) => break (Ok(p), attempt),
                Err(e) => {
                    let msg = e.to_string();
                    if msg.contains("rate_limited:429") && attempt < 4 {
                        backoff_ms(600, attempt).await;
                        continue;
                    }
                    break (Err(e), attempt);
                }
            }
        }
    };
    let hint_uid_ref = hinted_uid.as_deref();
    let extra_hint_fut = async {
        match hint_uid_ref {
            Some(uid) => Some(client.fetch_extra_courses(uid).await),
            None => None,
        }
    };
    let fo_hint_fut = async {
        match hint_uid_ref {
            Some(uid) if want_followers => Some(fetch_social_with_retry(&client, true, uid).await),
            Some(_) => Some(Ok(vec![])),
            None => None,
        }
    };
    let fi_hint_fut = async {
        match hint_uid_ref {
            Some(uid) if want_following => Some(fetch_social_with_retry(&client, false, uid).await),
            Some(_) => Some(Ok(vec![])),
            None => None,
        }
    };
    let ((profile_res, attempt), extra_hint, fo_hint, fi_hint) =
        tokio::join!(profile_fut, extra_hint_fut, fo_hint_fut, fi_hint_fut);

    let mut profile = match profile_res {
        Ok(Some(p)) => p,
        Ok(None) => {
            return Ok(CrawlOutcome {
                username, depth: item.depth, user_id: item.user_id_hint, profile: None,
                followers: vec![], following: vec![], error: Some("not found".into()),
                rate_limited: false, attempt, retries: item.retries,
            });
        }
        Err(e) => {
            let msg = e.to_string();
            let rate_limited = msg.contains("rate_limited:429");
            return Ok(CrawlOutcome {
                username, depth: item.depth, user_id: item.user_id_hint, profile: None,
                followers: vec![], following: vec![], error: Some(msg),
                rate_limited, attempt, retries: item.retries,
            });
        }
    };

    let uid = profile
        .user_id
        .clone()
        .or_else(|| item.user_id_hint.clone())
        .unwrap_or_default();
    let mut extra_res = extra_hint;
    let mut fo_res = fo_hint;
    let mut fi_res = fi_hint;

    // If the looked-up profile id differs from the hint, discard the prefetched
    // responses and fetch them again for the authoritative id.
    if hinted_uid.as_deref() != Some(uid.as_str()) && !uid.is_empty() {
        extra_res = None;
        fo_res = None;
        fi_res = None;
    }

    let mut followers: Vec<Friend> = Vec::new();
    let mut following: Vec<Friend> = Vec::new();
    let mut social_error: Option<String> = None;
    if !uid.is_empty() {
        let (extra, fo, fi) = tokio::join!(
            async {
                match extra_res {
                    Some(r) => r,
                    None => client.fetch_extra_courses(&uid).await,
                }
            },
            async {
                match fo_res {
                    Some(r) => r,
                    None => if want_followers { fetch_social_with_retry(&client, true, &uid).await } else { Ok(vec![]) },
                }
            },
            async {
                match fi_res {
                    Some(r) => r,
                    None => if want_following { fetch_social_with_retry(&client, false, &uid).await } else { Ok(vec![]) },
                }
            },
        );
        if let Ok(extra) = extra {
            DuolingoClient::apply_extra_courses(&mut profile, extra);
        }
        let mut errs = Vec::new();
        match fo { Ok(v) => followers = v, Err(e) => errs.push(format!("followers: {}", e)) }
        match fi { Ok(v) => following = v, Err(e) => errs.push(format!("following: {}", e)) }
        if !errs.is_empty() {
            social_error = Some(errs.join("; "));
        }
    } else {
        state.log("warn", format!("@{} has no user_id; skipping social lists", profile.username)).await;
    }

    Ok(CrawlOutcome {
        username: profile.username.clone(),
        depth: item.depth,
        user_id: profile.user_id.clone(),
        profile: Some(profile),
        followers,
        following,
        error: social_error,
        rate_limited: false,
        attempt,
        retries: item.retries,
    })
}

fn next_item(queue: &mut VecDeque<QueueItem>, queued: &mut HashSet<String>, order: &str, depth_counts: &mut HashMap<u32, usize>) -> Option<QueueItem> {
    let item = match order {
        "dfs" => queue.pop_back(),
        "random" => {
            if queue.is_empty() { return None; }
            let idx = rand::thread_rng().gen_range(0..queue.len());
            // O(1) removal; order is intentionally randomized.
            queue.swap_remove_back(idx)
        }
        // bfs and fifo both pop_front; queue is naturally BFS when we append
        _ => queue.pop_front(),
    };
    if let Some(ref it) = item {
        queued.remove(&it.username.to_lowercase());
        if let Some(c) = depth_counts.get_mut(&it.depth) {
            if *c > 0 { *c -= 1; }
        }
    }
    item
}

#[allow(clippy::too_many_arguments)]
fn enqueue_neighbor(
    settings: &Settings,
    queue: &mut VecDeque<QueueItem>,
    queued: &mut HashSet<String>,
    visited: &HashSet<String>,
    depth: u32,
    name: &str,
    user_id: Option<&str>,
    depth_counts: &mut HashMap<u32, usize>,
    pending: &mut PendingCheckpoint,
) {
    let next_depth = depth + 1;
    if let Some(max_depth) = settings.max_depth {
        if next_depth > max_depth { return; }
    }
    let k = name.to_lowercase();
    if visited.contains(&k) { return; }
    if !queued.insert(k) { return; }
    let seq = pending.alloc_back();
    let item = QueueItem {
        username: name.to_string(),
        depth: next_depth,
        user_id_hint: user_id.map(|s| s.to_string()),
        retries: 0,
        seq,
    };
    pending.note_added(frontier_entry_from_item(&item));
    queue.push_back(item);
    *depth_counts.entry(next_depth).or_insert(0) += 1;
}

#[allow(clippy::too_many_arguments)]
fn enqueue_cached(
    settings: &Settings,
    queue: &mut VecDeque<QueueItem>,
    queued: &mut HashSet<String>,
    visited: &HashSet<String>,
    depth: u32,
    followers: &[String],
    following: &[String],
    depth_counts: &mut HashMap<u32, usize>,
    pending: &mut PendingCheckpoint,
) {
    let include_followers = settings.crawl_direction == "both" || settings.crawl_direction == "followers";
    let include_following = settings.crawl_direction == "both" || settings.crawl_direction == "following";
    if include_followers {
        for n in followers {
            enqueue_neighbor(settings, queue, queued, visited, depth, n, None, depth_counts, pending);
        }
    }
    if include_following {
        for n in following {
            enqueue_neighbor(settings, queue, queued, visited, depth, n, None, depth_counts, pending);
        }
    }
}

/// Background streak/profile backfill for frontier users. Uses profile-only
/// updates so `crawled` stays untouched and later crawls can still expand them.
/// Profiles are fetched concurrently (settings.workers) and persisted in
/// batches to keep large backfills fast without hammering SQLite.
pub async fn run_backfill(state: AppState, users: Vec<String>) -> Result<()> {
    let settings = state.settings().await;
    let client = DuolingoClient::new_config(&settings.jwt_token, settings.use_simulation)
        .unwrap_or_else(|_| state.0.http.clone());
    let total = users.len();
    let workers = settings.workers.clamp(1, 128);
    let delay_ms = (settings.request_delay_ms / 2).max(8);
    state.log("info", format!(
        "Backfilling full profiles & streaks for {} outer-edge users ({} concurrent workers)...",
        total, workers
    )).await;

    let mut joinset: JoinSet<(String, Result<Option<Profile>>)> = JoinSet::new();
    let mut next_idx = 0usize;
    let mut processed = 0usize;
    let mut updated = 0usize;
    let mut pending_save: Vec<Profile> = Vec::new();
    let mut last_flush = Instant::now();
    let mut last_progress = Instant::now();

    loop {
        let stop = state.0.runtime.stop_requested.load(Ordering::Relaxed);
        if stop {
            joinset.abort_all();
            break;
        }
        while joinset.len() < workers && next_idx < users.len() {
            let uname = users[next_idx].clone();
            next_idx += 1;
            let hint = state.0.db.get_known_user_id(&uname).ok().flatten();
            let cl = client.clone();
            joinset.spawn(async move {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let res = cl.fetch_profile(&uname, hint.as_deref()).await;
                (uname, res)
            });
        }
        if joinset.is_empty() {
            if next_idx >= users.len() {
                break;
            }
            continue;
        }
        let Some(joined) = joinset.join_next().await else { break };
        let mut done: Vec<(String, Result<Option<Profile>>)> = Vec::new();
        match joined {
            Ok(v) => done.push(v),
            Err(e) => state.log("error", format!("[Streak Backfill] task error: {}", e)).await,
        }
        while let Some(v) = joinset.try_join_next() {
            match v {
                Ok(v) => done.push(v),
                Err(e) => state.log("error", format!("[Streak Backfill] task error: {}", e)).await,
            }
        }
        for (uname, res) in done {
            processed += 1;
            match res {
                Ok(Some(profile)) => pending_save.push(profile),
                Ok(None) => {
                    if processed % 50 == 0 {
                        state.log("debug", format!("[Streak Backfill] '{}' not found on Duolingo", uname)).await;
                    }
                }
                Err(e) => {
                    state.log("warn", format!("[Streak Backfill Warning] '{}': {}", uname, e)).await;
                }
            }
        }

        let deadline_flush = !pending_save.is_empty() && last_flush.elapsed() >= Duration::from_millis(500);
        let final_flush = next_idx >= users.len() && joinset.is_empty();
        if !pending_save.is_empty() && (pending_save.len() >= 128 || deadline_flush || final_flush) {
            let batch = std::mem::take(&mut pending_save);
            match save_backfill_batch(&state, &settings, batch).await {
                Ok((count, sample)) => {
                    updated += count;
                    state.0.runtime.crawled_this_run.store(updated as u64, Ordering::Relaxed);
                    if last_progress.elapsed() >= Duration::from_secs(2)
                        || processed >= total
                        || processed == count
                    {
                        let sample_txt = sample
                            .map(|(u, s)| format!(" (last @{} streak {})", u, s))
                            .unwrap_or_default();
                        state.log("info", format!(
                            "-> [Streak Backfill {}/{}] updated {}{}",
                            processed, total, updated, sample_txt
                        )).await;
                        last_progress = Instant::now();
                    }
                }
                Err(e) => state.log("warn", format!("[Streak Backfill DB Warning] {}", e)).await,
            }
            last_flush = Instant::now();
        }
    }

    if !pending_save.is_empty() {
        let batch = std::mem::take(&mut pending_save);
        match save_backfill_batch(&state, &settings, batch).await {
            Ok((count, _)) => {
                updated += count;
                state.0.runtime.crawled_this_run.store(updated as u64, Ordering::Relaxed);
            }
            Err(e) => state.log("warn", format!("[Streak Backfill DB Warning] {}", e)).await,
        }
    }

    if state.0.runtime.stop_requested.load(Ordering::Relaxed) {
        state.log("info", "Streak backfill stopped by user.").await;
    }
    state.log("info", format!("Backfill complete! Updated {}/{} profiles.", updated, processed)).await;
    Ok(())
}

async fn save_backfill_batch(
    state: &AppState,
    settings: &Settings,
    batch: Vec<Profile>,
) -> Result<(usize, Option<(String, i64)>)> {
    let count = batch.len();
    let sample = batch.last().map(|p| (p.username.clone(), p.streak));
    let db = state.0.db.clone();
    let joined = tokio::task::spawn_blocking(move || {
        let res = db.update_user_profiles_only_batch(&batch);
        (batch, res)
    })
    .await?;
    let (profiles, save_res) = joined;
    save_res?;
    if let Some(last) = profiles.last() {
        *state.0.runtime.last_user.write().await = last.username.clone();
    }
    if settings.plugin_gephi && settings.gephi_enabled {
        let events = {
            let mut tracker = state.0.gephi_tracker.lock();
            let mut events = Vec::new();
            for p in &profiles {
                events.extend(tracker.profile_events(p, &[], &[], 0, &settings.start_username));
            }
            events
        };
        if !events.is_empty() {
            let gs = settings.clone();
            tokio::spawn(async move {
                let _ = crate::gephi::push_live_events(&gs, events).await;
            });
        }
    }
    Ok((count, sample))
}
