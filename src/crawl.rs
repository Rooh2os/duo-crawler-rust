use anyhow::{anyhow, Result};
use rand::Rng;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;

use crate::config::Settings;
use crate::duolingo::{backoff_ms, DuolingoClient};
use crate::model::{Friend, Profile};
use crate::state::AppState;

#[derive(Clone, Debug)]
struct QueueItem {
    username: String,
    depth: u32,
    user_id_hint: Option<String>,
    retries: u32,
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
        if let Some((start_u, v, q, cc)) = state.0.db.load_checkpoint()? {
            visited = v.into_iter().map(|s| s.to_lowercase()).collect();
            for (u, d) in q {
                let k = u.to_lowercase();
                if visited.contains(&k) || !queued.insert(k) {
                    continue;
                }
                queue.push_back(QueueItem { username: u, depth: d, user_id_hint: None, retries: 0 });
                *depth_counts.entry(d).or_insert(0) += 1;
            }
            crawled_count = cc;
            state.log("info", format!(
                "Resuming crawl from checkpoint (start=@{}, visited={}, queue={})",
                start_u, visited.len(), queue.len()
            )).await;
        } else {
            state.log("warn", "No checkpoint found; starting fresh").await;
            let k = start.to_lowercase();
            queued.insert(k);
            queue.push_back(QueueItem { username: start.clone(), depth: 0, user_id_hint: None, retries: 0 });
            *depth_counts.entry(0).or_insert(0) += 1;
        }
    } else {
        state.0.db.clear_checkpoint()?;
        let k = start.to_lowercase();
        queued.insert(k);
        queue.push_back(QueueItem { username: start.clone(), depth: 0, user_id_hint: None, retries: 0 });
        *depth_counts.entry(0).or_insert(0) += 1;
        state.log("info", format!(
            "Starting crawl at @{} (depth={:?}, max_profiles={:?}, workers={})",
            start, settings.max_depth, settings.max_profiles, settings.workers
        )).await;
    }

    state.0.runtime.crawled_this_run.store(crawled_count, Ordering::Relaxed);

    let client = DuolingoClient::new_config(&settings.jwt_token, settings.use_simulation)
        .unwrap_or_else(|_| state.0.http.clone());
    let mut joinset: JoinSet<Result<CrawlOutcome>> = JoinSet::new();
    let mut last_checkpoint = Instant::now();
    let mut last_checkpoint_count = crawled_count;
    let checkpoint_interval = Duration::from_secs(5);
    let checkpoint_profiles = 200u64;

    // main scheduler loop
    loop {
        if state.0.runtime.stop_requested.load(Ordering::Relaxed) {
            break;
        }

        let mut limit_reached = false;

        // fill workers
        while joinset.len() < settings.workers {
            if let Some(item) = next_item(&mut queue, &mut queued, &settings.crawl_order, &mut depth_counts) {
                let key = item.username.to_lowercase();
                if visited.contains(&key) {
                    continue;
                }
                // stop conditions
                if let Some(max_depth) = settings.max_depth {
                    if item.depth > max_depth {
                        continue;
                    }
                }
                if let Some(max_profiles) = settings.max_profiles {
                    if crawled_count + (joinset.len() as u64) >= max_profiles {
                        limit_reached = true;
                        break;
                    }
                }

                // skip scanned optimization
                if settings.skip_scanned {
                    if let Ok(Some(cached)) = state.0.db.get_cached_user_for_skip(&item.username) {
                        visited.insert(key.clone());
                        enqueue_cached(&settings, &mut queue, &mut queued, &visited, item.depth, &cached.followers, &cached.following, &mut depth_counts);
                        state.0.runtime.queue_size.store(queue.len() as u64, Ordering::Relaxed);
                        state.0.runtime.queue_depth_size.store(
                            *depth_counts.get(&(state.0.runtime.current_depth.load(Ordering::Relaxed) as u32)).unwrap_or(&0) as u64,
                            Ordering::Relaxed,
                        );
                        state.log("info", format!("skip scanned @{} (depth {})", cached.username, item.depth)).await;
                        continue;
                    }
                }

                visited.insert(key);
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
            if queue.is_empty() || limit_reached {
                break;
            } else {
                // nothing to schedule but queue not empty (e.g. all skipped/filtered) - loop again
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        }

        // Wait for one task, then drain any other tasks that already completed so
        // their DB writes can be batched into one transaction.
        let Some(first) = joinset.join_next().await else { break };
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
            completed,
            &mut queue,
            &mut queued,
            &mut crawled_count,
            &mut visited,
            &mut depth_counts,
        ).await;
        state.0.runtime.queue_size.store(queue.len() as u64, Ordering::Relaxed);
        let cur_depth = state.0.runtime.current_depth.load(Ordering::Relaxed) as u32;
        state.0.runtime.queue_depth_size.store(
            *depth_counts.get(&cur_depth).unwrap_or(&0) as u64,
            Ordering::Relaxed,
        );

        let profile_boundary = crawled_count != last_checkpoint_count && crawled_count % checkpoint_profiles == 0;
        if profile_boundary || last_checkpoint.elapsed() >= checkpoint_interval {
            save_checkpoint(&state, &settings.start_username, &visited, &queue, crawled_count).await;
            last_checkpoint = Instant::now();
            last_checkpoint_count = crawled_count;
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
        drained,
        &mut queue,
        &mut queued,
        &mut crawled_count,
        &mut visited,
        &mut depth_counts,
    ).await;

    save_checkpoint(&state, &settings.start_username, &visited, &queue, crawled_count).await;
    if queue.is_empty() {
        state.0.db.clear_checkpoint()?;
        state.log("info", format!("Crawl complete. crawled_this_run={}", crawled_count)).await;
    } else {
        state.log("info", format!("Crawl paused/stopped. queue={} visited={}", queue.len(), visited.len())).await;
    }
    Ok(())
}

async fn process_outcomes(
    state: &AppState,
    settings: &Settings,
    outcomes: Vec<Result<CrawlOutcome>>,
    queue: &mut VecDeque<QueueItem>,
    queued: &mut HashSet<String>,
    crawled_count: &mut u64,
    visited: &mut HashSet<String>,
    depth_counts: &mut HashMap<u32, usize>,
) {
    {
        let batch: Vec<(&Profile, &[Friend], &[Friend], u32, bool)> = outcomes
            .iter()
            .filter_map(|r| r.as_ref().ok())
            .filter_map(|o| o.profile.as_ref().map(|p| (
                p,
                o.followers.as_slice(),
                o.following.as_slice(),
                o.depth,
                o.error.is_none(),
            )))
            .collect();
        if !batch.is_empty() {
            if let Err(e) = state.0.db.save_crawl_batch_refs_with_flags(&batch) {
                state.log("error", format!("DB save error for batch of {}: {}", batch.len(), e)).await;
            }
        }
    }

    for outcome_res in outcomes {
        let outcome = match outcome_res {
            Ok(o) => o,
            Err(e) => {
                state.log("error", format!("Task error: {:#}", e)).await;
                continue;
            }
        };

        if let Some(profile) = outcome.profile {
            *crawled_count += 1;
            state.0.runtime.crawled_this_run.store(*crawled_count, Ordering::Relaxed);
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
                        &profile,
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
                    enqueue_neighbor(settings, queue, queued, visited, outcome.depth, &f.username, f.user_id.as_deref(), depth_counts);
                }
            }
            if include_following {
                for f in &outcome.following {
                    enqueue_neighbor(settings, queue, queued, visited, outcome.depth, &f.username, f.user_id.as_deref(), depth_counts);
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
                    if queued.insert(k) {
                        queue.push_front(QueueItem {
                            username: outcome.username.clone(),
                            depth: outcome.depth,
                            user_id_hint: outcome.user_id.clone(),
                            retries: next_retries,
                        });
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
            queue.remove(idx)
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

fn enqueue_neighbor(
    settings: &Settings,
    queue: &mut VecDeque<QueueItem>,
    queued: &mut HashSet<String>,
    visited: &HashSet<String>,
    depth: u32,
    name: &str,
    user_id: Option<&str>,
    depth_counts: &mut HashMap<u32, usize>,
) {
    let next_depth = depth + 1;
    if let Some(max_depth) = settings.max_depth {
        if next_depth > max_depth { return; }
    }
    let k = name.to_lowercase();
    if visited.contains(&k) { return; }
    if !queued.insert(k) { return; }
    queue.push_back(QueueItem {
        username: name.to_string(),
        depth: next_depth,
        user_id_hint: user_id.map(|s| s.to_string()),
        retries: 0,
    });
    *depth_counts.entry(next_depth).or_insert(0) += 1;
}

fn enqueue_cached(
    settings: &Settings,
    queue: &mut VecDeque<QueueItem>,
    queued: &mut HashSet<String>,
    visited: &HashSet<String>,
    depth: u32,
    followers: &[String],
    following: &[String],
    depth_counts: &mut HashMap<u32, usize>,
) {
    let include_followers = settings.crawl_direction == "both" || settings.crawl_direction == "followers";
    let include_following = settings.crawl_direction == "both" || settings.crawl_direction == "following";
    if include_followers {
        for n in followers {
            enqueue_neighbor(settings, queue, queued, visited, depth, n, None, depth_counts);
        }
    }
    if include_following {
        for n in following {
            enqueue_neighbor(settings, queue, queued, visited, depth, n, None, depth_counts);
        }
    }
}

async fn save_checkpoint(state: &AppState, start: &str, visited: &HashSet<String>, queue: &VecDeque<QueueItem>, crawled_count: u64) {
    let visited_vec: Vec<String> = visited.iter().cloned().collect();
    let queue_vec: Vec<(String, u32)> = queue.iter().map(|q| (q.username.clone(), q.depth)).collect();
    if let Err(e) = state.0.db.save_checkpoint(start, &visited_vec, &queue_vec, crawled_count) {
        let _ = e; // non-fatal
    }
}

/// Background streak/profile backfill for frontier users. Uses profile-only
/// updates so `crawled` stays untouched and later crawls can still expand them.
pub async fn run_backfill(state: AppState, users: Vec<String>) -> Result<()> {
    let settings = state.settings().await;
    let client = DuolingoClient::new_config(&settings.jwt_token, settings.use_simulation)
        .unwrap_or_else(|_| state.0.http.clone());
    let total = users.len();
    let mut updated = 0usize;
    state.log("info", format!("Backfilling full profiles & streaks for {} outer-edge users...", total)).await;
    let delay_ms = (settings.request_delay_ms / 2).max(8);
    for (idx, uname) in users.iter().enumerate() {
        if state.0.runtime.stop_requested.load(Ordering::Relaxed) {
            state.log("info", "Streak backfill stopped by user.").await;
            break;
        }
        let hint = state.0.db.get_known_user_id(uname).ok().flatten();
        match client.fetch_profile(uname, hint.as_deref()).await {
            Ok(Some(profile)) => {
                let actual = profile.username.clone();
                match state.0.db.update_user_profile_only(&profile) {
                    Ok(_) => {
                        updated += 1;
                        state.0.runtime.crawled_this_run.store(updated as u64, Ordering::Relaxed);
                        *state.0.runtime.last_user.write().await = actual.clone();
                        if settings.plugin_gephi && settings.gephi_enabled {
                            let events = {
                                let mut tracker = state.0.gephi_tracker.lock();
                                tracker.profile_events(&profile, &[], &[], 0, &settings.start_username)
                            };
                            if !events.is_empty() {
                                let gs = settings.clone();
                                tokio::spawn(async move {
                                    let _ = crate::gephi::push_live_events(&gs, events).await;
                                });
                            }
                        }
                        if idx % 5 == 0 || idx + 1 == total {
                            state.log("info", format!(
                                "-> [Streak Backfill {}/{}] '{}' -> Streak: {}",
                                idx + 1, total, actual, profile.streak
                            )).await;
                        }
                    }
                    Err(e) => {
                        state.log("warn", format!("[Streak Backfill Warning] '{}': {}", uname, e)).await;
                    }
                }
            }
            Ok(None) => {
                if idx % 10 == 0 {
                    state.log("debug", format!("[Streak Backfill] '{}' not found on Duolingo", uname)).await;
                }
            }
            Err(e) => {
                state.log("warn", format!("[Streak Backfill Warning] '{}': {}", uname, e)).await;
            }
        }
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }
    state.log("info", format!("Backfill complete! Updated {}/{} profiles.", updated, total)).await;
    Ok(())
}
