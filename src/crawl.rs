use anyhow::{anyhow, Result};
use rand::seq::SliceRandom;
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::task::JoinSet;

use crate::duolingo::{backoff_ms, DuolingoClient};
use crate::model::{Friend, Profile};
use crate::state::AppState;

#[derive(Clone, Debug)]
struct QueueItem {
    username: String,
    depth: u32,
    user_id_hint: Option<String>,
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
    let mut crawled_count: u64 = 0;

    if resume {
        if let Some((start_u, v, q, cc)) = state.0.db.load_checkpoint()? {
            visited = v.into_iter().map(|s| s.to_lowercase()).collect();
            for (u, d) in q {
                let k = u.to_lowercase();
                if visited.contains(&k) || !queued.insert(k) { continue; }
                queue.push_back(QueueItem { username: u, depth: d, user_id_hint: None });
            }
            crawled_count = cc;
            state.log("info", format!("Resuming crawl from checkpoint (start=@{}, visited={}, queue={})", start_u, visited.len(), queue.len())).await;
        } else {
            state.log("warn", "No checkpoint found; starting fresh").await;
            let k = start.to_lowercase();
            queued.insert(k);
            queue.push_back(QueueItem { username: start.clone(), depth: 0, user_id_hint: None });
        }
    } else {
        state.0.db.clear_checkpoint()?;
        let k = start.to_lowercase();
        queued.insert(k);
        queue.push_back(QueueItem { username: start.clone(), depth: 0, user_id_hint: None });
        state.log("info", format!("Starting crawl at @{} (depth={:?}, max_profiles={:?}, workers={})", start, settings.max_depth, settings.max_profiles, settings.workers)).await;
    }

    state.0.runtime.crawled_this_run.store(crawled_count, Ordering::Relaxed);

    let client = crate::duolingo::DuolingoClient::new(&settings.jwt_token).unwrap_or_else(|_| state.0.http.clone());
    let mut joinset: JoinSet<Result<CrawlOutcome>> = JoinSet::new();

    // main scheduler loop
    loop {
        if state.0.runtime.stop_requested.load(Ordering::Relaxed) {
            break;
        }

        // fill workers
        while joinset.len() < settings.workers {
            if let Some(item) = next_item(&mut queue, &mut queued, &settings.crawl_order) {
                let key = item.username.to_lowercase();
                if visited.contains(&key) {
                    continue;
                }
                // stop conditions
                if let Some(max_depth) = settings.max_depth {
                    if item.depth > max_depth {
                        // depth limit reached: do not crawl, but keep in queue? no, just drop
                        continue;
                    }
                }
                if let Some(max_profiles) = settings.max_profiles {
                    if crawled_count + (joinset.len() as u64) >= max_profiles {
                        break;
                    }
                }

                // skip scanned optimization
                if settings.skip_scanned {
                    if let Ok(Some(cached)) = state.0.db.get_cached_user_for_skip(&item.username) {
                        visited.insert(key.clone());
                        // expand neighbors from cached edges without network
                        enqueue_neighbors(&settings, &mut queue, &mut queued, &visited, item.depth, &cached.followers, &cached.following);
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
            // maybe finished
            if queue.is_empty() {
                break;
            } else {
                // nothing to schedule but queue not empty (e.g. all skipped/filtered) - loop again
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        }

        // wait for one task
        let Some(res) = joinset.join_next().await else { break; };
        state.0.runtime.in_flight.fetch_sub(1, Ordering::Relaxed);
        match res {
            Ok(Ok(outcome)) => {
                if let Some(profile) = outcome.profile {
                    crawled_count += 1;
                    state.0.runtime.crawled_this_run.store(crawled_count, Ordering::Relaxed);
                    state.0.runtime.current_depth.store(outcome.depth as u64, Ordering::Relaxed);
                    *state.0.runtime.last_user.write().await = profile.username.clone();

                    // persist
                    if let Err(e) = state.0.db.save_crawl_result(&profile, &outcome.followers, &outcome.following, outcome.depth) {
                        state.log("error", format!("DB save error for @{}: {}", profile.username, e)).await;
                    }
                    if let Some(err) = &outcome.error {
                        state.log("warn", format!("@{} social fetch issue: {} (profile saved; check JWT/token permissions)", profile.username, err)).await;
                    }
                    // enqueue neighbors
                    let f_names: Vec<String> = outcome.followers.iter().map(|f| f.username.clone()).collect();
                    let g_names: Vec<String> = outcome.following.iter().map(|f| f.username.clone()).collect();
                    enqueue_neighbors(&settings, &mut queue, &mut queued, &visited, outcome.depth, &f_names, &g_names);

                    state.log("info", format!(
                        "crawled @{} (depth {}, +{} followers, +{} following, queue={})",
                        profile.username, outcome.depth, outcome.followers.len(), outcome.following.len(), queue.len()
                    )).await;

                    // periodic checkpoint
                    if crawled_count % 10 == 0 {
                        save_checkpoint(&state, &settings.start_username, &visited, &queue, crawled_count).await;
                    }
                    maybe_discord_progress(&state, crawled_count).await;
                } else if let Some(err) = &outcome.error {
                    state.log("warn", format!("@{}: {}", outcome.username, err)).await;
                    // if not found or unauthorized, just continue; on rate limit we requeue once
                    if outcome.rate_limited {
                        // requeue with small backoff marker by pushing front eventually
                        let k = outcome.username.to_lowercase();
                        visited.remove(&k);
                        if queued.insert(k) {
                            queue.push_front(QueueItem { username: outcome.username.clone(), depth: outcome.depth, user_id_hint: outcome.user_id.clone() });
                        }
                        backoff_ms(500, outcome.attempt).await;
                    }
                }
            }
            Ok(Err(e)) => {
                state.log("error", format!("Task error: {:#}", e)).await;
            }
            Err(e) => {
                state.log("error", format!("Join error: {}", e)).await;
            }
        }

        // periodic checkpoint by time/loop
        if crawled_count % 10 != 0 && joinset.is_empty() {
            save_checkpoint(&state, &settings.start_username, &visited, &queue, crawled_count).await;
        }
    }

    // drain remaining (on stop)
    while let Some(res) = joinset.join_next().await {
        state.0.runtime.in_flight.fetch_sub(1, Ordering::Relaxed);
        if let Ok(Ok(outcome)) = res {
            if let Some(profile) = outcome.profile {
                crawled_count += 1;
                let _ = state.0.db.save_crawl_result(&profile, &outcome.followers, &outcome.following, outcome.depth);
                let f_names: Vec<String> = outcome.followers.iter().map(|f| f.username.clone()).collect();
                let g_names: Vec<String> = outcome.following.iter().map(|f| f.username.clone()).collect();
                let settings = state.settings().await;
                enqueue_neighbors(&settings, &mut queue, &mut queued, &visited, outcome.depth, &f_names, &g_names);
            }
        }
    }

    save_checkpoint(&state, &settings.start_username, &visited, &queue, crawled_count).await;
    if queue.is_empty() {
        state.0.db.clear_checkpoint()?;
        state.log("info", format!("Crawl complete. crawled_this_run={}", crawled_count)).await;
    } else {
        state.log("info", format!("Crawl paused/stopped. queue={} visited={}", queue.len(), visited.len())).await;
    }
    Ok(())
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
}

async fn crawl_one(state: AppState, client: DuolingoClient, item: QueueItem, direction: String, delay_ms: u64) -> Result<CrawlOutcome> {
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    let username = item.username.clone();
    let mut attempt = 0u32;
    let profile_res = loop {
        attempt += 1;
        match client.fetch_profile(&username, item.user_id_hint.as_deref()).await {
            Ok(p) => break Ok(p),
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("rate_limited:429") && attempt < 4 {
                    backoff_ms(600, attempt).await;
                    continue;
                }
                break Err(e);
            }
        }
    };

    let profile = match profile_res {
        Ok(Some(p)) => p,
        Ok(None) => {
            return Ok(CrawlOutcome { username, depth: item.depth, user_id: item.user_id_hint, profile: None, followers: vec![], following: vec![], error: Some("not found".into()), rate_limited: false, attempt });
        }
        Err(e) => {
            let msg = e.to_string();
            let rate_limited = msg.contains("rate_limited:429");
            return Ok(CrawlOutcome { username, depth: item.depth, user_id: item.user_id_hint, profile: None, followers: vec![], following: vec![], error: Some(msg), rate_limited, attempt });
        }
    };

    let mut followers: Vec<Friend> = Vec::new();
    let mut following: Vec<Friend> = Vec::new();
    let mut social_error: Option<String> = None;
    let uid = profile.user_id.clone().unwrap_or_default();
    if !uid.is_empty() {
        let want_followers = direction == "both" || direction == "followers";
        let want_following = direction == "both" || direction == "following";
        // fetch concurrently
        let (fo, fi) = tokio::join!(
            async { if want_followers { client.fetch_followers(&uid).await } else { Ok(vec![]) } },
            async { if want_following { client.fetch_following(&uid).await } else { Ok(vec![]) } },
        );
        let mut errs = Vec::new();
        match fo { Ok(v) => followers = v, Err(e) => errs.push(format!("followers: {}", e)) }
        match fi { Ok(v) => following = v, Err(e) => errs.push(format!("following: {}", e)) }
        if !errs.is_empty() { social_error = Some(errs.join("; ")); }
    } else {
        state.log("warn", format!("@{} has no user_id; skipping social lists", profile.username)).await;
    }

    Ok(CrawlOutcome { username: profile.username.clone(), depth: item.depth, user_id: profile.user_id.clone(), profile: Some(profile), followers, following, error: social_error, rate_limited: false, attempt })
}

fn next_item(queue: &mut VecDeque<QueueItem>, queued: &mut HashSet<String>, order: &str) -> Option<QueueItem> {
    let item = match order {
        "dfs" => queue.pop_back(),
        "random" => {
            if queue.is_empty() { return None; }
            let idx = {
                let mut rng = rand::thread_rng();
                (0..queue.len()).collect::<Vec<_>>().choose(&mut rng).copied().unwrap_or(0)
            };
            queue.remove(idx)
        }
        // bfs and fifo both pop_front; queue is naturally BFS when we append
        _ => queue.pop_front(),
    };
    if let Some(ref it) = item {
        queued.remove(&it.username.to_lowercase());
    }
    item
}

fn enqueue_neighbors(settings: &crate::config::Settings, queue: &mut VecDeque<QueueItem>, queued: &mut HashSet<String>, visited: &HashSet<String>, depth: u32, followers: &[String], following: &[String]) {
    let next_depth = depth + 1;
    if let Some(max_depth) = settings.max_depth {
        if next_depth > max_depth { return; }
    }
    let mut push = |name: &String| {
        let k = name.to_lowercase();
        if visited.contains(&k) { return; }
        if !queued.insert(k) { return; }
        queue.push_back(QueueItem { username: name.clone(), depth: next_depth, user_id_hint: None });
    };
    if settings.crawl_direction == "both" || settings.crawl_direction == "followers" {
        for n in followers { push(n); }
    }
    if settings.crawl_direction == "both" || settings.crawl_direction == "following" {
        for n in following { push(n); }
    }
}

async fn save_checkpoint(state: &AppState, start: &str, visited: &HashSet<String>, queue: &VecDeque<QueueItem>, crawled_count: u64) {
    let visited_vec: Vec<String> = visited.iter().cloned().collect();
    let queue_vec: Vec<(String, u32)> = queue.iter().map(|q| (q.username.clone(), q.depth)).collect();
    if let Err(e) = state.0.db.save_checkpoint(start, &visited_vec, &queue_vec, crawled_count) {
        let _ = e; // non-fatal
    }
}

async fn maybe_discord_progress(state: &AppState, crawled_count: u64) {
    let settings = state.settings().await;
    if !settings.plugin_discord || !settings.discord_enabled || settings.discord_webhook_url.trim().is_empty() { return; }
    let step = settings.discord_periodic_profiles.max(1);
    if crawled_count == 0 || crawled_count % step != 0 { return; }
    let stats = state.0.db.stats().unwrap_or_default();
    let msg = format!("Progress: crawled {} profiles this run | DB users={} edges={} crawled={}", crawled_count, stats.users, stats.edges, stats.crawled);
    let _ = crate::discord::send_webhook(&settings.discord_webhook_url, &msg).await;
}
