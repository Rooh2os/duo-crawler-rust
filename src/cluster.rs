use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::model::{Friend, Profile, WorkerStatus};
use crate::state::AppState;

#[derive(Debug, Deserialize, Serialize)]
pub struct LeaseRequest {
    #[serde(default)]
    pub node_name: String,
    #[serde(default = "default_want", alias = "batch_size")]
    pub want: usize,
    #[serde(default, alias = "worker_port")]
    pub port: Option<u16>,
    #[serde(default)]
    pub secret: Option<String>,
}

fn default_want() -> usize { 16 }

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LeaseTask {
    pub username: String,
    pub depth: u32,
    pub user_id_hint: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LeaseResponse {
    pub ok: bool,
    pub active: bool,
    pub tasks: Vec<LeaseTask>,
    pub settings: LeaseSettings,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub jwt_token: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LeaseSettings {
    pub crawl_direction: String,
    pub skip_scanned: bool,
    pub request_delay_ms: u64,
    pub use_simulation: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SubmitRequest {
    pub node_name: String,
    pub secret: Option<String>,
    pub results: Vec<SubmittedResult>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct SubmittedResult {
    pub username: String,
    pub depth: u32,
    pub profile: Option<Profile>,
    pub followers: Vec<Friend>,
    pub following: Vec<Friend>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SubmitResponse {
    pub ok: bool,
    pub accepted: usize,
    pub committed: usize,
}

fn now_unix() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

// Sentinel owner used for primary-local in-flight profiles. Storing them in
// the same map as worker leases makes claiming and exclusion atomic, while the
// far-future expiry keeps them out of worker lease reclamation. They are
// filtered out of worker telemetry/counters.
const LOCAL_LEASE_NAME: &str = "\0primary-local";
const LOCAL_LEASE_EXPIRY: u64 = u64::MAX;

/// Number of profiles currently leased to cluster workers.
pub fn lease_in_flight(state: &AppState) -> usize {
    state
        .0
        .leases
        .lock()
        .iter()
        .filter(|(_, (owner, _))| owner != LOCAL_LEASE_NAME)
        .count()
}

/// Whether a lowercase username is currently leased to a worker or claimed by
/// a primary-local in-flight task.
pub fn is_leased(state: &AppState, username_lower: &str) -> bool {
    state.0.leases.lock().contains_key(username_lower)
}

/// Atomically claim a lowercase username for primary-local processing. Returns
/// false if a worker lease or another local claim already owns it.
pub fn reserve_local_lease(state: &AppState, username_lower: &str) -> bool {
    let mut leases = state.0.leases.lock();
    if leases.contains_key(username_lower) {
        return false;
    }
    leases.insert(
        username_lower.to_string(),
        (LOCAL_LEASE_NAME.to_string(), LOCAL_LEASE_EXPIRY),
    );
    true
}

/// Release a primary-local claim (leaves worker leases untouched).
pub fn release_local_lease(state: &AppState, username_lower: &str) {
    let mut leases = state.0.leases.lock();
    if matches!(leases.get(username_lower), Some((owner, _)) if owner == LOCAL_LEASE_NAME) {
        leases.remove(username_lower);
    }
}

fn release_worker_lease(
    leases: &mut std::collections::HashMap<String, (String, u64)>,
    username_lower: &str,
) {
    if matches!(leases.get(username_lower), Some((owner, _)) if owner != LOCAL_LEASE_NAME) {
        leases.remove(username_lower);
    }
}

/// Drop expired leases and return how many were reclaimed. Reclaimed tasks
/// remain in the persisted frontier and can be leased or crawled again.
pub fn reclaim_expired_leases(state: &AppState) -> usize {
    let now = now_unix();
    let mut leases = state.0.leases.lock();
    let expired: Vec<String> = leases
        .iter()
        .filter(|(_, (_, exp))| *exp <= now)
        .map(|(u, _)| u.clone())
        .collect();
    for low in &expired {
        leases.remove(low);
    }
    expired.len()
}

fn check_secret(settings_secret: &str, provided: &Option<String>) -> Result<()> {
    if settings_secret.is_empty() { return Ok(()); }
    let Some(p) = provided else { return Err(anyhow!("Missing cluster shared secret")); };
    if p != settings_secret { return Err(anyhow!("Invalid cluster shared secret")); }
    Ok(())
}

/// Primary: lease out a batch of tasks to a worker.
pub async fn lease_tasks(state: &AppState, req: LeaseRequest, worker_ip: String) -> Result<LeaseResponse> {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return Err(anyhow!("Cluster plugin disabled"));
    }
    check_secret(&settings.cluster_secret, &req.secret)?;
    if settings.cluster_mode != "primary" {
        return Err(anyhow!("Target node is configured as a Worker, not the Primary Coordinator"));
    }

    let want = req.want.clamp(1, settings.cluster_batch_size.max(1).min(128));
    let ttl = settings.cluster_lease_ttl_secs.max(15);
    let now = now_unix();
    let worker_name = if req.node_name.trim().is_empty() { "Worker".to_string() } else { req.node_name.trim().to_string() };
    let worker_port = req.port.unwrap_or(8000);

    // Register/update worker node and capture whether it is newly linked.
    let is_new_worker = {
        let mut workers = state.0.workers.lock();
        let is_new = !workers.contains_key(&worker_name);
        let entry = workers.entry(worker_name.clone()).or_insert(WorkerStatus {
            node_name: worker_name.clone(),
            ip: worker_ip.clone(),
            port: worker_port,
            last_seen_secs: 0,
            crawled: 0,
            rate_per_min: 0.0,
            in_flight: 0,
            online: true,
            started_at: None,
            last_seen_unix: now,
        });
        entry.ip = worker_ip.clone();
        entry.port = worker_port;
        entry.last_seen_secs = 0;
        entry.last_seen_unix = now;
        entry.online = true;
        if state.0.runtime.running.load(Ordering::Relaxed) && entry.started_at.is_none() {
            entry.started_at = Some(now);
        }
        is_new
    };
    if is_new_worker {
        state.log("info", format!("[Cluster] Worker node '{}' ({}:{}) linked and ready.", worker_name, worker_ip, worker_port)).await;
    }

    // Reclaim expired leases (tasks remain in the queue/backlog so they can be leased again).
    let expired_count = {
        let mut leases = state.0.leases.lock();
        let expired: Vec<String> = leases
            .iter()
            .filter(|(_, (_, exp))| *exp <= now)
            .map(|(u, _)| u.clone())
            .collect();
        for low in &expired {
            leases.remove(low);
        }
        expired.len()
    };
    if expired_count > 0 {
        state.log("info", format!("[Cluster] Reclaimed {} timed-out lease(s) from disconnected workers.", expired_count)).await;
    }

    let active = state.0.runtime.running.load(Ordering::Relaxed)
        || state.0.runtime.backfilling.load(Ordering::Relaxed);
    let base_settings = LeaseSettings {
        crawl_direction: settings.crawl_direction.clone(),
        skip_scanned: settings.skip_scanned,
        request_delay_ms: settings.request_delay_ms,
        use_simulation: settings.use_simulation,
    };
    if !active {
        return Ok(LeaseResponse {
            ok: true,
            active: false,
            tasks: vec![],
            settings: base_settings,
            message: Some("Standing by — waiting for Primary Server to start or resume a crawl.".into()),
            jwt_token: String::new(),
        });
    }

    let mut tasks: Vec<LeaseTask> = Vec::new();

    // Profile limit check (shared with primary local crawl).
    let crawled_total = state.0.runtime.crawled_this_run.load(Ordering::Relaxed) as u64;
    let currently_leased = state.0.leases.lock().len() as u64;
    let limit_allows = if let Some(max_profiles) = settings.max_profiles {
        crawled_total + currently_leased < max_profiles
    } else { true };

    if limit_allows {
        // 1) Normalized frontier first (paused/resumed crawls, discovered frontier).
        // Reading a bounded slice avoids parsing the huge legacy JSON queue on
        // every worker lease request.
        if state.0.db.ensure_checkpoint_normalized().is_ok() {
            let leased: HashSet<String> = state.0.leases.lock().keys().cloned().collect();
            if let Ok(candidates) = state.0.db.frontier_lease_candidates_filtered(
                &leased,
                settings.max_depth,
                settings.skip_scanned,
                want,
            ) {
                for entry in candidates {
                    if tasks.len() >= want { break; }
                    let uid = entry
                        .user_id_hint
                        .filter(|s| !s.trim().is_empty())
                        .or_else(|| state.0.db.get_known_user_id(&entry.username).ok().flatten());
                    tasks.push(LeaseTask { username: entry.username, depth: entry.depth, user_id_hint: uid });
                }
            }
        }
        // 2) Fallback: uncrawled frontier users already discovered in DB
        if tasks.len() < want {
            let uncrawled = state.0.db.uncrawled_users(want * 4).unwrap_or_default();
            for username in uncrawled {
                if tasks.len() >= want { break; }
                let k = username.to_lowercase();
                if state.0.leases.lock().contains_key(&k) { continue; }
                if tasks.iter().any(|t| t.username.eq_ignore_ascii_case(&username)) { continue; }
                let depth = 0;
                let uid = state.0.db.get_known_user_id(&username).ok().flatten();
                tasks.push(LeaseTask { username, depth, user_id_hint: uid });
            }
        }
    }

    // Register granted leases atomically, skipping any profile claimed by the
    // primary (or another worker) since candidate selection.
    {
        let mut leases = state.0.leases.lock();
        tasks.retain(|t| {
            let low = t.username.to_lowercase();
            if leases.contains_key(&low) {
                false
            } else {
                leases.insert(low, (worker_name.clone(), now + ttl));
                true
            }
        });
    }
    {
        let mut workers = state.0.workers.lock();
        if let Some(entry) = workers.get_mut(&worker_name) {
            entry.in_flight = tasks.len();
            entry.last_seen_secs = 0;
            entry.last_seen_unix = now;
        }
    }

    if !tasks.is_empty() {
        state.log("debug", format!("leased {} tasks to {} ({})", tasks.len(), worker_name, worker_ip)).await;
    }

    Ok(LeaseResponse {
        ok: true,
        active: true,
        tasks,
        settings: base_settings,
        message: None,
        jwt_token: settings.jwt_token.clone(),
    })
}

/// Primary: accept results from a worker.
pub async fn submit_results(state: &AppState, req: SubmitRequest, worker_ip: String) -> Result<SubmitResponse> {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return Err(anyhow!("Cluster plugin disabled"));
    }
    check_secret(&settings.cluster_secret, &req.secret)?;
    let now = now_unix();

    let mut accepted = 0usize;
    let mut batch: Vec<(&Profile, &[Friend], &[Friend], u32, bool)> = Vec::new();
    let mut to_unlease: Vec<String> = Vec::new();

    for r in &req.results {
        to_unlease.push(r.username.to_lowercase());
        if let Some(profile) = &r.profile {
            batch.push((profile, r.followers.as_slice(), r.following.as_slice(), r.depth, r.error.is_none()));
            accepted += 1;
        }
    }

    if !batch.is_empty() {
        state.0.db.save_crawl_batch_refs_with_flags(&batch)?;
        state.0.runtime.crawled_this_run.fetch_add(accepted as u64, Ordering::Relaxed);
    }

    // Update the normalized checkpoint frontier with newly discovered
    // neighbors and completion/visited state. This is an incremental SQLite
    // transaction instead of loading+rewriting the whole JSON queue.
    let has_checkpoint = state.0.db.get_checkpoint().map(|c| c.exists).unwrap_or(false);
    if has_checkpoint || accepted > 0 {
        let first = req.results.iter().find(|r| r.profile.is_some()).map(|r| r.username.clone())
            .unwrap_or_else(|| settings.start_username.clone());
        let start_fallback = if settings.start_username.trim().is_empty() { first } else { settings.start_username.clone() };

        let mut remove_set: HashSet<String> = HashSet::new();
        let mut visited_add: Vec<String> = Vec::new();
        let mut visited_seen: HashSet<String> = HashSet::new();
        for r in &req.results {
            let low = r.username.to_lowercase();
            if r.profile.is_some() || r.error.as_deref() == Some("not found") {
                remove_set.insert(low.clone());
            }
            if visited_seen.insert(low.clone()) {
                visited_add.push(low);
            }
            if let Some(p) = &r.profile {
                let pl = p.username.to_lowercase();
                remove_set.insert(pl.clone());
                if visited_seen.insert(pl.clone()) {
                    visited_add.push(pl);
                }
            }
        }
        let include_followers = settings.crawl_direction == "both" || settings.crawl_direction == "followers";
        let include_following = settings.crawl_direction == "both" || settings.crawl_direction == "following";
        let mut new_entries: Vec<(String, u32, Option<String>)> = Vec::new();
        let mut new_seen: HashSet<String> = HashSet::new();
        for r in &req.results {
            let Some(_profile) = &r.profile else { continue };
            if r.error.is_some() { continue; }
            if let Some(max_depth) = settings.max_depth {
                if r.depth >= max_depth { continue; }
            }
            let next_depth = r.depth + 1;
            let mut push_list = |list: &[Friend]| {
                for f in list {
                    let k = f.username.to_lowercase();
                    if visited_seen.contains(&k) || !new_seen.insert(k) { continue; }
                    new_entries.push((f.username.clone(), next_depth, f.user_id.clone()));
                }
            };
            if include_followers { push_list(&r.followers); }
            if include_following { push_list(&r.following); }
        }
        let remove_vec: Vec<String> = remove_set.into_iter().collect();
        let stats = state.0.db.apply_worker_submit(
            &start_fallback,
            &remove_vec,
            &visited_add,
            &new_entries,
            accepted as u64,
        )?;
        state.0.runtime.queue_size.store(stats.queue_count as u64, Ordering::Relaxed);
    }

    // Remove leases (both requested/canonical profile names). Never remove a
    // primary-local claim via a worker submission.
    {
        let mut leases = state.0.leases.lock();
        for k in &to_unlease { release_worker_lease(&mut leases, k); }
        for r in &req.results {
            if let Some(p) = &r.profile {
                release_worker_lease(&mut leases, &p.username.to_lowercase());
            }
        }
    }
    // Update worker stats/rates.
    let worker_name = if req.node_name.trim().is_empty() { "Worker".to_string() } else { req.node_name.trim().to_string() };
    {
        let mut workers = state.0.workers.lock();
        let entry = workers.entry(worker_name.clone()).or_insert(WorkerStatus {
            node_name: worker_name.clone(),
            ip: worker_ip.clone(),
            port: 8000,
            last_seen_secs: 0,
            crawled: 0,
            rate_per_min: 0.0,
            in_flight: 0,
            online: true,
            started_at: Some(now),
            last_seen_unix: now,
        });
        if !worker_ip.is_empty() && worker_ip != "unknown" { entry.ip = worker_ip; }
        entry.last_seen_secs = 0;
        entry.last_seen_unix = now;
        entry.online = true;
        if entry.started_at.is_none() { entry.started_at = Some(now); }
        entry.crawled += accepted as u64;
        let elapsed = now.saturating_sub(entry.started_at.unwrap_or(now)).max(1) as f64;
        entry.rate_per_min = (entry.crawled as f64 / elapsed) * 60.0;
        entry.in_flight = 0;
    }

    if accepted > 0 || !req.results.is_empty() {
        state.log("info", format!("worker {} submitted {} results ({} accepted)", worker_name, req.results.len(), accepted)).await;
    }
    Ok(SubmitResponse { ok: true, accepted, committed: accepted })
}

fn status_ts_unix(state: &AppState) -> Option<u64> {
    // started_at is an RFC3339 string in a tokio RwLock; use blocking try_read.
    if let Ok(guard) = state.0.runtime.started_at.try_read() {
        if let Some(ts) = guard.as_deref() {
            if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(ts) {
                return Some(dt.timestamp().max(0) as u64);
            }
        }
    }
    None
}

pub async fn cluster_telemetry(state: &AppState) -> Value {
    let settings = state.settings().await;
    let now = now_unix();
    let node_name = state.0.config.read().await.settings.cluster_node_name.clone();
    let total_crawled = state.0.runtime.crawled_this_run.load(Ordering::Relaxed);
    let running = state.0.runtime.running.load(Ordering::Relaxed) || state.0.runtime.backfilling.load(Ordering::Relaxed);
    let started = status_ts_unix(state);
    let total_elapsed = started.map(|s| now.saturating_sub(s)).unwrap_or(1).max(1) as f64;
    let total_rate = if started.is_some() { (total_crawled as f64 / total_elapsed) * 60.0 } else { 0.0 };

    if !settings.plugin_cluster {
        return json!({
            "enabled": false, "mode": "primary", "node_name": node_name,
            "leased_in_flight": 0, "primary_crawled": total_crawled,
            "primary_rate_per_min": total_rate.round(),
            "total_rate_per_min": total_rate.round(),
            "worker_standby": false, "worker_paused": false, "workers": []
        });
    }

    let leases = state.0.leases.lock().clone();
    let mut in_flight_by_worker: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut worker_lease_count = 0usize;
    for (_u, (wname, _exp)) in &leases {
        if wname == LOCAL_LEASE_NAME {
            continue;
        }
        worker_lease_count += 1;
        *in_flight_by_worker.entry(wname.clone()).or_insert(0) += 1;
    }
    let workers_snapshot = state.workers_snapshot();
    let mut workers_out = Vec::new();
    let mut workers_total_crawled = 0u64;
    for w in &workers_snapshot {
        let age = if w.last_seen_unix > 0 { now.saturating_sub(w.last_seen_unix) } else { w.last_seen_secs };
        workers_total_crawled += w.crawled;
        let w_start = w.started_at.unwrap_or(started.unwrap_or(now));
        let end = if running { now } else { w.last_seen_unix.max(w_start + 1) };
        let elapsed_w = end.saturating_sub(w_start).max(1) as f64;
        let w_rate = if w.crawled > 0 { (w.crawled as f64 / elapsed_w) * 60.0 } else { 0.0 };
        workers_out.push(json!({
            "node_name": w.node_name,
            "ip": w.ip,
            "port": if w.port == 0 { 8000 } else { w.port },
            "crawled": w.crawled,
            "rate_per_min": w_rate.round(),
            "in_flight": *in_flight_by_worker.get(&w.node_name).unwrap_or(&0),
            "last_seen_sec_ago": age,
            "online": age < 30,
        }));
    }
    let primary_crawled = total_crawled.saturating_sub(workers_total_crawled);
    let primary_rate = if started.is_some() && primary_crawled > 0 {
        (primary_crawled as f64 / total_elapsed) * 60.0
    } else { 0.0 };
    let mode = settings.cluster_mode.clone();
    let standby = mode == "worker"
        && state.0.worker_standby_linked.load(Ordering::Relaxed)
        && !running;
    let paused = mode == "worker"
        && (state.0.runtime.paused.load(Ordering::Relaxed)
            || state.0.worker_manually_paused.load(Ordering::Relaxed));
    json!({
        "enabled": true,
        "mode": mode,
        "node_name": node_name,
        "leased_in_flight": worker_lease_count,
        "primary_crawled": primary_crawled,
        "primary_rate_per_min": primary_rate.round(),
        "total_rate_per_min": total_rate.round(),
        "worker_standby": standby,
        "worker_paused": paused,
        "workers": workers_out,
    })
}

/// Primary: reset per-run worker counters and leases when a new crawl starts.
pub async fn reset_primary_run(state: &AppState) {
    let now = now_unix();
    state.0.leases.lock().clear();
    let mut workers = state.0.workers.lock();
    for w in workers.values_mut() {
        w.crawled = 0;
        w.rate_per_min = 0.0;
        w.in_flight = 0;
        w.started_at = Some(now);
    }
}

fn worker_targets(state: &AppState) -> Vec<(String, String, u16)> {
    let workers = state.0.workers.lock();
    workers.values()
        .filter(|w| !w.ip.trim().is_empty() && w.ip != "unknown" && w.ip != "127.0.0.1" && w.ip != "::1")
        .map(|w| (w.node_name.clone(), w.ip.clone(), if w.port == 0 { 8000 } else { w.port }))
        .collect()
}

/// Primary: push auto-start signals to known workers when a crawl starts.
pub fn notify_workers_started(state: AppState) {
    tokio::spawn(async move {
        let settings = state.settings().await;
        if !settings.plugin_cluster || settings.cluster_mode != "primary" { return; }
        let targets = worker_targets(&state);
        if targets.is_empty() { return; }
        let secret = settings.cluster_secret.clone();
        let client = match reqwest::Client::builder().timeout(Duration::from_secs(3)).build() { Ok(c) => c, Err(_) => return };
        for (name, ip, port) in targets {
            let url = format!("http://{}:{}/api/cluster/wake", ip, port);
            match client.post(&url).json(&json!({"secret": secret})).send().await {
                Ok(r) if r.status().is_success() => {
                    tracing::info!("[Cluster] Woke worker '{}' ({})", name, url);
                }
                _ => {}
            }
        }
    });
}

/// Primary: tell workers to return to standby when crawl stops/finishes.
pub fn notify_workers_stopped(state: AppState) {
    tokio::spawn(async move {
        let settings = state.settings().await;
        if !settings.plugin_cluster || settings.cluster_mode != "primary" { return; }
        let targets = worker_targets(&state);
        if targets.is_empty() { return; }
        let secret = settings.cluster_secret.clone();
        let client = match reqwest::Client::builder().timeout(Duration::from_secs(3)).build() { Ok(c) => c, Err(_) => return };
        for (_name, ip, port) in targets {
            let url = format!("http://{}:{}/api/cluster/sleep", ip, port);
            let _ = client.post(&url).json(&json!({"secret": secret})).send().await;
        }
    });
}

/// Test connectivity to the configured primary coordinator.
pub async fn test_primary_connection(state: &AppState) -> (bool, String) {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return (false, "Cluster plugin is disabled in Settings -> Modular Plugins.".into());
    }
    let base = settings.cluster_primary_url.trim().trim_end_matches('/').to_string();
    if base.is_empty() {
        return (false, "Please enter the Primary Server's URL (e.g. http://100.118.216.8:8000).".into());
    }
    let client = match reqwest::Client::builder().timeout(Duration::from_secs(6)).build() {
        Ok(c) => c,
        Err(e) => return (false, format!("HTTP client error: {}", e)),
    };
    let url = format!("{}/api/status?since=0", base);
    match client.get(&url).send().await {
        Ok(r) if r.status().is_success() => {
            let v: Value = r.json().await.unwrap_or(Value::Null);
            let stats = v.get("stats").or_else(|| v.pointer("/status/stats"));
            let users = stats
                .and_then(|s| s.get("users").or_else(|| s.get("db_users")))
                .and_then(|x| x.as_u64()).unwrap_or(0);
            let edges = stats
                .and_then(|s| s.get("edges").or_else(|| s.get("db_edges")))
                .and_then(|x| x.as_u64()).unwrap_or(0);
            let status = v.get("status").unwrap_or(&v);
            let queue = status.get("queue_size").and_then(|x| x.as_u64()).unwrap_or(0);
            let role = status.get("mode").and_then(|x| x.as_str()).unwrap_or("primary");
            (true, format!(
                "Connected to Primary Server at {}! (Role: {}, DB: {} users, {} edges, Queue: {})",
                base, role, users, edges, queue
            ))
        }
        Ok(r) => (false, format!("Primary Server returned HTTP {}", r.status())),
        Err(e) => (false, format!("Could not reach Primary Server at {}: {}", base, e)),
    }
}

/// Worker loop: continuously leases work from the primary, crawls with a
/// sliding concurrency window, and submits batches as results complete.
pub async fn run_worker_loop(state: AppState) {
    state.log("info", "Worker loop started").await;
    let http = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap();
    let mut standby_logged = false;
    let mut last_primary_url = String::new();
    let mut task_buffer: std::collections::VecDeque<LeaseTask> = std::collections::VecDeque::new();
    let mut lease_settings: Option<LeaseSettings> = None;
    let mut lease_jwt = String::new();
    let mut client: Option<crate::duolingo::DuolingoClient> = None;
    let mut client_key = String::new();

    loop {
        if state.0.runtime.stop_requested.load(Ordering::Relaxed) || state.0.runtime.paused.load(Ordering::Relaxed)
            || state.0.worker_manually_paused.load(Ordering::Relaxed)
        {
            state.0.worker_standby_linked.store(false, Ordering::Relaxed);
            state.0.runtime.running.store(false, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        }
        let settings = state.settings().await;
        if settings.cluster_mode != "worker" || !settings.plugin_cluster {
            state.0.worker_standby_linked.store(false, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        let primary = settings.cluster_primary_url.trim().trim_end_matches('/').to_string();
        if primary.is_empty() {
            state.0.worker_standby_linked.store(false, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        if primary != last_primary_url {
            last_primary_url = primary.clone();
            standby_logged = false;
            state.log("info", format!(
                "[Cluster] Worker Node '{}' linked to Primary Server {} (auto-starts when master starts).",
                settings.cluster_node_name, primary
            )).await;
        }

        let node_name = settings.cluster_node_name.clone();
        let secret = settings.cluster_secret.clone();
        let num_workers = settings.workers.clamp(1, 64);
        let batch_size = settings.cluster_batch_size.clamp(1, 128).max(num_workers * 2).min(128);
        let port = state.0.config.read().await.port;
        let target_in_flight = num_workers;

        // Prefetch a lease batch when local task buffer is low.
        if task_buffer.len() < target_in_flight {
            let want = batch_size.max(target_in_flight - task_buffer.len()).min(128);
            let lease_url = format!("{}/api/cluster/lease", primary);
            let lease_req = LeaseRequest { node_name: node_name.clone(), want, port: Some(port), secret: Some(secret.clone()) };
            match http.post(&lease_url).json(&lease_req).send().await {
                Ok(r) if r.status().is_success() => {
                    match r.json::<LeaseResponse>().await {
                        Ok(resp) => {
                            if !resp.ok {
                                state.0.worker_standby_linked.store(false, Ordering::Relaxed);
                                if let Some(m) = resp.message { state.log("warn", format!("[Cluster] Lease rejected: {}", m)).await; }
                                tokio::time::sleep(Duration::from_secs(2)).await;
                                continue;
                            }
                            state.0.worker_standby_linked.store(true, Ordering::Relaxed);
                            lease_settings = Some(resp.settings.clone());
                            lease_jwt = resp.jwt_token;
                            if !resp.active && resp.tasks.is_empty() {
                                if state.0.runtime.running.load(Ordering::Relaxed) {
                                    state.0.runtime.running.store(false, Ordering::Relaxed);
                                    state.log("info", format!("[Cluster] Master paused/stopped — Worker '{}' returned to standby.", node_name)).await;
                                } else if !standby_logged {
                                    state.log("info", format!("[Cluster Standby] Worker '{}' ready and waiting for Primary crawl start.", node_name)).await;
                                    standby_logged = true;
                                }
                                tokio::time::sleep(Duration::from_millis(700)).await;
                                continue;
                            }
                            if resp.active {
                                standby_logged = false;
                                if !state.0.runtime.running.swap(true, Ordering::Relaxed) {
                                    state.0.runtime.crawled_this_run.store(0, Ordering::Relaxed);
                                    *state.0.runtime.started_at.write().await = Some(chrono::Utc::now().to_rfc3339());
                                    state.log("info", format!(
                                        "[Cluster] Master started crawling — Worker '{}' activated with {} worker threads (batch={}).",
                                        node_name, num_workers, batch_size
                                    )).await;
                                }
                            }
                            for t in resp.tasks { task_buffer.push_back(t); }
                        }
                        Err(e) => {
                            state.log("warn", format!("[Cluster] Lease decode error: {}", e)).await;
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            continue;
                        }
                    }
                }
                Ok(r) => {
                    let st = r.status();
                    let t = r.text().await.unwrap_or_default();
                    state.0.worker_standby_linked.store(false, Ordering::Relaxed);
                    state.log("warn", format!("[Cluster] Lease failed HTTP {}: {}", st, t.chars().take(120).collect::<String>())).await;
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
                Err(e) => {
                    state.0.worker_standby_linked.store(false, Ordering::Relaxed);
                    state.log("warn", format!("[Cluster] Primary unreachable: {}", e)).await;
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    continue;
                }
            }
        }

        if task_buffer.is_empty() {
            tokio::time::sleep(Duration::from_millis(500)).await;
            continue;
        }

        // Prepare shared client for this batch.
        let ls = lease_settings.clone().unwrap_or(LeaseSettings {
            crawl_direction: settings.crawl_direction.clone(),
            skip_scanned: settings.skip_scanned,
            request_delay_ms: settings.request_delay_ms,
            use_simulation: settings.use_simulation,
        });
        let jwt = if settings.jwt_token.trim().is_empty() { lease_jwt.clone() } else { settings.jwt_token.clone() };
        let sim = ls.use_simulation || settings.use_simulation;
        let key = format!("{}|{}", jwt, sim);
        if client.is_none() || client_key != key {
            client = crate::duolingo::DuolingoClient::new_config(&jwt, sim).ok();
            client_key = key;
        }
        let Some(client) = client.clone() else {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        };

        // Take up to target_in_flight tasks and crawl them concurrently.
        let mut batch_tasks = Vec::new();
        while batch_tasks.len() < target_in_flight {
            if let Some(t) = task_buffer.pop_front() { batch_tasks.push(t); } else { break; }
        }
        let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(num_workers));
        let mut joinset = tokio::task::JoinSet::new();
        for task in batch_tasks {
            let permit = sem.clone().acquire_owned().await.unwrap();
            let client = client.clone();
            let direction = ls.crawl_direction.clone();
            let delay = ls.request_delay_ms;
            joinset.spawn(async move {
                let _p = permit;
                crawl_task(client, task, direction, delay).await
            });
        }
        let mut results: Vec<SubmittedResult> = Vec::new();
        while let Some(r) = joinset.join_next().await {
            if let Ok(sr) = r { results.push(sr); }
        }
        // Submit in chunks to keep payloads reasonable and DB transactions fast.
        let mut accepted_total = 0usize;
        for chunk in results.chunks(48) {
            if state.0.runtime.stop_requested.load(Ordering::Relaxed) || state.0.runtime.paused.load(Ordering::Relaxed) {
                // still submit completed work before sleeping
            }
            let submit_url = format!("{}/api/cluster/submit", primary);
            let submit_req = SubmitRequest {
                node_name: node_name.clone(),
                secret: Some(secret.clone()),
                results: chunk.to_vec(),
            };
            match http.post(&submit_url).json(&submit_req).send().await {
                Ok(r) if r.status().is_success() => {
                    let v: Value = r.json().await.unwrap_or(Value::Null);
                    let acc = v.get("accepted").and_then(|x| x.as_u64()).unwrap_or(0) as usize;
                    accepted_total += acc;
                }
                Ok(r) => {
                    state.log("warn", format!("[Cluster] Submit failed HTTP {}", r.status())).await;
                }
                Err(e) => {
                    state.log("warn", format!("[Cluster] Submit error: {}", e)).await;
                }
            }
        }
        if accepted_total > 0 {
            state.0.runtime.crawled_this_run.fetch_add(accepted_total as u64, Ordering::Relaxed);
            state.log("info", format!("[Cluster] Submitted {} results ({} accepted).", results.len(), accepted_total)).await;
        } else if !results.is_empty() {
            state.log("info", format!("[Cluster] Submitted {} results.", results.len())).await;
        }
    }
}

async fn crawl_task(client: crate::duolingo::DuolingoClient, task: LeaseTask, direction: String, delay_ms: u64) -> SubmittedResult {
    if delay_ms > 0 { tokio::time::sleep(Duration::from_millis(delay_ms)).await; }
    let mut profile = match client.fetch_profile_base(&task.username, task.user_id_hint.as_deref()).await {
        Ok(Some(p)) => p,
        Ok(None) => return SubmittedResult { username: task.username, depth: task.depth, profile: None, followers: vec![], following: vec![], error: Some("not found".into()) },
        Err(e) => return SubmittedResult { username: task.username, depth: task.depth, profile: None, followers: vec![], following: vec![], error: Some(e.to_string()) },
    };
    let uid = profile
        .user_id
        .clone()
        .or_else(|| task.user_id_hint.clone())
        .unwrap_or_default();
    let mut followers = vec![];
    let mut following = vec![];
    let mut errs = Vec::new();
    if !uid.is_empty() {
        let want_followers = direction == "both" || direction == "followers";
        let want_following = direction == "both" || direction == "following";
        let (extra, fo, fi) = tokio::join!(
            client.fetch_extra_courses(&uid),
            async { if want_followers { client.fetch_followers(&uid).await } else { Ok(vec![]) } },
            async { if want_following { client.fetch_following(&uid).await } else { Ok(vec![]) } },
        );
        if let Ok(extra) = extra {
            crate::duolingo::DuolingoClient::apply_extra_courses(&mut profile, extra);
        }
        match fo { Ok(v) => followers = v, Err(e) => errs.push(format!("followers: {}", e)) }
        match fi { Ok(v) => following = v, Err(e) => errs.push(format!("following: {}", e)) }
    }
    let error = if errs.is_empty() { None } else { Some(errs.join("; ")) };
    SubmittedResult { username: profile.username.clone(), depth: task.depth, profile: Some(profile), followers, following, error }
}
