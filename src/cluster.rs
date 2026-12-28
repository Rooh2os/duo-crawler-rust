use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::model::{Friend, Profile, WorkerStatus};
use crate::state::AppState;

#[derive(Debug, Deserialize, Serialize)]
pub struct LeaseRequest {
    pub node_name: String,
    pub want: usize,
    pub secret: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LeaseTask {
    pub username: String,
    pub depth: u32,
    pub user_id_hint: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LeaseResponse {
    pub tasks: Vec<LeaseTask>,
    pub settings: LeaseSettings,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct LeaseSettings {
    pub crawl_direction: String,
    pub skip_scanned: bool,
    pub request_delay_ms: u64,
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
}

fn now_unix() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

fn check_secret(settings_secret: &str, provided: &Option<String>) -> Result<()> {
    if settings_secret.is_empty() { return Ok(()); }
    let Some(p) = provided else { return Err(anyhow!("missing cluster secret")); };
    if p != settings_secret { return Err(anyhow!("invalid cluster secret")); }
    Ok(())
}

/// Primary: lease out a batch of tasks to a worker.
pub async fn lease_tasks(state: &AppState, req: LeaseRequest, worker_ip: String) -> Result<LeaseResponse> {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return Err(anyhow!("Cluster plugin disabled"));
    }
    check_secret(&settings.cluster_secret, &req.secret)?;

    let want = req.want.clamp(1, settings.cluster_batch_size.max(1));
    let ttl = settings.cluster_lease_ttl_secs.max(15);
    let now = now_unix();

    // Update worker registry
    {
        let mut workers = state.0.workers.lock();
        let entry = workers.entry(req.node_name.clone()).or_insert(WorkerStatus {
            node_name: req.node_name.clone(),
            ip: worker_ip.clone(),
            last_seen_secs: 0,
            crawled: 0,
            rate_per_min: 0.0,
            in_flight: 0,
            online: true,
        });
        entry.ip = worker_ip.clone();
        entry.last_seen_secs = 0;
        entry.online = true;
    }

    // Clean expired leases
    {
        let mut leases = state.0.leases.lock();
        leases.retain(|_, (_, exp)| *exp > now);
    }

    // Build candidate tasks from checkpoint queue first, else from uncrawled users.
    let mut tasks: Vec<LeaseTask> = Vec::new();

    // Prefer checkpoint queue (when primary is running/paused)
    if let Ok(Some((_start, _visited, queue, _cc))) = state.0.db.load_checkpoint() {
        let leases = state.0.leases.lock();
        for (username, depth) in queue.iter() {
            let k = username.to_lowercase();
            if leases.contains_key(&k) { continue; }
            // Skip if already crawled
            if let Ok(true) = state.0.db.is_crawled(username) { continue; }
            tasks.push(LeaseTask { username: username.clone(), depth: *depth, user_id_hint: state.0.db.get_known_user_id(username).ok().flatten() });
            if tasks.len() >= want { break; }
        }
    }

    // Fallback: uncrawled users from DB (useful to distribute initial backlog)
    if tasks.is_empty() {
        let leases = state.0.leases.lock();
        let uncrawled = state.0.db.uncrawled_users(want * 3).unwrap_or_default();
        for username in uncrawled {
            let k = username.to_lowercase();
            if leases.contains_key(&k) { continue; }
            tasks.push(LeaseTask { username: username.clone(), depth: 0, user_id_hint: state.0.db.get_known_user_id(&username).ok().flatten() });
            if tasks.len() >= want { break; }
        }
    }

    // Register leases
    {
        let mut leases = state.0.leases.lock();
        for t in &tasks {
            leases.insert(t.username.to_lowercase(), (req.node_name.clone(), now + ttl));
        }
    }
    // update in-flight count for worker
    {
        let mut workers = state.0.workers.lock();
        if let Some(entry) = workers.get_mut(&req.node_name) {
            entry.in_flight = tasks.len();
            entry.last_seen_secs = 0;
        }
    }

    state.log("debug", format!("leased {} tasks to {} ({})", tasks.len(), req.node_name, worker_ip)).await;

    Ok(LeaseResponse {
        tasks,
        settings: LeaseSettings {
            crawl_direction: settings.crawl_direction,
            skip_scanned: settings.skip_scanned,
            request_delay_ms: settings.request_delay_ms,
        },
    })
}

/// Primary: accept results from a worker.
pub async fn submit_results(state: &AppState, req: SubmitRequest, worker_ip: String) -> Result<SubmitResponse> {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return Err(anyhow!("Cluster plugin disabled"));
    }
    check_secret(&settings.cluster_secret, &req.secret)?;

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

    // Update the shared checkpoint queue with newly discovered neighbors so
    // workers can lease the next BFS frontier instead of stopping at depth 0.
    let existing = state.0.db.load_checkpoint()?;
    if existing.is_some() || accepted > 0 {
        let (start, visited_vec, mut queue, mut crawled_count) = match existing {
            Some(v) => v,
            None => {
                let first = req.results.iter().find(|r| r.profile.is_some()).map(|r| r.username.clone())
                    .unwrap_or_else(|| settings.start_username.clone());
                let start = if settings.start_username.trim().is_empty() { first } else { settings.start_username.clone() };
                (start, Vec::new(), Vec::new(), 0u64)
            }
        };
        let mut visited: HashSet<String> = visited_vec.into_iter().map(|u| u.to_lowercase()).collect();
        // Remove completed/not-found tasks from the queue, but keep transient failures
        // so another worker can retry them.
        let finished_lower: HashSet<String> = req.results.iter()
            .filter(|r| r.profile.is_some() || r.error.as_deref() == Some("not found"))
            .map(|r| r.username.to_lowercase())
            .collect();
        queue.retain(|(u, _)| !finished_lower.contains(&u.to_lowercase()));
        let mut in_queue: HashSet<String> = queue.iter().map(|(u, _)| u.to_lowercase()).collect();

        let include_followers = settings.crawl_direction == "both" || settings.crawl_direction == "followers";
        let include_following = settings.crawl_direction == "both" || settings.crawl_direction == "following";
        for r in &req.results {
            let lower = r.username.to_lowercase();
            visited.insert(lower.clone());
            let Some(_) = &r.profile else { continue };
            if let Some(max_depth) = settings.max_depth {
                if r.depth >= max_depth { continue; }
            }
            let next_depth = r.depth + 1;
            let mut push_list = |list: &[Friend]| {
                for f in list {
                    let k = f.username.to_lowercase();
                    if visited.contains(&k) || !in_queue.insert(k) { continue; }
                    queue.push((f.username.clone(), next_depth));
                }
            };
            if include_followers { push_list(&r.followers); }
            if include_following { push_list(&r.following); }
        }
        crawled_count += accepted as u64;
        let visited_out: Vec<String> = visited.into_iter().collect();
        state.0.db.save_checkpoint(&start, &visited_out, &queue, crawled_count)?;
    }

    // remove leases
    {
        let mut leases = state.0.leases.lock();
        for k in to_unlease {
            leases.remove(&k);
        }
    }
    // update worker stats
    {
        let mut workers = state.0.workers.lock();
        let entry = workers.entry(req.node_name.clone()).or_insert(WorkerStatus {
            node_name: req.node_name.clone(),
            ip: worker_ip.clone(),
            last_seen_secs: 0,
            crawled: 0,
            rate_per_min: 0.0,
            in_flight: 0,
            online: true,
        });
        entry.ip = worker_ip;
        entry.last_seen_secs = 0;
        entry.online = true;
        entry.crawled += accepted as u64;
        entry.in_flight = 0;
    }

    state.log("info", format!("worker {} submitted {} results ({} accepted)", req.node_name, req.results.len(), accepted)).await;
    Ok(SubmitResponse { ok: true, accepted })
}

/// Worker loop: polls primary for leases, crawls them, submits results.
pub async fn run_worker_loop(state: AppState) {
    state.log("info", "Worker loop started").await;
    let http = reqwest::Client::builder().timeout(Duration::from_secs(30)).build().unwrap();
    loop {
        if state.0.runtime.stop_requested.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            // in worker mode stop_requested means pause; resume clears the flag
            continue;
        }
        let settings = state.settings().await;
        if settings.cluster_mode != "worker" || !settings.plugin_cluster {
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }
        if state.0.runtime.paused.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }

        let primary = settings.cluster_primary_url.trim_end_matches('/').to_string();
        let node_name = settings.cluster_node_name.clone();
        let secret = settings.cluster_secret.clone();
        let want = settings.cluster_batch_size.clamp(1, 128);

        // Lease
        let lease_url = format!("{}/api/cluster/lease", primary);
        let lease_req = LeaseRequest { node_name: node_name.clone(), want, secret: Some(secret.clone()) };
        let resp = http.post(&lease_url).json(&lease_req).send().await;
        let lease: LeaseResponse = match resp {
            Ok(r) => {
                if !r.status().is_success() {
                    let status = r.status();
                    let t = r.text().await.unwrap_or_default();
                    state.log("warn", format!("lease failed {}: {}", status, t)).await;
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    continue;
                }
                match r.json().await {
                    Ok(v) => v,
                    Err(e) => { state.log("warn", format!("lease decode error: {}", e)).await; tokio::time::sleep(Duration::from_secs(2)).await; continue; }
                }
            }
            Err(e) => {
                state.log("warn", format!("primary unreachable: {}", e)).await;
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
        };

        if lease.tasks.is_empty() {
            tokio::time::sleep(Duration::from_secs(3)).await;
            continue;
        }

        state.log("info", format!("leased {} tasks from primary", lease.tasks.len())).await;
        let mut results: Vec<SubmittedResult> = Vec::new();
        let client = crate::duolingo::DuolingoClient::new(&settings.jwt_token).unwrap_or_else(|_| state.0.http.clone());

        // Crawl tasks concurrently with bounded parallelism
        let mut joinset = tokio::task::JoinSet::new();
        let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(settings.workers.clamp(1, 64)));
        for task in lease.tasks {
            let permit = sem.clone().acquire_owned().await.unwrap();
            let client = client.clone();
            let direction = lease.settings.crawl_direction.clone();
            let delay = lease.settings.request_delay_ms;
            joinset.spawn(async move {
                let _p = permit;
                crawl_task(client, task, direction, delay).await
            });
        }
        while let Some(r) = joinset.join_next().await {
            if let Ok(sr) = r { results.push(sr); }
        }

        // Submit
        let submit_url = format!("{}/api/cluster/submit", primary);
        let submit_req = SubmitRequest { node_name: node_name.clone(), secret: Some(secret.clone()), results };
        match http.post(&submit_url).json(&submit_req).send().await {
            Ok(r) if r.status().is_success() => {
                state.log("info", format!("submitted batch to primary ({})", submit_req.results.len())).await;
            }
            Ok(r) => {
                let status = r.status();
                let t = r.text().await.unwrap_or_default();
                state.log("warn", format!("submit failed {}: {}", status, t)).await;
            }
            Err(e) => {
                state.log("warn", format!("submit error: {}", e)).await;
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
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
    let uid = profile.user_id.clone().unwrap_or_default();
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
