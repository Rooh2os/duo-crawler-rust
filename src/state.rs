use anyhow::{anyhow, Result};
use parking_lot::Mutex as PMutex;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{Notify, RwLock};

use crate::config::{Config, Settings};
use crate::db::Db;
use crate::duolingo::DuolingoClient;
use crate::gephi::GephiTracker;
use crate::model::{CheckpointInfo, CrawlStatus, LogLine, WorkerStatus};
use serde_json::{json, Value};

pub struct LogBuffer {
    lines: VecDeque<LogLine>,
    next_seq: u64,
    cap: usize,
}

impl LogBuffer {
    pub fn new(cap: usize) -> Self {
        Self { lines: VecDeque::with_capacity(cap), next_seq: 1, cap }
    }
    pub fn push(&mut self, level: &str, msg: impl Into<String>) -> LogLine {
        let line = LogLine {
            seq: self.next_seq,
            ts: chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            level: level.to_string(),
            msg: msg.into(),
        };
        self.next_seq += 1;
        if self.lines.len() >= self.cap {
            self.lines.pop_front();
        }
        self.lines.push_back(line.clone());
        line
    }
    pub fn since(&self, seq: u64) -> Vec<LogLine> {
        self.lines.iter().filter(|l| l.seq > seq).cloned().collect()
    }
    pub fn clear(&mut self) {
        self.lines.clear();
    }
    pub fn latest_seq(&self) -> u64 {
        self.next_seq.saturating_sub(1)
    }
}

pub struct Runtime {
    pub running: AtomicBool,
    pub backfilling: AtomicBool,
    pub stop_requested: AtomicBool,
    pub paused: AtomicBool,
    pub crawled_this_run: AtomicU64,
    pub current_depth: AtomicU64,
    pub queue_size: AtomicU64,
    pub queue_depth_size: AtomicU64,
    pub in_flight: AtomicU64,
    pub last_user: RwLock<String>,
    pub started_at: RwLock<Option<String>>,
    pub notify: Notify,
}

impl Default for Runtime {
    fn default() -> Self {
        Self {
            running: AtomicBool::new(false),
            backfilling: AtomicBool::new(false),
            stop_requested: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            crawled_this_run: AtomicU64::new(0),
            current_depth: AtomicU64::new(0),
            queue_size: AtomicU64::new(0),
            queue_depth_size: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            last_user: RwLock::new(String::new()),
            started_at: RwLock::new(None),
            notify: Notify::new(),
        }
    }
}

#[derive(Clone)]
pub struct AppState(pub Arc<Inner>);

pub struct Inner {
    pub config: RwLock<Config>,
    pub db: Arc<Db>,
    pub http: DuolingoClient,
    pub logs: PMutex<LogBuffer>,
    pub runtime: Runtime,
    // cluster worker tracking (primary side): node_name -> WorkerStatus
    pub workers: PMutex<std::collections::HashMap<String, WorkerStatus>>,
    // cluster leases (primary side): username_lower -> (node, unix_expiry)
    pub leases: PMutex<std::collections::HashMap<String, (String, u64)>>,
    // worker loop handle flag
    pub worker_running: AtomicBool,
    pub worker_standby_linked: AtomicBool,
    pub worker_manually_paused: AtomicBool,
    // live Gephi streaming tracker
    pub gephi_tracker: PMutex<GephiTracker>,
}

pub const PLUGIN_DEFINITIONS: &[(&str, &str, &str, &str, &str)] = &[
    ("cluster", "🌐", "Tailscale Multi-Computer Cluster", "plugin_cluster", "Distribute crawling across primary + worker nodes over Tailscale/LAN."),
    ("gephi", "🕸️", "Gephi Graph Streaming & Sync", "plugin_gephi", "Live node/edge streaming, on-demand PC snapshot push and /api/gephi/stream pull."),
    ("discord", "💬", "Discord Webhook & 2-Way Bot", "plugin_discord", "Rich embed progress updates, milestone logs, webhook/bot delivery and slash/chat commands."),
    ("viewer", "👤", "User Profile Viewer Tab", "plugin_viewer", "Interactive profile lookup with V2 courses (Chess/Math/Music), raw fields and clickable friends."),
    ("exports", "📦", "Graph & CSV File Exports", "plugin_exports", "One-click CSV, JSON, GraphML, GEXF and interactive HTML network map downloads."),
];

pub fn settings_plugin_enabled(settings: &Settings, id: &str) -> bool {
    match id {
        "cluster" => settings.plugin_cluster,
        "gephi" => settings.plugin_gephi,
        "discord" => settings.plugin_discord,
        "viewer" => settings.plugin_viewer,
        "exports" => settings.plugin_exports,
        _ => false,
    }
}

pub fn plugins_status_json(settings: &Settings) -> Value {
    let items: Vec<Value> = PLUGIN_DEFINITIONS
        .iter()
        .map(|(id, icon, name, key, description)| {
            let env_var = format!("DUO_PLUGIN_{}", id.to_uppercase());
            json!({
                "id": id,
                "icon": icon,
                "name": name,
                "setting_key": key,
                "env_var": env_var,
                "description": description,
                "enabled": settings_plugin_enabled(settings, id),
            })
        })
        .collect();
    Value::Array(items)
}

impl AppState {
    pub async fn new(config: Config) -> Result<Self> {
        let db_path = config.db_path();
        let db = Arc::new(Db::open(&db_path)?);
        // A malformed stored token should not prevent the server from starting;
        // fall back to an unauthenticated client and let the user fix it in the UI.
        let http = DuolingoClient::new_config(&config.settings.jwt_token, config.settings.use_simulation).unwrap_or_else(|e| {
            tracing::warn!("Invalid stored JWT token ({}); starting without auth", e);
            DuolingoClient::new_config("", config.settings.use_simulation).expect("client")
        });
        let inner = Inner {
            config: RwLock::new(config),
            db,
            http,
            logs: PMutex::new(LogBuffer::new(4000)),
            runtime: Runtime::default(),
            workers: PMutex::new(std::collections::HashMap::new()),
            leases: PMutex::new(std::collections::HashMap::new()),
            worker_running: AtomicBool::new(false),
            worker_standby_linked: AtomicBool::new(false),
            worker_manually_paused: AtomicBool::new(false),
            gephi_tracker: PMutex::new(GephiTracker::default()),
        };
        let state = Self(Arc::new(inner));
        state.log("info", "Server initialized").await;
        Ok(state)
    }

    pub async fn log(&self, level: &str, msg: impl Into<String>) {
        let msg = msg.into();
        let line = { self.0.logs.lock().push(level, msg.clone()) };
        match level {
            "error" => tracing::error!("{}", msg),
            "warn" => tracing::warn!("{}", msg),
            "debug" => tracing::debug!("{}", msg),
            _ => tracing::info!("{}", msg),
        }
        // also notify waiters (e.g. SSE-like polling can just poll)
        let _ = line;

        // Forward selected logs to Discord (non-blocking; never re-enters for
        // Discord-generated messages so failures cannot loop).
        if let Ok(cfg) = self.0.config.try_read() {
            if crate::discord::should_forward_log(&cfg.settings, level, &msg) {
                let st = self.clone();
                let m = msg.clone();
                let lv = level.to_string();
                tokio::spawn(async move {
                    crate::discord::forward_log(&st, &lv, &m).await;
                });
            }
        }
    }

    /// Clear the in-memory Web UI activity log buffer.
    pub fn clear_logs(&self) {
        self.0.logs.lock().clear();
    }

    pub async fn settings(&self) -> Settings {
        self.0.config.read().await.settings.clone()
    }

    pub async fn update_settings(&self, mut new_settings: Settings) -> Result<Settings> {
        new_settings.sanitize();
        let mut cfg = self.0.config.write().await;
        // Blank JWT in the UI means "keep existing token" so masked settings
        // can be saved without leaking or clearing the stored token.
        if new_settings.jwt_token.trim().is_empty() && !cfg.settings.jwt_token.trim().is_empty() {
            new_settings.jwt_token = cfg.settings.jwt_token.clone();
        }
        cfg.settings = new_settings.clone();
        cfg.save_settings()?;
        drop(cfg);
        // Switching this node to worker mode at runtime should immediately
        // bring up the standby worker loop (same as boot-time worker mode).
        if new_settings.cluster_mode == "worker" && new_settings.plugin_cluster {
            self.start_worker().await;
        }
        Ok(new_settings)
    }

    pub async fn status(&self) -> Result<CrawlStatus> {
        let cfg = self.0.config.read().await;
        let stats = self.0.db.stats().unwrap_or_default();
        let checkpoint = self.0.db.get_checkpoint().unwrap_or(CheckpointInfo {
            exists: false, start_username: String::new(), visited_count: 0, queue_count: 0, updated_at: None
        });
        let active = self.0.runtime.running.load(Ordering::Relaxed)
            || self.0.runtime.backfilling.load(Ordering::Relaxed);
        let queue_size = if active {
            self.0.runtime.queue_size.load(Ordering::Relaxed) as usize
        } else {
            checkpoint.queue_count
        };
        let workers = self.workers_snapshot();
        Ok(CrawlStatus {
            running: self.0.runtime.running.load(Ordering::Relaxed),
            paused: self.0.runtime.paused.load(Ordering::Relaxed),
            mode: cfg.settings.cluster_mode.clone(),
            crawled_this_run: self.0.runtime.crawled_this_run.load(Ordering::Relaxed),
            current_depth: self.0.runtime.current_depth.load(Ordering::Relaxed) as u32,
            queue_size,
            queue_depth_size: self.0.runtime.queue_depth_size.load(Ordering::Relaxed) as usize,
            in_flight: self.0.runtime.in_flight.load(Ordering::Relaxed) as usize,
            last_user: self.0.runtime.last_user.read().await.clone(),
            started_at: self.0.runtime.started_at.read().await.clone(),
            backfilling: self.0.runtime.backfilling.load(Ordering::Relaxed),
            stats,
            checkpoint,
            workers,
        })
    }

    pub fn workers_snapshot(&self) -> Vec<WorkerStatus> {
        let mut v: Vec<WorkerStatus> = self.0.workers.lock().values().cloned().collect();
        v.sort_by(|a,b| b.crawled.cmp(&a.crawled).then(a.node_name.cmp(&b.node_name)));
        v
    }

    pub async fn start_crawl(&self, resume: bool) -> Result<String> {
        if self.0.runtime.running.swap(true, Ordering::SeqCst) {
            return Err(anyhow!("Crawl already running"));
        }
        self.0.runtime.stop_requested.store(false, Ordering::SeqCst);
        self.0.runtime.paused.store(false, Ordering::SeqCst);
        self.0.runtime.crawled_this_run.store(0, Ordering::SeqCst);
        self.0.runtime.in_flight.store(0, Ordering::SeqCst);
        self.0.runtime.queue_size.store(0, Ordering::SeqCst);
        self.0.runtime.queue_depth_size.store(0, Ordering::SeqCst);
        self.0.runtime.paused.store(false, Ordering::SeqCst);
        *self.0.runtime.started_at.write().await = Some(chrono::Utc::now().to_rfc3339());
        self.0.gephi_tracker.lock().reset();
        crate::cluster::reset_primary_run(self).await;
        crate::cluster::notify_workers_started(self.clone());
        let s = self.clone();
        tokio::spawn(async move {
            let res = crate::crawl::run_crawl(s.clone(), resume).await;
            if let Err(e) = res {
                s.log("error", format!("Crawl error: {:#}", e)).await;
            }
            s.0.runtime.running.store(false, Ordering::SeqCst);
            s.0.runtime.in_flight.store(0, Ordering::SeqCst);
            s.0.runtime.notify.notify_waiters();
            crate::cluster::notify_workers_stopped(s.clone());
        });
        Ok(if resume { "Crawl resumed".into() } else { "Crawl started".into() })
    }

    pub async fn stop_crawl(&self) -> Result<String> {
        if self.0.runtime.backfilling.load(Ordering::Relaxed) {
            self.0.runtime.stop_requested.store(true, Ordering::SeqCst);
            self.0.runtime.notify.notify_waiters();
            return Ok("Stopping streak backfill".into());
        }
        if !self.0.runtime.running.load(Ordering::Relaxed) {
            return Err(anyhow!("No crawl is running"));
        }
        self.0.runtime.stop_requested.store(true, Ordering::SeqCst);
        self.0.runtime.notify.notify_waiters();
        crate::cluster::notify_workers_stopped(self.clone());
        Ok("Stop requested".into())
    }

    /// Start background streak/profile backfill for frontier users missing full
    /// profile details. Does not mark them as crawled, so a later crawl can
    /// still expand them.
    pub async fn start_backfill(&self) -> Result<String> {
        if self.0.runtime.running.load(Ordering::SeqCst) || self.0.runtime.backfilling.load(Ordering::SeqCst) {
            return Err(anyhow!("Please stop the active crawl before running streak backfill."));
        }
        // The scan touches ~1M rows; keep it off the async runtime threads.
        let db = self.0.db.clone();
        let users = tokio::task::spawn_blocking(move || db.get_uninspected_users())
            .await
            .map_err(|e| anyhow!("Backfill scan task error: {}", e))??;
        if users.is_empty() {
            return Err(anyhow!("Every user in the database already has full profile & streak data!"));
        }
        let total = users.len();
        self.0.runtime.backfilling.store(true, Ordering::SeqCst);
        self.0.runtime.stop_requested.store(false, Ordering::SeqCst);
        self.0.runtime.crawled_this_run.store(0, Ordering::SeqCst);
        self.0.runtime.in_flight.store(0, Ordering::SeqCst);
        *self.0.runtime.started_at.write().await = Some(chrono::Utc::now().to_rfc3339());
        let s = self.clone();
        tokio::spawn(async move {
            if let Err(e) = crate::crawl::run_backfill(s.clone(), users).await {
                s.log("error", format!("Backfill error: {:#}", e)).await;
            }
            s.0.runtime.backfilling.store(false, Ordering::SeqCst);
            s.0.runtime.stop_requested.store(false, Ordering::SeqCst);
            s.0.runtime.in_flight.store(0, Ordering::SeqCst);
            s.0.runtime.notify.notify_waiters();
        });
        Ok(format!("Backfilling streaks for {} outer-edge users in the background...", total))
    }

    pub async fn wake_worker(&self) {
        self.0.worker_manually_paused.store(false, Ordering::SeqCst);
        self.0.runtime.paused.store(false, Ordering::SeqCst);
        self.0.runtime.stop_requested.store(false, Ordering::SeqCst);
        self.0.runtime.notify.notify_waiters();
        self.start_worker().await;
    }

    pub async fn sleep_worker(&self) -> bool {
        let mode = self.0.config.read().await.settings.cluster_mode.clone();
        if mode != "worker" {
            return false;
        }
        self.0.worker_manually_paused.store(false, Ordering::SeqCst);
        self.0.runtime.paused.store(true, Ordering::SeqCst);
        self.0.runtime.stop_requested.store(true, Ordering::SeqCst);
        self.0.runtime.notify.notify_waiters();
        true
    }

    pub async fn start_worker(&self) {
        if self.0.worker_running.swap(true, Ordering::SeqCst) {
            return;
        }
        let s = self.clone();
        tokio::spawn(async move {
            crate::cluster::run_worker_loop(s.clone()).await;
            s.0.worker_running.store(false, Ordering::SeqCst);
        });
    }

    pub async fn shutdown(&self) {
        self.0.runtime.stop_requested.store(true, Ordering::SeqCst);
        self.0.runtime.notify.notify_waiters();
        // Give the crawl task a short window to drain in-flight work and save
        // its checkpoint before the process exits.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(6);
        while self.0.runtime.running.load(Ordering::Relaxed)
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_buffer_sequences_and_clear() {
        let mut b = LogBuffer::new(2);
        let l1 = b.push("info", "one");
        let l2 = b.push("warn", "two");
        let l3 = b.push("error", "three");
        assert_eq!((l1.seq, l2.seq, l3.seq), (1, 2, 3));
        assert_eq!(b.latest_seq(), 3);
        let all = b.since(0);
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].msg, "two");
        assert_eq!(b.since(2).len(), 1);
        b.clear();
        assert!(b.since(0).is_empty());
        assert_eq!(b.latest_seq(), 3);
    }

    #[test]
    fn plugin_status_metadata_matches_settings() {
        let mut s = Settings::default();
        s.plugin_gephi = false;
        let v = plugins_status_json(&s);
        let arr = v.as_array().unwrap();
        assert_eq!(arr.len(), 5);
        let gephi = arr.iter().find(|p| p["id"] == "gephi").unwrap();
        assert_eq!(gephi["enabled"], false);
        assert!(gephi["env_var"].as_str().unwrap().contains("GEPHI"));
    }
}
