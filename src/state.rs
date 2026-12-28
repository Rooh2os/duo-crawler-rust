use anyhow::{anyhow, Result};
use parking_lot::Mutex as PMutex;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{Notify, RwLock};

use crate::config::{Config, Settings};
use crate::db::Db;
use crate::duolingo::DuolingoClient;
use crate::model::{CheckpointInfo, CrawlStatus, LogLine, WorkerStatus};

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
}

pub struct Runtime {
    pub running: AtomicBool,
    pub stop_requested: AtomicBool,
    pub paused: AtomicBool,
    pub crawled_this_run: AtomicU64,
    pub current_depth: AtomicU64,
    pub in_flight: AtomicU64,
    pub last_user: RwLock<String>,
    pub started_at: RwLock<Option<String>>,
    pub notify: Notify,
}

impl Default for Runtime {
    fn default() -> Self {
        Self {
            running: AtomicBool::new(false),
            stop_requested: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            crawled_this_run: AtomicU64::new(0),
            current_depth: AtomicU64::new(0),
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
}

impl AppState {
    pub async fn new(config: Config) -> Result<Self> {
        let db_path = config.db_path();
        let db = Arc::new(Db::open(&db_path)?);
        // A malformed stored token should not prevent the server from starting;
        // fall back to an unauthenticated client and let the user fix it in the UI.
        let http = DuolingoClient::new(&config.settings.jwt_token).unwrap_or_else(|e| {
            tracing::warn!("Invalid stored JWT token ({}); starting without auth", e);
            DuolingoClient::new("").expect("empty client")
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
        Ok(new_settings)
    }

    pub async fn status(&self) -> Result<CrawlStatus> {
        let cfg = self.0.config.read().await;
        let stats = self.0.db.stats().unwrap_or_default();
        let checkpoint = self.0.db.get_checkpoint().unwrap_or(CheckpointInfo {
            exists: false, start_username: String::new(), visited_count: 0, queue_count: 0, updated_at: None
        });
        let queue_size = checkpoint.queue_count; // approximation when not running; runtime overrides
        let workers = self.workers_snapshot();
        Ok(CrawlStatus {
            running: self.0.runtime.running.load(Ordering::Relaxed),
            paused: self.0.runtime.paused.load(Ordering::Relaxed),
            mode: cfg.settings.cluster_mode.clone(),
            crawled_this_run: self.0.runtime.crawled_this_run.load(Ordering::Relaxed),
            current_depth: self.0.runtime.current_depth.load(Ordering::Relaxed) as u32,
            queue_size,
            queue_depth_size: 0,
            in_flight: self.0.runtime.in_flight.load(Ordering::Relaxed) as usize,
            last_user: self.0.runtime.last_user.read().await.clone(),
            started_at: self.0.runtime.started_at.read().await.clone(),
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
        *self.0.runtime.started_at.write().await = Some(chrono::Utc::now().to_rfc3339());
        let s = self.clone();
        tokio::spawn(async move {
            let res = crate::crawl::run_crawl(s.clone(), resume).await;
            if let Err(e) = res {
                s.log("error", format!("Crawl error: {:#}", e)).await;
            }
            s.0.runtime.running.store(false, Ordering::SeqCst);
            s.0.runtime.in_flight.store(0, Ordering::SeqCst);
            s.0.runtime.notify.notify_waiters();
        });
        Ok(if resume { "Crawl resumed".into() } else { "Crawl started".into() })
    }

    pub async fn stop_crawl(&self) -> Result<String> {
        if !self.0.runtime.running.load(Ordering::Relaxed) {
            return Err(anyhow!("No crawl is running"));
        }
        self.0.runtime.stop_requested.store(true, Ordering::SeqCst);
        self.0.runtime.notify.notify_waiters();
        Ok("Stop requested".into())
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
