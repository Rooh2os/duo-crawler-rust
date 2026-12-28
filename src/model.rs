use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Friend {
    pub username: String,
    pub user_id: Option<String>,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub total_xp: Option<i64>,
    #[serde(default)]
    pub has_subscription: Option<bool>,
    #[serde(default)]
    pub picture: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Profile {
    pub username: String,
    pub user_id: Option<String>,
    pub display_name: Option<String>,
    pub bio: Option<String>,
    pub total_xp: i64,
    pub streak: i64,
    pub learning_language: Option<String>,
    pub has_plus: bool,
    pub picture: Option<String>,
    pub courses: Vec<Course>,
    pub raw: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Course {
    pub title: String,
    pub learning_language: String,
    pub from_language: String,
    pub xp: i64,
    #[serde(default)]
    pub crowns: i64,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub subject: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DbStats {
    pub users: u64,
    pub edges: u64,
    pub crawled: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CheckpointInfo {
    pub exists: bool,
    pub start_username: String,
    pub visited_count: usize,
    pub queue_count: usize,
    pub updated_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrawlStatus {
    pub running: bool,
    pub paused: bool,
    pub mode: String,
    pub crawled_this_run: u64,
    pub current_depth: u32,
    pub queue_size: usize,
    pub queue_depth_size: usize,
    pub in_flight: usize,
    pub last_user: String,
    pub started_at: Option<String>,
    #[serde(default)]
    pub backfilling: bool,
    pub stats: DbStats,
    pub checkpoint: CheckpointInfo,
    pub workers: Vec<WorkerStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerStatus {
    pub node_name: String,
    pub ip: String,
    #[serde(default)]
    pub port: u16,
    pub last_seen_secs: u64,
    pub crawled: u64,
    pub rate_per_min: f64,
    pub in_flight: usize,
    pub online: bool,
    #[serde(default)]
    pub started_at: Option<u64>,
    #[serde(default)]
    pub last_seen_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogLine {
    pub seq: u64,
    pub ts: String,
    pub level: String,
    pub msg: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileResponse {
    pub found: bool,
    pub profile: Option<Profile>,
    pub followers: Vec<Friend>,
    pub following: Vec<Friend>,
    pub error: Option<String>,
}
