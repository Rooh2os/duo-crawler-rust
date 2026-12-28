use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub schema_version: u32,
    // core
    pub start_username: String,
    pub crawl_direction: String,   // both | followers | following
    pub crawl_order: String,       // bfs | dfs | fifo | random
    pub max_depth: Option<u32>,
    pub max_profiles: Option<u64>,
    pub infinite: bool,
    pub skip_scanned: bool,
    pub workers: usize,
    pub request_delay_ms: u64,
    pub use_simulation: bool,
    pub jwt_token: String,
    pub db_filename: String,

    // plugins/features
    pub plugin_gephi: bool,
    pub plugin_discord: bool,
    pub plugin_exports: bool,
    pub plugin_cluster: bool,
    pub plugin_viewer: bool,

    // gephi
    pub gephi_enabled: bool,
    pub gephi_host: String,
    pub gephi_port: u16,
    pub gephi_workspace: String,

    // discord
    pub discord_webhook_url: String,
    pub discord_enabled: bool,
    pub discord_periodic_enabled: bool,
    pub discord_periodic_secs: u64,
    pub discord_periodic_profiles: u64,
    pub discord_bot_token: String,
    pub discord_channel_id: String,
    pub discord_commands_enabled: bool,
    pub discord_command_prefix: String,
    pub discord_log_level: String,

    // cluster
    pub cluster_mode: String, // primary | worker
    pub cluster_primary_url: String,
    pub cluster_node_name: String,
    pub cluster_secret: String,
    pub cluster_batch_size: usize,
    pub cluster_lease_ttl_secs: u64,
}

impl Default for Settings {
    fn default() -> Self {
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "node".to_string());
        Self {
            schema_version: 1,
            start_username: "DuoOwl".into(),
            crawl_direction: "both".into(),
            crawl_order: "bfs".into(),
            max_depth: Some(2),
            max_profiles: Some(200),
            infinite: false,
            skip_scanned: true,
            workers: 16,
            request_delay_ms: 50,
            use_simulation: false,
            jwt_token: String::new(),
            db_filename: "duolingo_network.db".into(),
            plugin_gephi: true,
            plugin_discord: true,
            plugin_exports: true,
            plugin_cluster: true,
            plugin_viewer: true,
            gephi_enabled: false,
            gephi_host: "127.0.0.1".into(),
            gephi_port: 8080,
            gephi_workspace: "workspace1".into(),
            discord_webhook_url: String::new(),
            discord_enabled: false,
            discord_periodic_enabled: true,
            discord_periodic_secs: 120,
            discord_periodic_profiles: 50,
            discord_bot_token: String::new(),
            discord_channel_id: String::new(),
            discord_commands_enabled: false,
            discord_command_prefix: "/duo".into(),
            discord_log_level: "milestones".into(),
            cluster_mode: "primary".into(),
            cluster_primary_url: "http://127.0.0.1:8000".into(),
            cluster_node_name: hostname,
            cluster_secret: String::new(),
            cluster_batch_size: 32,
            cluster_lease_ttl_secs: 90,
        }
    }
}

impl Settings {
    pub fn sanitize(&mut self) {
        if !["both", "followers", "following"].contains(&self.crawl_direction.as_str()) {
            self.crawl_direction = "both".into();
        }
        if !["bfs", "dfs", "fifo", "random"].contains(&self.crawl_order.as_str()) {
            self.crawl_order = "bfs".into();
        }
        if !["primary", "worker"].contains(&self.cluster_mode.as_str()) {
            self.cluster_mode = "primary".into();
        }
        self.workers = self.workers.clamp(1, 128);
        self.cluster_batch_size = self.cluster_batch_size.clamp(1, 500);
        if !["off", "errors", "milestones", "normal", "verbose"].contains(&self.discord_log_level.as_str()) {
            self.discord_log_level = "milestones".into();
        }
        if self.discord_command_prefix.trim().is_empty() {
            self.discord_command_prefix = "/duo".into();
        }
        self.discord_periodic_secs = self.discord_periodic_secs.max(15);
        if self.infinite {
            self.max_depth = None;
            self.max_profiles = None;
        }
        if let Some(d) = self.max_depth {
            self.max_depth = Some(d.min(100));
        }
        if let Some(p) = self.max_profiles {
            self.max_profiles = Some(p.max(1));
        }
        if self.db_filename.trim().is_empty() {
            self.db_filename = "duolingo_network.db".into();
        }
        // prevent path traversal
        let clean = Path::new(&self.db_filename)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("duolingo_network.db")
            .to_string();
        self.db_filename = clean;
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub data_dir: String,
    pub headless: bool,
    pub settings: Settings,
    pub settings_path: PathBuf,
}

impl Config {
    pub fn load(data_dir: &str) -> Result<Self> {
        let data_path = PathBuf::from(data_dir);
        let settings_path = data_path.join("duolingo_crawler_settings.json");
        let mut settings = if settings_path.exists() {
            let text = fs::read_to_string(&settings_path)
                .with_context(|| format!("reading {}", settings_path.display()))?;
            match serde_json::from_str::<Settings>(&text) {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!("Failed to parse settings ({}), using defaults", e);
                    Settings::default()
                }
            }
        } else {
            Settings::default()
        };
        // env overrides for plugin toggles (handy in docker)
        env_bool("DUO_PLUGIN_GEPHI", &mut settings.plugin_gephi);
        env_bool("DUO_PLUGIN_DISCORD", &mut settings.plugin_discord);
        env_bool("DUO_PLUGIN_EXPORTS", &mut settings.plugin_exports);
        env_bool("DUO_PLUGIN_CLUSTER", &mut settings.plugin_cluster);
        env_bool("DUO_PLUGIN_VIEWER", &mut settings.plugin_viewer);
        env_bool("DUO_USE_SIMULATION", &mut settings.use_simulation);
        if let Ok(v) = std::env::var("DUO_JWT_TOKEN") { if !v.is_empty() { settings.jwt_token = v; } }
        settings.sanitize();

        let host = std::env::var("DUO_HOST").unwrap_or_else(|_| "0.0.0.0".into());
        let port = std::env::var("DUO_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8000);
        Ok(Self { host, port, data_dir: data_dir.to_string(), headless: false, settings, settings_path })
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        fs::create_dir_all(&self.data_dir).with_context(|| format!("creating data dir {}", self.data_dir))?;
        Ok(())
    }

    pub fn db_path(&self) -> PathBuf {
        PathBuf::from(&self.data_dir).join(&self.settings.db_filename)
    }

    pub fn save_settings(&self) -> Result<()> {
        if let Some(parent) = self.settings_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let text = serde_json::to_string_pretty(&self.settings)?;
        fs::write(&self.settings_path, text)?;
        Ok(())
    }
}

fn env_bool(name: &str, target: &mut bool) {
    if let Ok(v) = std::env::var(name) {
        let v = v.trim().to_lowercase();
        *target = !matches!(v.as_str(), "0" | "false" | "no" | "off");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_clamps_and_normalizes_settings() {
        let mut s = Settings::default();
        s.crawl_direction = "sideways".into();
        s.crawl_order = "warp".into();
        s.workers = 999;
        s.cluster_batch_size = 0;
        s.discord_log_level = "loud".into();
        s.discord_command_prefix = "   ".into();
        s.discord_periodic_secs = 1;
        s.max_depth = Some(500);
        s.max_profiles = Some(0);
        s.db_filename = "../../etc/passwd".into();
        s.infinite = true;
        s.sanitize();
        assert_eq!(s.crawl_direction, "both");
        assert_eq!(s.crawl_order, "bfs");
        assert_eq!(s.workers, 128);
        assert_eq!(s.cluster_batch_size, 1);
        assert_eq!(s.discord_log_level, "milestones");
        assert_eq!(s.discord_command_prefix, "/duo");
        assert_eq!(s.discord_periodic_secs, 15);
        assert_eq!(s.db_filename, "passwd");
        assert_eq!(s.max_depth, None);
        assert_eq!(s.max_profiles, None);
    }

    #[test]
    fn sanitize_enforces_limits_when_not_infinite() {
        let mut s = Settings::default();
        s.infinite = false;
        s.max_depth = Some(500);
        s.max_profiles = Some(0);
        s.sanitize();
        assert_eq!(s.max_depth, Some(100));
        assert_eq!(s.max_profiles, Some(1));
    }
}
