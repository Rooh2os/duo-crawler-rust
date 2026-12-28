use anyhow::{anyhow, Result};
use futures::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use std::sync::atomic::Ordering;

use crate::config::Settings;
use crate::state::AppState;

pub const LOG_LEVELS: &[(&str, &str)] = &[
    ("off", "Off (No automatic logs sent to Discord)"),
    ("errors", "Errors & Warnings Only"),
    ("milestones", "Milestones & Periodic Updates"),
    ("normal", "Normal (Crawled profiles + milestones)"),
    ("verbose", "Verbose (Every log event)"),
];

fn http_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?)
}

pub fn is_configured(settings: &Settings) -> bool {
    if !settings.plugin_discord {
        return false;
    }
    !settings.discord_webhook_url.trim().is_empty()
        || (!settings.discord_bot_token.trim().is_empty() && !settings.discord_channel_id.trim().is_empty())
}

pub fn auto_enabled(settings: &Settings) -> bool {
    settings.plugin_discord
        && settings.discord_enabled
        && settings.discord_log_level != "off"
        && is_configured(settings)
}

fn classify_discord_log(level: &str, msg: &str) -> &'static str {
    let trimmed = msg.trim();
    if trimmed.starts_with("Discord") || trimmed.contains("Discord progress") || trimmed.starts_with("[Discord") {
        return "ignore";
    }
    let lower = trimmed.to_lowercase();
    if level == "debug" {
        return "verbose";
    }
    if level == "error" || level == "warn"
        || lower.contains("error") || lower.contains("failed") || lower.contains("warning")
        || lower.contains("issue") || lower.contains("not found") || lower.contains("rate limit")
    {
        return "errors";
    }
    if lower.starts_with("starting crawl") || lower.starts_with("resuming crawl")
        || lower.contains("crawl complete") || lower.contains("crawl paused")
        || lower.contains("crawl stopped") || lower.contains("backfill")
        || lower.contains("gephi") || lower.contains("cluster")
        || lower.starts_with("crawled @") && false
    {
        return "milestones";
    }
    "normal"
}

pub fn should_forward_log(settings: &Settings, level: &str, msg: &str) -> bool {
    if !auto_enabled(settings) {
        return false;
    }
    let cat = classify_discord_log(level, msg);
    if cat == "ignore" {
        return false;
    }
    match settings.discord_log_level.as_str() {
        "off" => false,
        "errors" => cat == "errors",
        "milestones" => matches!(cat, "errors" | "milestones"),
        "normal" => matches!(cat, "errors" | "milestones" | "normal"),
        "verbose" => true,
        _ => false,
    }
}

/// Send a crawler log line as a Discord rich embed, respecting the configured
/// verbosity and universal webhook/bot delivery.
pub async fn forward_log(state: &AppState, level: &str, msg: &str) {
    let settings = state.settings().await;
    if !settings.plugin_discord || !settings.discord_enabled || !is_configured(&settings) {
        return;
    }
    let cat = classify_discord_log(level, msg);
    if cat == "ignore" {
        return;
    }
    let allowed = match settings.discord_log_level.as_str() {
        "off" => false,
        "errors" => cat == "errors",
        "milestones" => matches!(cat, "errors" | "milestones"),
        "normal" => matches!(cat, "errors" | "milestones" | "normal"),
        "verbose" => true,
        _ => false,
    };
    if !allowed {
        return;
    }
    let (title, color) = match cat {
        "errors" => ("⚠️ Crawler Warning / Error", 0xFF4B4B),
        "milestones" => ("📌 Crawler Milestone", 0x58CC02),
        "verbose" => ("🔍 Crawler Detail", 0x64748B),
        _ => ("🦉 Crawler Activity", 0x1CB0F6),
    };
    let text: String = msg.chars().take(3800).collect();
    let (_ok, _msg) = send_embed(&settings, title, &text, color, vec![]).await;
}

/// Universal dispatcher: posts a payload to the configured webhook and/or bot
/// channel. If both are configured, both receive the message.
pub async fn post_payload(settings: &Settings, payload: &Value) -> (bool, String) {
    let webhook_url = settings.discord_webhook_url.trim();
    let bot_token = settings.discord_bot_token.trim();
    let channel_id = settings.discord_channel_id.trim();
    let has_webhook = !webhook_url.is_empty() && settings.discord_enabled;
    let has_bot = !bot_token.is_empty() && !channel_id.is_empty();

    if !has_webhook && !has_bot {
        return (false, "Neither a Discord Webhook URL nor Bot Token + Channel ID is configured.".into());
    }

    let client = match http_client() {
        Ok(c) => c,
        Err(e) => return (false, e.to_string()),
    };
    let mut ok_targets = Vec::new();
    let mut errors = Vec::new();

    if has_webhook {
        let mut success = false;
        for attempt in 0..2 {
            match client.post(webhook_url).json(payload).send().await {
                Ok(r) if r.status().is_success() => { success = true; break; }
                Ok(r) if r.status() == reqwest::StatusCode::TOO_MANY_REQUESTS && attempt == 0 => {
                    tokio::time::sleep(Duration::from_millis(900)).await;
                }
                Ok(r) => {
                    let st = r.status();
                    let body = r.text().await.unwrap_or_default();
                    errors.push(format!("Webhook HTTP {}: {}", st, body.chars().take(140).collect::<String>()));
                    break;
                }
                Err(e) => { errors.push(format!("Webhook error: {}", e)); break; }
            }
        }
        if success { ok_targets.push("Discord Webhook"); }
    }

    if has_bot {
        let url = format!("https://discord.com/api/v10/channels/{}/messages", channel_id);
        let bot_payload = json!({
            "content": payload.get("content").cloned().unwrap_or(Value::Null),
            "embeds": payload.get("embeds").cloned().unwrap_or(Value::Null),
        });
        let mut bot_payload = bot_payload;
        if let Some(obj) = bot_payload.as_object_mut() {
            obj.retain(|_, v| !v.is_null());
        }
        let mut success = false;
        for attempt in 0..2 {
            match client
                .post(&url)
                .header("Authorization", format!("Bot {}", bot_token))
                .json(&bot_payload)
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => { success = true; break; }
                Ok(r) if r.status() == reqwest::StatusCode::TOO_MANY_REQUESTS && attempt == 0 => {
                    tokio::time::sleep(Duration::from_millis(900)).await;
                }
                Ok(r) => {
                    let st = r.status();
                    let body = r.text().await.unwrap_or_default();
                    errors.push(format!("Bot API HTTP {}: {}", st, body.chars().take(140).collect::<String>()));
                    break;
                }
                Err(e) => { errors.push(format!("Bot API error: {}", e)); break; }
            }
        }
        if success { ok_targets.push("Discord Bot Channel"); }
    }

    if !ok_targets.is_empty() {
        let mut msg = format!("Sent via {}.", ok_targets.join(" & "));
        if !errors.is_empty() { msg.push_str(&format!(" (Warning: {})", errors.join("; "))); }
        (true, msg)
    } else if !errors.is_empty() {
        (false, errors.join(" | "))
    } else {
        (true, "Delivered via Discord Interaction.".into())
    }
}

fn build_embed(title: &str, description: &str, color: u64, fields: Vec<Value>) -> Value {
    let mut embed = json!({
        "title": title,
        "description": description,
        "color": color,
        "timestamp": chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    });
    if !fields.is_empty() {
        embed["fields"] = Value::Array(fields);
    }
    embed
}

pub async fn send_embed(
    settings: &Settings,
    title: &str,
    description: &str,
    color: u64,
    fields: Vec<Value>,
) -> (bool, String) {
    let embed = build_embed(title, description, color, fields);
    post_payload(settings, &json!({"username": "Duo Crawler (Rust)", "embeds": [embed]})).await
}

pub fn progress_bar(current: u64, maximum: Option<u64>) -> String {
    let Some(max) = maximum else { return "♾️ Infinite Crawl".into(); };
    if max == 0 { return "♾️ Infinite Crawl".into(); }
    let ratio = (current as f64 / max as f64).clamp(0.0, 1.0);
    let width = 10usize;
    let filled = (ratio * width as f64).round() as usize;
    let bar = format!("{}{}", "🟩".repeat(filled), "⬜".repeat(width - filled));
    format!("{} **{}%** (`{}/{}`)", bar, (ratio * 100.0).round() as u64, current, max)
}

fn field(name: &str, value: impl Into<String>, inline: bool) -> Value {
    json!({"name": name, "value": value.into(), "inline": inline})
}

async fn status_fields(state: &AppState) -> Vec<Value> {
    let settings = state.settings().await;
    let status = state.status().await.ok();
    let (running, paused, crawled, depth, queue_depth, queue_size, last_user, stats, checkpoint, workers, elapsed) = match status {
        Some(s) => {
            let elapsed = s.started_at.as_deref()
                .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
                .map(|t| (chrono::Utc::now() - t.with_timezone(&chrono::Utc)).num_seconds().max(1) as u64)
                .unwrap_or(1);
            (s.running, s.paused, s.crawled_this_run, s.current_depth, s.queue_depth_size, s.queue_size, s.last_user, s.stats, s.checkpoint, s.workers, elapsed)
        }
        None => (false, false, 0, 0, 0, 0, String::new(), Default::default(), Default::default(), Vec::new(), 1),
    };
    let state_badge = if running && !paused { "🟢 **CRAWLING ACTIVE**" } else if paused { "⏸ **PAUSED**" } else { "⚪ **IDLE / PAUSED**" };
    let rate = (crawled as f64 / elapsed as f64) * 60.0;
    let progress = if let Some(max) = settings.max_profiles {
        progress_bar(crawled, Some(max))
    } else {
        format!("**{}** new profiles crawled *(No profile limit)*", crawled)
    };
    let ckpt = if checkpoint.exists {
        format!("Yes (`{}` done, `{}` queued)", checkpoint.visited_count, checkpoint.queue_count)
    } else { "None".into() };
    let periodic = if settings.discord_periodic_enabled {
        format!("`ON` (Every `{}s` / `{}` profiles)", settings.discord_periodic_secs, settings.discord_periodic_profiles)
    } else { "`OFF`".into() };
    let stop_rule = format!(
        "Depth: {} • Profiles: {}",
        settings.max_depth.map(|d| d.to_string()).unwrap_or_else(|| "∞".into()),
        settings.max_profiles.map(|p| p.to_string()).unwrap_or_else(|| "∞".into()),
    );
    let mut fields = vec![
        field("State", state_badge, true),
        field("Start Target", format!("`{}`", settings.start_username), true),
        field("Crawled (Run)", format!("**{}**", crawled), true),
        field("Current Depth", format!("**{}**", depth), true),
        field("Depth {} Queue".replace("{}", &depth.to_string()).as_str(), format!("**{}** left", queue_depth), true),
        field("Total Queue Size", format!("**{}**", queue_size), true),
        field("⚡ Total Crawl Speed", format!("`{:.1} profiles/min` `{}s`", rate, elapsed), true),
        field("Stop Rule", stop_rule, true),
        field("Run Progress", progress, false),
        field("Saved Checkpoint", ckpt, false),
        field("🗄️ Total DB Network", format!("**{}** Users • **{}** Follow Arrows", stats.users, stats.edges), false),
        field("Latest Profile", format!("`@{}`", if last_user.is_empty() { settings.start_username.clone() } else { last_user }), true),
        field("🔊 Discord Feed", format!("Level: `{}` • Periodic: {}", settings.discord_log_level.to_uppercase(), periodic), false),
    ];
    if !workers.is_empty() {
        let lines: Vec<String> = workers.iter().map(|w| format!(
            "• **{}** (`{}`) — {} crawled, {} in flight, {:.1}/min{}",
            w.node_name, if w.ip.is_empty() { "?" } else { &w.ip }, w.crawled, w.in_flight, w.rate_per_min,
            if w.online { "" } else { " (offline)" }
        )).collect();
        fields.push(field("🌐 Cluster Server Speeds (Profiles/Min)", lines.join("\n"), false));
    }
    fields
}

pub async fn send_progress(state: &AppState, trigger: &str) -> bool {
    let settings = state.settings().await;
    if !auto_enabled(&settings) {
        return false;
    }
    let fields = status_fields(state).await;
    let (ok, msg) = send_embed(
        &settings,
        "⏱️ Periodic Crawl Progress Update",
        &format!("Active crawl started from **@{}** • Trigger: `{}`", settings.start_username, trigger),
        0x1CB0F6,
        fields,
    ).await;
    if !ok {
        state.log("warn", format!("Discord progress failed: {}", msg)).await;
    }
    ok
}

pub async fn send_test(state: &AppState) -> (bool, String) {
    let settings = state.settings().await;
    let stats = state.0.db.stats().unwrap_or_default();
    let mut targets = Vec::new();
    if !settings.discord_webhook_url.trim().is_empty() { targets.push("Webhook"); }
    if !settings.discord_bot_token.trim().is_empty() && !settings.discord_channel_id.trim().is_empty() { targets.push("Bot Channel"); }
    let periodic = if settings.discord_periodic_enabled {
        format!("Every `{}s` / `{}` profiles", settings.discord_periodic_secs, settings.discord_periodic_profiles)
    } else { "`Disabled`".into() };
    let fields = vec![
        field("📡 Active Targets", format!("`{}`", if targets.is_empty() { "None".into() } else { targets.join(" + ") }), true),
        field("🔊 Log Verbosity", format!("`{}`", settings.discord_log_level.to_uppercase()), true),
        field("⏱️ Periodic Updates", periodic, true),
        field("🤖 Slash Commands", format!("`{}` (`{} help`)", if settings.discord_commands_enabled { "ENABLED" } else { "DISABLED" }, settings.discord_command_prefix), true),
        field("🗄️ Database Network", format!("**{}** Users • **{}** Follow Arrows", stats.users, stats.edges), false),
    ];
    send_embed(
        &settings,
        "🦉 Duo Crawler (Rust) — Discord Connected!",
        "Your crawler is linked to Discord with Universal Rich Embed Delivery.\nAll updates post automatically to your configured Webhook and/or Bot Channel.",
        0x58CC02,
        fields,
    ).await
}

pub async fn send_status(state: &AppState) -> (bool, String) {
    let settings = state.settings().await;
    let fields = status_fields(state).await;
    send_embed(&settings, "📊 Duo Crawler Live Status", "", 0x58CC02, fields).await
}

pub fn slash_command_definitions() -> Value {
    json!([
        {
            "name": "duo", "description": "Control and monitor the Duo Crawler",
            "options": [
                {"type": 1, "name": "status", "description": "View live crawler telemetry & DB totals"},
                {"type": 1, "name": "help", "description": "List all available slash commands"},
                {"type": 1, "name": "start", "description": "Start a new crawl", "options": [
                    {"type": 3, "name": "username", "description": "Optional starting Duolingo username", "required": false}
                ]},
                {"type": 1, "name": "resume", "description": "Resume saved crawl from SQLite checkpoint"},
                {"type": 1, "name": "stop", "description": "Pause/stop crawl and save checkpoint"},
                {"type": 1, "name": "depth", "description": "Set max depth (number or 'off')", "options": [
                    {"type": 3, "name": "value", "description": "Max depth or off", "required": true}
                ]},
                {"type": 1, "name": "profiles", "description": "Set max profiles (number or 'off')", "options": [
                    {"type": 3, "name": "value", "description": "Max profiles or off", "required": true}
                ]},
                {"type": 1, "name": "threads", "description": "Set parallel worker count (1-128)", "options": [
                    {"type": 4, "name": "count", "description": "Workers between 1 and 128", "required": true}
                ]},
                {"type": 1, "name": "infinite", "description": "Toggle infinite crawl", "options": [
                    {"type": 3, "name": "state", "description": "on/off", "required": true}
                ]},
                {"type": 1, "name": "skip", "description": "Toggle skipping already scanned accounts", "options": [
                    {"type": 3, "name": "state", "description": "on/off", "required": true}
                ]},
                {"type": 1, "name": "mode", "description": "Set crawl direction (both|followers|following)", "options": [
                    {"type": 3, "name": "direction", "description": "Crawl direction", "required": true}
                ]},
                {"type": 1, "name": "order", "description": "Set queue traversal order", "options": [
                    {"type": 3, "name": "mode", "description": "bfs|dfs|fifo|random", "required": true}
                ]},
                {"type": 1, "name": "periodic", "description": "Configure periodic progress updates", "options": [
                    {"type": 3, "name": "interval", "description": "'on', 'off', or seconds", "required": true},
                    {"type": 4, "name": "profiles", "description": "Optional profile step trigger", "required": false}
                ]},
                {"type": 1, "name": "loglevel", "description": "Change Discord log verbosity", "options": [
                    {"type": 3, "name": "level", "description": "off|errors|milestones|normal|verbose", "required": true}
                ]},
                {"type": 1, "name": "user", "description": "Look up a Duolingo user profile", "options": [
                    {"type": 3, "name": "username", "description": "Duolingo username", "required": true}
                ]},
                {"type": 1, "name": "gephi", "description": "Push full SQLite snapshot to Gephi"},
                {"type": 1, "name": "backfill", "description": "Backfill missing profiles/streaks for frontier users"}
            ]
        },
        {"name": "status", "description": "View live crawler telemetry, cluster speeds & database totals"},
        {"name": "start", "description": "Start a new Duolingo network crawl", "options": [
            {"type": 3, "name": "username", "description": "Optional starting username", "required": false}
        ]},
        {"name": "resume", "description": "Resume saved Duolingo crawl from SQLite checkpoint"},
        {"name": "stop", "description": "Pause/stop active Duolingo crawl and save checkpoint"},
        {"name": "user", "description": "Inspect a Duolingo user profile", "options": [
            {"type": 3, "name": "username", "description": "Duolingo username", "required": true}
        ]},
        {"name": "depth", "description": "Set max depth limit", "options": [
            {"type": 3, "name": "value", "description": "Max depth or off", "required": true}
        ]},
        {"name": "threads", "description": "Set number of parallel workers", "options": [
            {"type": 4, "name": "count", "description": "Workers between 1 and 128", "required": true}
        ]}
    ])
}

pub async fn register_slash_commands(settings: &Settings) -> (bool, String) {
    let token = settings.discord_bot_token.trim();
    if token.is_empty() {
        return (false, "Please enter a Discord Bot Token first.".into());
    }
    let client = match http_client() { Ok(c) => c, Err(e) => return (false, e.to_string()) };
    let app_resp = match client.get("https://discord.com/api/v10/oauth2/applications/@me")
        .header("Authorization", format!("Bot {}", token))
        .send().await
    {
        Ok(r) if r.status().is_success() => r,
        Ok(r) => return (false, format!("Could not resolve Discord Application ID (HTTP {})", r.status())),
        Err(e) => return (false, format!("Discord request failed: {}", e)),
    };
    let app_id = app_resp.json::<Value>().await.ok()
        .and_then(|v| v.get("id").and_then(|x| x.as_str()).map(|s| s.to_string()));
    let Some(app_id) = app_id else { return (false, "Could not resolve Discord Application ID.".into()); };

    let mut guild_id: Option<String> = None;
    let channel_id = settings.discord_channel_id.trim();
    if !channel_id.is_empty() {
        if let Ok(r) = client.get(format!("https://discord.com/api/v10/channels/{}", channel_id))
            .header("Authorization", format!("Bot {}", token))
            .send().await
        {
            if r.status().is_success() {
                if let Ok(v) = r.json::<Value>().await {
                    guild_id = v.get("guild_id").and_then(|x| x.as_str()).map(|s| s.to_string());
                }
            }
        }
    }
    let url = if let Some(gid) = &guild_id {
        format!("https://discord.com/api/v10/applications/{}/guilds/{}/commands", app_id, gid)
    } else {
        format!("https://discord.com/api/v10/applications/{}/commands", app_id)
    };
    match client.put(&url)
        .header("Authorization", format!("Bot {}", token))
        .json(&slash_command_definitions())
        .send().await
    {
        Ok(r) if r.status().is_success() => {
            let where_ = if guild_id.is_some() { "in your guild" } else { "globally" };
            (true, format!("Registered Discord slash commands (/duo, /status, /start, /stop, /resume, /user, ...) {}.", where_))
        }
        Ok(r) => {
            let st = r.status();
            let t = r.text().await.unwrap_or_default();
            (false, format!("Discord slash command registration returned HTTP {}: {}", st, t.chars().take(160).collect::<String>()))
        }
        Err(e) => (false, format!("Error registering slash commands: {}", e)),
    }
}

async fn reply_embed(
    state: &AppState,
    title: &str,
    description: &str,
    color: u64,
    fields: Vec<Value>,
    post_to_channel: bool,
) -> Value {
    let mut sent = true;
    let mut sent_msg = "Handled via Slash Interaction".to_string();
    if post_to_channel {
        let settings = state.settings().await;
        let (ok, msg) = send_embed(&settings, title, description, color, fields.clone()).await;
        sent = ok;
        sent_msg = msg;
    }
    json!({
        "ok": true,
        "discord_sent": sent,
        "discord_msg": sent_msg,
        "title": title,
        "description": description,
        "color": color,
        "fields": fields,
    })
}

async fn patch_settings<F: FnOnce(&mut Settings)>(state: &AppState, f: F) {
    let mut s = state.settings().await;
    f(&mut s);
    s.sanitize();
    let _ = state.update_settings(s).await;
}

pub async fn handle_command(state: &AppState, raw: &str, author: &str, post_to_channel: bool) -> Value {
    let settings = state.settings().await;
    let prefix = settings.discord_command_prefix.trim();
    let prefix = if prefix.is_empty() { "/duo" } else { prefix };
    let mut cmdline = raw.trim().to_string();
    let pl = prefix.to_lowercase();
    if cmdline.to_lowercase().starts_with(&pl) {
        cmdline = cmdline[prefix.len()..].trim().to_string();
    } else if cmdline.to_lowercase().starts_with("/duo") {
        cmdline = cmdline[4..].trim().to_string();
    } else if cmdline.to_lowercase().starts_with("!duo") {
        cmdline = cmdline[4..].trim().to_string();
    } else if cmdline.starts_with('/') {
        cmdline = cmdline[1..].trim().to_string();
    }
    let parts: Vec<&str> = cmdline.split_whitespace().collect();
    let sub = parts.first().map(|s| s.to_lowercase()).unwrap_or_else(|| "help".into());
    let args: Vec<&str> = parts.iter().skip(1).map(|s| *s).collect();
    state.log("info", format!("[Discord command @{}] {} {}", author, prefix, cmdline)).await;

    match sub.as_str() {
        "help" | "?" => {
            let desc = "**Native Discord `/` Slash Commands:**\n\
`/duo status` — Live telemetry, cluster speeds & DB totals\n\
`/duo start [username]` — Start a new crawl\n\
`/duo resume` — Resume saved crawl checkpoint\n\
`/duo stop` — Pause/stop crawl and save checkpoint\n\
`/duo depth <N|off>` — Set max depth\n\
`/duo profiles <N|off>` — Set max profiles\n\
`/duo threads <1-128>` — Set parallel workers\n\
`/duo infinite <on|off>` — Toggle infinite crawl\n\
`/duo skip <on|off>` — Toggle skipping scanned accounts\n\
`/duo mode <both|followers|following>` — Set crawl direction\n\
`/duo order <bfs|dfs|fifo|random>` — Set traversal order\n\
`/duo periodic <on|off|seconds> [profiles]` — Periodic progress embeds\n\
`/duo loglevel <off|errors|milestones|normal|verbose>`\n\
`/duo user <username>` — Inspect a profile & courses\n\
`/duo gephi` — Push full SQLite snapshot to Gephi\n\
`/duo backfill` — Backfill frontier profiles/streaks";
            reply_embed(state, "🦉 Duo Crawler — Discord Slash Commands", desc, 0x1CB0F6, vec![], post_to_channel).await
        }
        "status" => {
            let fields = status_fields(state).await;
            let (ok, msg) = if post_to_channel {
                let (o, m) = send_status(state).await;
                (o, m)
            } else { (true, "Handled via Slash Interaction".into()) };
            json!({
                "ok": true, "discord_sent": ok, "discord_msg": msg,
                "title": "📊 Duo Crawler Live Status", "description": "", "color": 0x58CC02, "fields": fields
            })
        }
        "start" => {
            if let Some(u) = args.first() {
                let target = u.trim().trim_start_matches('@').to_string();
                if !target.is_empty() {
                    patch_settings(state, |s| s.start_username = target).await;
                }
            }
            let s2 = state.settings().await;
            let res = state.start_crawl(false).await;
            let (ok, msg) = match res { Ok(m) => (true, m), Err(e) => (false, e.to_string()) };
            reply_embed(state,
                if ok { "▶️ Crawl Start Requested" } else { "⚠️ Cannot Start Crawl" },
                &format!("{}\nTarget: **`{}`**", msg, s2.start_username),
                if ok { 0x58CC02 } else { 0xFF4B4B }, vec![], post_to_channel).await
        }
        "resume" => {
            let res = state.start_crawl(true).await;
            let (ok, msg) = match res { Ok(m) => (true, m), Err(e) => (false, e.to_string()) };
            reply_embed(state, if ok { "⏯️ Crawl Resume Requested" } else { "⚠️ Cannot Resume Crawl" }, &msg, if ok { 0x1CB0F6 } else { 0xFF4B4B }, vec![], post_to_channel).await
        }
        "stop" | "pause" => {
            let res = state.stop_crawl().await;
            let (ok, msg) = match res { Ok(m) => (true, m), Err(e) => (false, e.to_string()) };
            reply_embed(state, if ok { "⏹️ Stopping Crawl & Saving Checkpoint" } else { "ℹ️ Crawler Not Running" }, &msg, if ok { 0xF59E0B } else { 0x64748B }, vec![], post_to_channel).await
        }
        "depth" => {
            if args.is_empty() {
                let (max, infinite) = (settings.max_depth, settings.infinite);
                reply_embed(state, "ℹ️ Current Max Depth", &format!("Max Depth: **`{}`** (infinite: `{}`)", max.map(|d| d.to_string()).unwrap_or_else(|| "none".into()), infinite), 0x1CB0F6, vec![], post_to_channel).await
            } else {
                let val = args[0].to_lowercase();
                if ["off", "none", "disable", "false"].contains(&val.as_str()) {
                    patch_settings(state, |s| { s.max_depth = None; }).await;
                    reply_embed(state, "⚙️ Depth Limit Disabled", "Max depth is now unlimited.", 0x58CC02, vec![], post_to_channel).await
                } else if let Ok(d) = val.parse::<u32>() {
                    let d = d.clamp(1, 100);
                    patch_settings(state, |s| { s.max_depth = Some(d); s.infinite = false; }).await;
                    reply_embed(state, "⚙️ Max Depth Updated", &format!("Max Depth set to **`{}`** hops.", d), 0x58CC02, vec![], post_to_channel).await
                } else {
                    reply_embed(state, "⚠️ Invalid Depth", &format!("Usage: `{} depth <number|off>`", prefix), 0xFF4B4B, vec![], post_to_channel).await
                }
            }
        }
        "profiles" => {
            if args.is_empty() {
                reply_embed(state, "ℹ️ Current Max Profiles", &format!("Max Profiles: **`{}`**", settings.max_profiles.map(|p| p.to_string()).unwrap_or_else(|| "none".into())), 0x1CB0F6, vec![], post_to_channel).await
            } else {
                let val = args[0].to_lowercase();
                if ["off", "none", "disable", "false"].contains(&val.as_str()) {
                    patch_settings(state, |s| { s.max_profiles = None; }).await;
                    reply_embed(state, "⚙️ Profile Limit Disabled", "Max profiles is now unlimited.", 0x58CC02, vec![], post_to_channel).await
                } else if let Ok(p) = val.parse::<u64>() {
                    let p = p.max(1);
                    patch_settings(state, |s| { s.max_profiles = Some(p); s.infinite = false; }).await;
                    reply_embed(state, "⚙️ Max Profiles Updated", &format!("Max Profiles set to **`{}`** new profiles.", p), 0x58CC02, vec![], post_to_channel).await
                } else {
                    reply_embed(state, "⚠️ Invalid Profile Limit", &format!("Usage: `{} profiles <number|off>`", prefix), 0xFF4B4B, vec![], post_to_channel).await
                }
            }
        }
        "threads" | "workers" => {
            if args.is_empty() {
                reply_embed(state, "⚡ Parallel Worker Count", &format!("Currently using **`{}`** workers (1–128).", settings.workers), 0x1CB0F6, vec![], post_to_channel).await
            } else if let Ok(w) = args[0].parse::<usize>() {
                let w = w.clamp(1, 128);
                patch_settings(state, |s| s.workers = w).await;
                reply_embed(state, "⚡ Parallel Workers Updated", &format!("Worker count set to **`{}`** (1–128).", w), 0x58CC02, vec![], post_to_channel).await
            } else {
                reply_embed(state, "⚠️ Invalid Worker Count", &format!("Usage: `{} threads <1-128>`", prefix), 0xFF4B4B, vec![], post_to_channel).await
            }
        }
        "infinite" => {
            let current = settings.infinite;
            let new_state = if let Some(a) = args.first() {
                ["on", "true", "1", "yes", "enable"].contains(&a.to_lowercase().as_str())
            } else { !current };
            patch_settings(state, |s| { s.infinite = new_state; if new_state { s.max_depth = None; s.max_profiles = None; } }).await;
            reply_embed(state, "♾️ Infinite Crawl Updated", &format!("Infinite Crawl is now **`{}`**.", if new_state { "ON" } else { "OFF" }), if new_state { 0xF59E0B } else { 0x58CC02 }, vec![], post_to_channel).await
        }
        "skip" => {
            let current = settings.skip_scanned;
            let new_state = if let Some(a) = args.first() {
                ["on", "true", "1", "yes", "enable"].contains(&a.to_lowercase().as_str())
            } else { !current };
            patch_settings(state, |s| s.skip_scanned = new_state).await;
            reply_embed(state, "⏭️ Skip Already-Scanned Accounts", &format!("Pass over scanned accounts is now **`{}`**.", if new_state { "ON" } else { "OFF" }), 0x58CC02, vec![], post_to_channel).await
        }
        "mode" => {
            let m = args.first().map(|s| s.to_lowercase()).unwrap_or_default();
            if !["both", "followers", "following"].contains(&m.as_str()) {
                reply_embed(state, "⚠️ Invalid Mode", &format!("Usage: `{} mode <both|followers|following>`", prefix), 0xFF4B4B, vec![], post_to_channel).await
            } else {
                patch_settings(state, |s| s.crawl_direction = m.clone()).await;
                reply_embed(state, "⚙️ Crawl Direction Updated", &format!("Connections direction set to **`{}`**.", m.to_uppercase()), 0x58CC02, vec![], post_to_channel).await
            }
        }
        "order" => {
            let map = [("bfs","bfs"),("lowest","bfs"),("lowest_depth_first","bfs"),("dfs","dfs"),("deepest","dfs"),("deepest_first","dfs"),("fifo","fifo"),("random","random")];
            let chosen = args.first().and_then(|a| map.iter().find(|(k, _)| k.eq_ignore_ascii_case(a)).map(|(_, v)| *v));
            if let Some(o) = chosen {
                patch_settings(state, |s| s.crawl_order = o.to_string()).await;
                reply_embed(state, "⚙️ Queue Traversal Order Updated", &format!("Traversal order set to **`{}`**.", o), 0x58CC02, vec![], post_to_channel).await
            } else {
                reply_embed(state, "⚠️ Invalid Order Mode", &format!("Usage: `{} order <bfs|dfs|fifo|random>`", prefix), 0xFF4B4B, vec![], post_to_channel).await
            }
        }
        "periodic" => {
            if args.is_empty() {
                let txt = format!(
                    "Periodic Updates: **`{}`**\nTime Interval: Every **`{}s`**\nProfile Step: Every **`{}`** profiles\n\nUsage: `{} periodic <on|off|seconds> [profiles]`",
                    if settings.discord_periodic_enabled { "ON" } else { "OFF" },
                    settings.discord_periodic_secs, settings.discord_periodic_profiles, prefix
                );
                reply_embed(state, "⏱️ Periodic Progress Update Settings", &txt, 0x1CB0F6, vec![], post_to_channel).await
            } else {
                let first = args[0].to_lowercase();
                if ["off", "false", "disable", "0"].contains(&first.as_str()) {
                    patch_settings(state, |s| s.discord_periodic_enabled = false).await;
                    reply_embed(state, "⏱️ Periodic Updates Disabled", "Periodic progress embeds are now **OFF**.", 0x64748B, vec![], post_to_channel).await
                } else if ["on", "true", "enable"].contains(&first.as_str()) {
                    patch_settings(state, |s| s.discord_periodic_enabled = true).await;
                    let s2 = state.settings().await;
                    reply_embed(state, "⏱️ Periodic Updates Enabled", &format!("Periodic progress embeds are now **ON** (Every `{}s` / `{}` profiles).", s2.discord_periodic_secs, s2.discord_periodic_profiles), 0x58CC02, vec![], post_to_channel).await
                } else if let Ok(sec) = first.parse::<u64>() {
                    let sec = sec.max(15);
                    let profiles = args.get(1).and_then(|a| a.parse::<u64>().ok());
                    patch_settings(state, |s| {
                        s.discord_periodic_enabled = true;
                        s.discord_periodic_secs = sec;
                        if let Some(p) = profiles { s.discord_periodic_profiles = p; }
                    }).await;
                    let s2 = state.settings().await;
                    reply_embed(state, "⏱️ Periodic Progress Interval Updated", &format!("Periodic updates enabled: Every **`{}s`** or every **`{}`** profiles.", s2.discord_periodic_secs, s2.discord_periodic_profiles), 0x58CC02, vec![], post_to_channel).await
                } else {
                    reply_embed(state, "⚠️ Invalid Periodic Arguments", &format!("Usage: `{} periodic <on|off|seconds> [profiles]`", prefix), 0xFF4B4B, vec![], post_to_channel).await
                }
            }
        }
        "loglevel" | "log" | "level" => {
            let valid = ["off", "errors", "milestones", "normal", "verbose"];
            let val = args.first().map(|a| a.to_lowercase()).unwrap_or_default();
            if !valid.contains(&val.as_str()) {
                let lines = LOG_LEVELS.iter().map(|(k, v)| format!("• **`{}`** — {}", k, v)).collect::<Vec<_>>().join("\n");
                reply_embed(state, &format!("🔊 Current Discord Log Level: `{}`", settings.discord_log_level.to_uppercase()),
                    &format!("Usage: `{} loglevel <off|errors|milestones|normal|verbose>`\n\n{}", prefix, lines),
                    0x1CB0F6, vec![], post_to_channel).await
            } else {
                patch_settings(state, |s| s.discord_log_level = val.clone()).await;
                let desc = LOG_LEVELS.iter().find(|(k, _)| *k == val).map(|(_, d)| *d).unwrap_or("");
                reply_embed(state, "🔊 Discord Log Level Updated", &format!("Log verbosity is now **`{}`**\n*{}*", val.to_uppercase(), desc), 0x58CC02, vec![], post_to_channel).await
            }
        }
        "user" | "profile" | "lookup" => {
            let Some(target) = args.first() else {
                return reply_embed(state, "⚠️ Missing Username", &format!("Usage: `{} user <duolingo_username>`", prefix), 0xFF4B4B, vec![], post_to_channel).await;
            };
            let target = target.trim().trim_start_matches('@');
            let data = crate::api::lookup_profile_value(state, target).await;
            let found = data.get("profile").and_then(|p| p.get("found")).and_then(|v| v.as_bool()).unwrap_or(false);
            if !found {
                let err = data.get("profile").and_then(|p| p.get("error")).and_then(|v| v.as_str()).unwrap_or("Unknown error");
                return reply_embed(state, "❌ Profile Lookup Failed", err, 0xFF4B4B, vec![], post_to_channel).await;
            }
            let p = &data["profile"];
            let prof = &p["profile"];
            let users = |key: &str| p.get(key).and_then(|v| v.as_array()).map(|a| a.len()).unwrap_or(0);
            let courses = prof.get("courses").and_then(|v| v.as_array()).cloned().unwrap_or_default();
            let preview = courses.iter().take(6).map(|c| format!(
                "{} ({} XP)", c.get("title").and_then(|v| v.as_str()).unwrap_or("?"), c.get("xp").and_then(|v| v.as_i64()).unwrap_or(0)
            )).collect::<Vec<_>>().join(", ");
            let preview = if preview.is_empty() { "None".into() } else { preview };
            let fields = vec![
                field("🔥 Streak", format!("**{}** days", prof.get("streak").and_then(|v| v.as_i64()).unwrap_or(0)), true),
                field("⚡ Total XP", format!("**{}**", prof.get("total_xp").and_then(|v| v.as_i64()).unwrap_or(0)), true),
                field("🌍 Learning", format!("`{}`", prof.get("learning_language").and_then(|v| v.as_str()).unwrap_or("--")), true),
                field("👥 Social", format!("**{}** Followers • **{}** Following", users("followers"), users("following")), false),
                field(&format!("📚 Courses ({})", courses.len()), preview, false),
            ];
            let name = prof.get("display_name").and_then(|v| v.as_str()).unwrap_or(target);
            let uname = prof.get("username").and_then(|v| v.as_str()).unwrap_or(target);
            let desc = format!("Duolingo User ID: `{}` • {}", prof.get("user_id").and_then(|v| v.as_str()).unwrap_or("?"), if prof.get("has_plus").and_then(|v| v.as_bool()).unwrap_or(false) { "Super / Plus" } else { "Free Tier" });
            reply_embed(state, &format!("👤 {} (@{})", name, uname), &desc, 0x1CB0F6, fields, post_to_channel).await
        }
        "gephi" => {
            if !settings.plugin_gephi {
                return reply_embed(state, "⚠️ Gephi Plugin Disabled", "Enable the Gephi plugin in Settings -> Modular Plugins first.", 0xFF4B4B, vec![], post_to_channel).await;
            }
            match crate::gephi::sync_entire_database(&settings, state.0.db.clone()).await {
                Ok(msg) => reply_embed(state, "📤 Gephi Full DB Sync", &msg, 0x58CC02, vec![], post_to_channel).await,
                Err(e) => reply_embed(state, "⚠️ Gephi Sync Failed", &e.to_string(), 0xFF4B4B, vec![], post_to_channel).await,
            }
        }
        "backfill" => {
            match state.start_backfill().await {
                Ok(msg) => reply_embed(state, "⚡ Backfill Missing Streaks", &msg, 0xF59E0B, vec![], post_to_channel).await,
                Err(e) => reply_embed(state, "⚠️ Backfill Failed", &e.to_string(), 0xFF4B4B, vec![], post_to_channel).await,
            }
        }
        _ => reply_embed(state, "❓ Unknown Command", &format!("Type **`{} help`** to see all available commands.", prefix), 0xF59E0B, vec![], post_to_channel).await,
    }
}

/// Background manager: periodic progress embeds + text command channel polling.
pub fn spawn_discord_tasks(state: AppState) {
    // Periodic progress updates
    let st = state.clone();
    tokio::spawn(async move {
        let mut last_sent = Instant::now();
        let mut last_count: u64 = 0;
        let mut was_running = false;
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let settings = st.settings().await;
            let running = st.0.runtime.running.load(Ordering::Relaxed);
            if !running || !auto_enabled(&settings) || !settings.discord_periodic_enabled {
                was_running = running;
                last_sent = Instant::now();
                last_count = st.0.runtime.crawled_this_run.load(Ordering::Relaxed);
                continue;
            }
            if !was_running {
                was_running = true;
                last_sent = Instant::now();
                last_count = st.0.runtime.crawled_this_run.load(Ordering::Relaxed);
                continue;
            }
            let count = st.0.runtime.crawled_this_run.load(Ordering::Relaxed);
            let elapsed_due = last_sent.elapsed().as_secs() >= settings.discord_periodic_secs.max(15);
            let profiles_due = settings.discord_periodic_profiles > 0
                && count.saturating_sub(last_count) >= settings.discord_periodic_profiles;
            if elapsed_due || profiles_due {
                last_sent = Instant::now();
                last_count = count;
                let reason = if elapsed_due { format!("Timer ({}s)", settings.discord_periodic_secs) } else { format!("{} profiles", settings.discord_periodic_profiles) };
                let _ = send_progress(&st, &reason).await;
            }
        }
    });

    // Gateway slash commands
    let st = state.clone();
    tokio::spawn(async move {
        loop {
            let settings = st.settings().await;
            if !settings.plugin_discord || !settings.discord_commands_enabled || settings.discord_bot_token.trim().is_empty() {
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
            if let Err(e) = run_gateway_once(st.clone()).await {
                st.log("warn", format!("Discord gateway disconnected: {}", e)).await;
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    });

    // REST channel message polling (works without privileged message intents)
    let st = state.clone();
    tokio::spawn(async move {
        let mut last_seen: Option<String> = None;
        let mut last_channel = String::new();
        loop {
            tokio::time::sleep(Duration::from_secs(3)).await;
            let settings = st.settings().await;
            let token = settings.discord_bot_token.trim().to_string();
            let channel = settings.discord_channel_id.trim().to_string();
            if !settings.plugin_discord || !settings.discord_commands_enabled || token.is_empty() || channel.is_empty() {
                continue;
            }
            if last_channel != channel {
                last_channel = channel.clone();
                last_seen = None;
            }
            let mut url = format!("https://discord.com/api/v10/channels/{}/messages?limit=6", channel);
            if let Some(id) = &last_seen { url.push_str(&format!("&after={}", id)); }
            let client = match http_client() { Ok(c) => c, Err(_) => continue };
            let resp = match client.get(&url).header("Authorization", format!("Bot {}", token)).send().await {
                Ok(r) if r.status().is_success() => r,
                _ => continue,
            };
            let messages = match resp.json::<Vec<Value>>().await { Ok(m) => m, Err(_) => continue };
            if messages.is_empty() { continue; }
            let newest = messages.first().and_then(|m| m.get("id")).and_then(|v| v.as_str()).map(|s| s.to_string());
            if last_seen.is_none() {
                last_seen = newest;
                continue;
            }
            for msg in messages.iter().rev() {
                if let Some(id) = msg.get("id").and_then(|v| v.as_str()) {
                    last_seen = Some(id.to_string());
                }
                if msg.get("author").and_then(|a| a.get("bot")).and_then(|v| v.as_bool()).unwrap_or(false) {
                    continue;
                }
                let content = msg.get("content").and_then(|v| v.as_str()).unwrap_or("").trim();
                let cl = content.to_lowercase();
                if cl.starts_with(&settings.discord_command_prefix.to_lowercase()) || cl.starts_with("/duo") || cl.starts_with("!duo") {
                    let author = msg.get("author").and_then(|a| a.get("username")).and_then(|v| v.as_str()).unwrap_or("DiscordUser");
                    let _ = handle_command(&st, content, author, true).await;
                }
            }
        }
    });
}

fn parse_interaction_command(data: &Value) -> String {
    let cmd_name = data.get("name").and_then(|v| v.as_str()).unwrap_or("help").to_lowercase();
    let options = data.get("options").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    if cmd_name == "duo" && !options.is_empty() {
        let sub = options[0].get("name").and_then(|v| v.as_str()).unwrap_or("help");
        let mut parts = vec!["/duo".to_string(), sub.to_string()];
        if let Some(sub_opts) = options[0].get("options").and_then(|v| v.as_array()) {
            for o in sub_opts {
                if let Some(v) = o.get("value") {
                    parts.push(match v {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    });
                }
            }
        }
        parts.join(" ")
    } else {
        let mut parts = vec!["/duo".to_string(), cmd_name];
        for o in options {
            if let Some(v) = o.get("value") {
                parts.push(match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                });
            }
        }
        parts.join(" ")
    }
}

async fn handle_interaction(state: &AppState, interaction: &Value) {
    if interaction.get("type").and_then(|v| v.as_u64()) != Some(2) { return; }
    let Some(inter_id) = interaction.get("id").and_then(|v| v.as_str()) else { return; };
    let Some(inter_token) = interaction.get("token").and_then(|v| v.as_str()) else { return; };
    let app_id = interaction.get("application_id").and_then(|v| v.as_str()).unwrap_or("");
    let data = interaction.get("data").cloned().unwrap_or(Value::Null);
    let author = interaction.get("member").and_then(|m| m.get("user"))
        .or_else(|| interaction.get("user"))
        .and_then(|u| u.get("global_name").or_else(|| u.get("username")))
        .and_then(|v| v.as_str()).unwrap_or("DiscordUser").to_string();
    let client = match http_client() { Ok(c) => c, Err(_) => return };
    // Acknowledge with deferred channel message.
    let _ = client.post(format!("https://discord.com/api/v10/interactions/{}/{}/callback", inter_id, inter_token))
        .json(&json!({"type": 5})).send().await;
    let cmd_text = parse_interaction_command(&data);
    let res = handle_command(state, &cmd_text, &author, false).await;
    let fields = res.get("fields").cloned().unwrap_or_else(|| json!([]));
    let mut embed = json!({
        "title": res.get("title").cloned().unwrap_or_else(|| json!("🦉 Duo Crawler")),
        "description": res.get("description").cloned().unwrap_or_else(|| json!("")),
        "color": res.get("color").cloned().unwrap_or_else(|| json!(0x58CC02)),
        "timestamp": chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
    });
    if let Some(arr) = fields.as_array() {
        if !arr.is_empty() { embed["fields"] = fields; }
    }
    let _ = client.patch(format!("https://discord.com/api/v10/webhooks/{}/{}/messages/@original", app_id, inter_token))
        .json(&json!({"embeds": [embed]}))
        .send().await;
}

async fn run_gateway_once(state: AppState) -> Result<()> {
    use tokio_tungstenite::tungstenite::Message;
    let settings = state.settings().await;
    let token = settings.discord_bot_token.trim().to_string();
    if token.is_empty() { return Err(anyhow!("missing token")); }
    let (ws, _) = tokio_tungstenite::connect_async("wss://gateway.discord.gg/?v=10&encoding=json").await?;
    let (mut write, mut read) = ws.split();
    let hello = tokio::time::timeout(Duration::from_secs(10), read.next()).await
        .map_err(|_| anyhow!("gateway hello timeout"))?
        .ok_or_else(|| anyhow!("gateway closed before hello"))??;
    let hello_txt = match hello { Message::Text(t) => t.to_string(), _ => return Err(anyhow!("unexpected hello frame")) };
    let hello_v: Value = serde_json::from_str(&hello_txt)?;
    let heartbeat_ms = hello_v.get("d").and_then(|d| d.get("heartbeat_interval")).and_then(|v| v.as_f64()).unwrap_or(41250.0);
    let hb = Duration::from_millis((heartbeat_ms * 0.85) as u64);
    write.send(Message::Text(json!({
        "op": 2,
        "d": {
            "token": token,
            "intents": 1,
            "properties": {"os": "linux", "browser": "duo_crawler_rust", "device": "duo_crawler_rust"}
        }
    }).to_string())).await?;

    let mut hb_timer = tokio::time::interval(hb);
    hb_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    hb_timer.tick().await;
    let mut last_seq: Option<Value> = None;
    loop {
        // Stop if config gets disabled.
        {
            let s = state.settings().await;
            if !s.plugin_discord || !s.discord_commands_enabled || s.discord_bot_token.trim().is_empty() {
                return Ok(());
            }
        }
        tokio::select! {
            _ = hb_timer.tick() => {
                write.send(Message::Text(json!({"op": 1, "d": last_seq}).to_string())).await?;
            }
            msg = read.next() => {
                let Some(msg) = msg else { break; };
                let msg = msg?;
                let txt = match msg {
                    Message::Text(t) => t.to_string(),
                    Message::Binary(b) => String::from_utf8_lossy(&b).to_string(),
                    Message::Close(_) => break,
                    _ => continue,
                };
                let Ok(v) = serde_json::from_str::<Value>(&txt) else { continue; };
                if let Some(seq) = v.get("s") { if !seq.is_null() { last_seq = Some(seq.clone()); } }
                match v.get("op").and_then(|o| o.as_u64()).unwrap_or(0) {
                    1 => { write.send(Message::Text(json!({"op": 1, "d": last_seq}).to_string())).await?; }
                    7 | 9 => break,
                    0 => {
                        if v.get("t").and_then(|t| t.as_str()) == Some("INTERACTION_CREATE") {
                            if let Some(d) = v.get("d") {
                                let st = state.clone();
                                let d_clone = d.clone();
                                tokio::spawn(async move { handle_interaction(&st, &d_clone).await; });
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}
