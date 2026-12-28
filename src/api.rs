use axum::{
    body::Body,
    extract::{ConnectInfo, Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{self, Write};
use std::net::SocketAddr;
use tokio::sync::mpsc;

use crate::cluster::{self, lease_tasks, submit_results, LeaseRequest, SubmitRequest};
use crate::config::Settings;
use crate::model::ProfileResponse;
use crate::state::{plugins_status_json, AppState};

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/index.html", get(index))
        .route("/api/status", get(status))
        .route("/api/settings", get(get_settings).post(set_settings))
        .route("/api/settings/export", get(export_settings))
        .route("/api/settings/import", post(import_settings))
        .route("/api/settings/reset", post(reset_settings))
        .route("/api/plugins", get(get_plugins))
        .route("/api/plugins/toggle", post(toggle_plugin))
        .route("/api/logs", get(get_logs))
        .route("/api/logs/clear", post(clear_logs))
        .route("/api/client-ip", get(client_ip))
        .route("/api/crawl/start", post(start_crawl))
        .route("/api/crawl/resume", post(resume_crawl))
        .route("/api/crawl/stop", post(stop_crawl))
        .route("/api/crawl/backfill", post(start_backfill))
        .route("/api/db/clear", post(clear_db))
        .route("/api/profile", get(lookup_profile_query))
        .route("/api/profile/:username", get(lookup_profile))
        .route("/api/export/:kind", get(export_data))
        .route("/api/gephi/stream", get(gephi_stream))
        .route("/api/gephi/test", post(gephi_test))
        .route("/api/gephi/push", post(gephi_push))
        .route("/api/gephi/clear", post(gephi_clear))
        .route("/api/cluster/lease", post(cluster_lease))
        .route("/api/cluster/submit", post(cluster_submit))
        .route("/api/cluster/wake", post(cluster_wake))
        .route("/api/cluster/sleep", post(cluster_sleep))
        .route("/api/cluster/test", post(cluster_test))
        .route("/api/discord/test", post(discord_test))
        .route("/api/discord/status", post(discord_status))
        .route("/api/discord/sync-commands", post(discord_sync_commands))
        .route("/api/discord/command", post(discord_command))
        .route("/api/discord/webhook-test", post(discord_webhook_compat))
        .route("/healthz", get(health))
        .with_state(state)
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn health() -> impl IntoResponse {
    Json(json!({"ok": true}))
}

fn masked_settings_json(settings: &Settings) -> Value {
    let mut s = serde_json::to_value(settings).unwrap_or_else(|_| json!({}));
    let token = settings.jwt_token.clone();
    if let Some(obj) = s.as_object_mut() {
        obj.remove("jwt_token");
    }
    if token.len() > 10 {
        let masked = format!("{}...{}", &token[..6], &token[token.len() - 4..]);
        s["jwt_token_masked"] = json!(masked);
    } else if !token.is_empty() {
        s["jwt_token_masked"] = json!("••••••");
    }
    s
}

fn extract_client_ip(headers: &HeaderMap, peer: SocketAddr) -> String {
    if let Some(v) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        if let Some(first) = v.split(',').next() {
            let ip = first.trim();
            if !ip.is_empty() { return ip.to_string(); }
        }
    }
    if let Some(v) = headers.get("x-real-ip").and_then(|v| v.to_str().ok()) {
        if !v.trim().is_empty() { return v.trim().to_string(); }
    }
    peer.ip().to_string()
}

#[derive(Deserialize)]
struct StatusQuery { since: Option<u64> }

async fn status(
    State(state): State<AppState>,
    Query(q): Query<StatusQuery>,
) -> impl IntoResponse {
    let since = q.since.unwrap_or(0);
    let settings = state.settings().await;
    let crawler = match state.status().await {
        Ok(s) => s,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"ok":false, "error": e.to_string()}))).into_response(),
    };
    let cluster = cluster::cluster_telemetry(&state).await;
    let plugins = plugins_status_json(&settings);
    let checkpoint = crawler.checkpoint.clone();
    let stats = crawler.stats.clone();
    let is_crawling = crawler.running || crawler.backfilling;
    let status_val = match serde_json::to_value(&crawler) {
        Ok(v) => v,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"ok":false, "error": e.to_string()}))).into_response(),
    };
    let (logs, next_cursor) = {
        let buf = state.0.logs.lock();
        (buf.since(since), buf.latest_seq())
    };
    let body = json!({
        "ok": true,
        "is_crawling": is_crawling,
        "is_backfilling": crawler.backfilling,
        "status": status_val,
        "stats": {
            "crawled_this_run": crawler.crawled_this_run,
            "current_depth": crawler.current_depth,
            "queue_current_depth": crawler.queue_depth_size,
            "queue_size": crawler.queue_size,
            "db_users": stats.users,
            "db_edges": stats.edges,
            "db_crawled": stats.crawled,
        },
        "cluster": cluster,
        "plugins": plugins,
        "checkpoint": checkpoint,
        "logs": logs,
        "next_cursor": next_cursor,
        "settings": if since == 0 { masked_settings_json(&settings) } else { Value::Null },
    });
    Json(body).into_response()
}

async fn get_settings(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    Json(json!({
        "ok": true,
        "settings": masked_settings_json(&settings),
        "plugins": plugins_status_json(&settings),
    }))
}

async fn set_settings(State(state): State<AppState>, Json(mut body): Json<Settings>) -> impl IntoResponse {
    // A settings form save should preserve the current JWT if the UI sends a blank one.
    if body.jwt_token.trim().is_empty() {
        body.jwt_token = state.settings().await.jwt_token;
    }
    match state.update_settings(body).await {
        Ok(s) => {
            state.log("info", "Settings updated").await;
            Json(json!({
                "ok": true,
                "settings": masked_settings_json(&s),
                "plugins": plugins_status_json(&s),
            })).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error": e.to_string(),"message": e.to_string()}))).into_response(),
    }
}

async fn get_plugins(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    Json(json!({"ok": true, "plugins": plugins_status_json(&settings)}))
}

#[derive(Deserialize)]
struct PluginToggleReq { id: String, enabled: bool }

async fn toggle_plugin(State(state): State<AppState>, Json(body): Json<PluginToggleReq>) -> impl IntoResponse {
    let id = body.id.trim().to_lowercase();
    let mut s = state.settings().await;
    let ok = match id.as_str() {
        "cluster" => { s.plugin_cluster = body.enabled; true }
        "gephi" => { s.plugin_gephi = body.enabled; true }
        "discord" => { s.plugin_discord = body.enabled; true }
        "viewer" => { s.plugin_viewer = body.enabled; true }
        "exports" => { s.plugin_exports = body.enabled; true }
        _ => false,
    };
    if !ok {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": format!("Unknown plugin '{}'", body.id)}))).into_response();
    }
    match state.update_settings(s).await {
        Ok(s) => {
            state.log("info", format!("Plugin '{}' {}", id, if body.enabled { "enabled" } else { "disabled" })).await;
            Json(json!({
                "ok": true,
                "plugins": plugins_status_json(&s),
                "settings": masked_settings_json(&s),
            })).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"ok":false,"message": e.to_string()}))).into_response(),
    }
}

async fn export_settings(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    let mut val = masked_settings_json(&settings);
    if let Some(obj) = val.as_object_mut() {
        obj.remove("jwt_token_masked");
    }
    let body = serde_json::to_string_pretty(&val).unwrap_or_else(|_| "{}".into());
    let slug: String = settings.cluster_node_name
        .trim()
        .chars()
        .map(|c| if c.is_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    let slug = if slug.is_empty() { "node".into() } else { slug };
    let filename = format!("duolingo_crawler_settings_{}.json", slug);
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/json; charset=utf-8".to_string()),
            (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{}\"", filename)),
        ],
        body,
    )
}

async fn import_settings(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let obj = body.as_object();
    let Some(obj) = obj else {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": "Invalid settings JSON file."}))).into_response();
    };
    let imported_cfg = match obj.get("settings").and_then(|v| v.as_object()) {
        Some(s) => s.clone(),
        None => obj.clone(),
    };
    if imported_cfg.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": "Invalid settings JSON file."}))).into_response();
    }
    let preserve_node_name = obj.get("preserve_node_name").and_then(|v| v.as_bool()).unwrap_or(true);
    let override_role = obj.get("override_cluster_mode").and_then(|v| v.as_str()).unwrap_or("").trim().to_lowercase();
    let current = state.settings().await;
    let current_val = serde_json::to_value(&current).unwrap_or_else(|_| json!({}));
    let Some(mut merged) = current_val.as_object().cloned() else {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"ok": false, "message": "Internal settings error"}))).into_response();
    };
    let mut applied = 0usize;
    for (k, v) in &imported_cfg {
        if k == "schema_version" || k == "jwt_token_masked" { continue; }
        if merged.contains_key(k) {
            if k == "jwt_token" {
                if let Some(s) = v.as_str() {
                    if s.trim().is_empty() { continue; }
                }
            }
            merged.insert(k.clone(), v.clone());
            applied += 1;
        }
    }
    if preserve_node_name && !current.cluster_node_name.trim().is_empty() {
        merged.insert("cluster_node_name".into(), json!(current.cluster_node_name));
    }
    if override_role == "primary" || override_role == "worker" {
        merged.insert("cluster_mode".into(), json!(override_role));
    }
    let parsed: Result<Settings, _> = serde_json::from_value(Value::Object(merged));
    let Ok(mut new_settings) = parsed else {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": "Imported file contains invalid setting values."}))).into_response();
    };
    if new_settings.jwt_token.trim().is_empty() {
        new_settings.jwt_token = current.jwt_token.clone();
    }
    match state.update_settings(new_settings).await {
        Ok(s) => {
            let role = s.cluster_mode.to_uppercase();
            let msg = format!("Imported {} settings (Active Role: {})!", applied, role);
            state.log("info", format!("[Settings] {}", msg)).await;
            Json(json!({
                "ok": true,
                "message": msg,
                "settings": masked_settings_json(&s),
                "plugins": plugins_status_json(&s),
            })).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": e.to_string()}))).into_response(),
    }
}

async fn reset_settings(State(state): State<AppState>) -> impl IntoResponse {
    let current = state.settings().await;
    let mut defaults = Settings::default();
    // Keep credentials and machine identity so a reset doesn't silently break
    // auth or change this node's cluster identity.
    defaults.jwt_token = current.jwt_token.clone();
    if !current.cluster_node_name.trim().is_empty() {
        defaults.cluster_node_name = current.cluster_node_name.clone();
    }
    defaults.db_filename = current.db_filename.clone();
    match state.update_settings(defaults).await {
        Ok(s) => {
            state.log("warn", "Settings reset to defaults").await;
            Json(json!({
                "ok": true,
                "message": "Settings reset to defaults (JWT, node name & DB filename preserved).",
                "settings": masked_settings_json(&s),
                "plugins": plugins_status_json(&s),
            })).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"ok": false, "message": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
struct LogsQuery { since: Option<u64> }

async fn get_logs(State(state): State<AppState>, Query(q): Query<LogsQuery>) -> impl IntoResponse {
    let since = q.since.unwrap_or(0);
    let (logs, next_cursor) = {
        let buf = state.0.logs.lock();
        (buf.since(since), buf.latest_seq())
    };
    Json(json!({"ok": true, "logs": logs, "next_cursor": next_cursor}))
}

async fn clear_logs(State(state): State<AppState>) -> impl IntoResponse {
    state.clear_logs();
    state.log("info", "Activity log buffer cleared").await;
    Json(json!({"ok": true, "message": "Cleared activity log buffer."}))
}

async fn client_ip(
    State(_state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let ip = extract_client_ip(&headers, peer);
    Json(json!({"ok": true, "ip": ip}))
}

async fn start_crawl(State(state): State<AppState>) -> impl IntoResponse {
    match state.start_crawl(false).await {
        Ok(msg) => { state.log("info", &msg).await; Json(json!({"ok": true, "message": msg})).into_response() }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "error": e.to_string(), "message": e.to_string()}))).into_response(),
    }
}
async fn resume_crawl(State(state): State<AppState>) -> impl IntoResponse {
    match state.start_crawl(true).await {
        Ok(msg) => { state.log("info", &msg).await; Json(json!({"ok": true, "message": msg})).into_response() }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "error": e.to_string(), "message": e.to_string()}))).into_response(),
    }
}
async fn stop_crawl(State(state): State<AppState>) -> impl IntoResponse {
    match state.stop_crawl().await {
        Ok(msg) => { state.log("info", &msg).await; Json(json!({"ok": true, "message": msg})).into_response() }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "error": e.to_string(), "message": e.to_string()}))).into_response(),
    }
}
async fn start_backfill(State(state): State<AppState>) -> impl IntoResponse {
    match state.start_backfill().await {
        Ok(msg) => { state.log("info", &msg).await; Json(json!({"ok": true, "message": msg})).into_response() }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "error": e.to_string(), "message": e.to_string()}))).into_response(),
    }
}

async fn clear_db(State(state): State<AppState>) -> impl IntoResponse {
    if state.0.runtime.running.load(std::sync::atomic::Ordering::Relaxed)
        || state.0.runtime.backfilling.load(std::sync::atomic::Ordering::Relaxed)
    {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "error": "Stop crawl before clearing DB", "message": "Stop crawl before clearing DB"}))).into_response();
    }
    match state.0.db.clear_all() {
        Ok(_) => {
            state.0.gephi_tracker.lock().reset();
            state.0.runtime.crawled_this_run.store(0, std::sync::atomic::Ordering::Relaxed);
            state.0.runtime.current_depth.store(0, std::sync::atomic::Ordering::Relaxed);
            state.0.runtime.queue_size.store(0, std::sync::atomic::Ordering::Relaxed);
            state.0.runtime.queue_depth_size.store(0, std::sync::atomic::Ordering::Relaxed);
            state.0.runtime.in_flight.store(0, std::sync::atomic::Ordering::Relaxed);
            *state.0.runtime.last_user.write().await = String::new();
            *state.0.runtime.started_at.write().await = None;
            state.log("warn", "Database cleared").await;
            Json(json!({"ok": true, "message": "Database cleared."})).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"ok": false, "error": e.to_string(), "message": e.to_string()}))).into_response(),
    }
}

/// Shared profile lookup used by the Web UI, API and Discord bot.
pub(crate) async fn lookup_profile_value(state: &AppState, username: &str) -> Value {
    let username = username.trim().trim_start_matches('@');
    let settings = state.settings().await;
    if !settings.plugin_viewer {
        let err = "User Profile Viewer plugin is disabled in Settings -> Modular Plugins.".to_string();
        return json!({
            "ok": false,
            "error": err,
            "profile": ProfileResponse { found: false, profile: None, followers: vec![], following: vec![], error: Some(err) }
        });
    }
    if username.is_empty() {
        return json!({"ok": false, "error": "Missing username parameter.", "message": "Missing username parameter."});
    }
    let client = match crate::duolingo::DuolingoClient::new_config(&settings.jwt_token, settings.use_simulation) {
        Ok(c) => c,
        Err(e) => {
            let msg = format!("Invalid JWT/client configuration: {}", e);
            return json!({
                "ok": false, "error": msg,
                "profile": ProfileResponse { found: false, profile: None, followers: vec![], following: vec![], error: Some(msg) }
            });
        }
    };
    match client.fetch_profile_base(username, None).await {
        Ok(Some(mut p)) => {
            let uid = p.user_id.clone().unwrap_or_default();
            let (extra, fo, fi) = if !uid.is_empty() {
                tokio::join!(
                    client.fetch_extra_courses(&uid),
                    client.fetch_followers(&uid),
                    client.fetch_following(&uid),
                )
            } else {
                (Ok(vec![]), Ok(vec![]), Ok(vec![]))
            };
            if let Ok(extra) = extra {
                crate::duolingo::DuolingoClient::apply_extra_courses(&mut p, extra);
            }
            let mut errs = Vec::new();
            let followers = match fo { Ok(v) => v, Err(e) => { errs.push(e.to_string()); vec![] } };
            let following = match fi { Ok(v) => v, Err(e) => { errs.push(e.to_string()); vec![] } };
            let social_error = if errs.is_empty() { None } else { Some(errs.join("; ")) };

            // Only mark the profile as fully crawled/cached when both social lists succeeded.
            if social_error.is_none() {
                let _ = state.0.db.save_crawl_result(&p, &followers, &following, 0);
            }
            json!({
                "ok": true,
                "profile": ProfileResponse { found: true, profile: Some(p), followers, following, error: social_error }
            })
        }
        Ok(None) => {
            match state.0.db.get_user_profile(username) {
                Ok(Some(p)) => {
                    let (followers, following) = state.0.db.get_friends(username).unwrap_or_default();
                    json!({
                        "ok": true,
                        "profile": ProfileResponse {
                            found: true, profile: Some(p), followers, following,
                            error: Some("Loaded from local DB (not found live)".into())
                        }
                    })
                }
                _ => json!({
                    "ok": false,
                    "error": "User not found",
                    "profile": ProfileResponse { found: false, profile: None, followers: vec![], following: vec![], error: Some("User not found".into()) }
                }),
            }
        }
        Err(e) => {
            if let Ok(Some(p)) = state.0.db.get_user_profile(username) {
                let (followers, following) = state.0.db.get_friends(username).unwrap_or_default();
                return json!({
                    "ok": true,
                    "profile": ProfileResponse {
                        found: true, profile: Some(p), followers, following,
                        error: Some(format!("Live fetch failed, showing cached: {}", e))
                    }
                });
            }
            json!({
                "ok": false,
                "error": e.to_string(),
                "profile": ProfileResponse { found: false, profile: None, followers: vec![], following: vec![], error: Some(e.to_string()) }
            })
        }
    }
}

#[derive(Deserialize)]
struct ProfileQuery { username: Option<String> }

async fn lookup_profile_query(State(state): State<AppState>, Query(q): Query<ProfileQuery>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_viewer {
        return (StatusCode::FORBIDDEN, Json(json!({
            "ok": false,
            "message": "Plugin 'viewer' is currently disabled in Settings -> Modular Plugins.",
            "error": "Plugin 'viewer' is currently disabled."
        }))).into_response();
    }
    let username = q.username.unwrap_or_default().trim().to_string();
    if username.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": "Missing username parameter."}))).into_response();
    }
    Json(lookup_profile_value(&state, &username).await).into_response()
}

async fn lookup_profile(State(state): State<AppState>, Path(username): Path<String>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_viewer {
        return (StatusCode::FORBIDDEN, Json(json!({
            "ok": false,
            "message": "Plugin 'viewer' is currently disabled in Settings -> Modular Plugins.",
            "error": "Plugin 'viewer' is currently disabled."
        }))).into_response();
    }
    Json(lookup_profile_value(&state, &username).await).into_response()
}

struct ChannelWriter {
    tx: mpsc::Sender<Result<Vec<u8>, io::Error>>,
    buf: Vec<u8>,
    chunk_size: usize,
}

impl ChannelWriter {
    fn new(tx: mpsc::Sender<Result<Vec<u8>, io::Error>>) -> Self {
        Self { tx, buf: Vec::with_capacity(64 * 1024), chunk_size: 64 * 1024 }
    }
    fn send_buf(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::take(&mut self.buf);
        self.tx
            .blocking_send(Ok(chunk))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "client disconnected"))
    }
    fn send_error(&mut self, err: io::Error) {
        let _ = self.tx.blocking_send(Err(err));
    }
}

impl Write for ChannelWriter {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        if self.buf.len() >= self.chunk_size {
            self.send_buf()?;
        }
        Ok(data.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.send_buf()
    }
}

fn streaming_response<F>(
    content_type: String,
    filename: Option<String>,
    cors: bool,
    producer: F,
) -> Response
where
    F: FnOnce(&mut ChannelWriter) -> anyhow::Result<()> + Send + 'static,
{
    let (tx, mut rx) = mpsc::channel::<Result<Vec<u8>, io::Error>>(8);
    tokio::task::spawn_blocking(move || {
        let mut writer = ChannelWriter::new(tx);
        match producer(&mut writer) {
            Ok(()) => {
                let _ = writer.flush();
            }
            Err(e) => {
                let msg = format!("{:#}", e);
                tracing::warn!("Export stream aborted: {}", msg);
                writer.send_error(io::Error::new(io::ErrorKind::Other, msg));
            }
        }
    });
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        match rx.recv().await {
            Some(Ok(chunk)) => Some((Ok::<_, io::Error>(axum::body::Bytes::from(chunk)), rx)),
            Some(Err(e)) => Some((Err(e), rx)),
            None => None,
        }
    });
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type);
    if let Some(name) = filename {
        builder = builder.header(header::CONTENT_DISPOSITION, format!("attachment; filename=\"{}\"", name));
    }
    if cors {
        builder = builder.header(header::ACCESS_CONTROL_ALLOW_ORIGIN, "*");
    }
    builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn export_data(State(state): State<AppState>, Path(kind): Path<String>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_exports {
        return (StatusCode::FORBIDDEN, Json(json!({
            "ok": false, "message": "Plugin 'exports' is currently disabled in Settings -> Modular Plugins."
        }))).into_response();
    }
    let db = state.0.db.clone();
    match kind.as_str() {
        "csv" => streaming_response(
            "text/csv; charset=utf-8".into(),
            Some("duolingo_edges.csv".into()),
            false,
            move |w| crate::export::write_csv(&db, w),
        ),
        "json" => streaming_response(
            "application/json; charset=utf-8".into(),
            Some("duolingo_network.json".into()),
            false,
            move |w| crate::export::write_json(&db, w),
        ),
        "graphml" => streaming_response(
            "application/graphml+xml; charset=utf-8".into(),
            Some("duolingo_network.graphml".into()),
            false,
            move |w| crate::export::write_graphml(&db, w),
        ),
        "gexf" => streaming_response(
            "application/gexf+xml; charset=utf-8".into(),
            Some("duolingo_network.gexf".into()),
            false,
            move |w| crate::export::write_gexf(&db, w),
        ),
        "html" => streaming_response(
            "text/html; charset=utf-8".into(),
            Some("duolingo_map.html".into()),
            false,
            move |w| crate::export::write_html_map(&db, 5000, w),
        ),
        _ => (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": "unknown export type"}))).into_response(),
    }
}

fn gephi_disabled_response() -> impl IntoResponse {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "ok": false,
            "message": "Plugin 'gephi' is currently disabled in Settings -> Modular Plugins."
        })),
    )
}

async fn gephi_stream(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_gephi {
        return gephi_disabled_response().into_response();
    }
    let db = state.0.db.clone();
    let start = settings.start_username.clone();
    streaming_response(
        "application/json; charset=utf-8".into(),
        None,
        true,
        move |w| crate::gephi::write_stream(&db, &start, w),
    )
}

async fn gephi_test(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_gephi { return gephi_disabled_response().into_response(); }
    let res = crate::gephi::test_connection(&settings).await;
    let (ok, msg) = match res { Ok(m) => (true, m), Err(e) => (false, e.to_string()) };
    state.log(if ok { "info" } else { "warn" }, format!("Gephi test {}: {}", if ok { "succeeded" } else { "failed" }, msg)).await;
    Json(json!({"ok": ok, "message": msg})).into_response()
}

async fn gephi_push(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_gephi { return gephi_disabled_response().into_response(); }
    let res = crate::gephi::sync_entire_database(&settings, state.0.db.clone()).await;
    let (ok, msg) = match res { Ok(m) => (true, m), Err(e) => (false, e.to_string()) };
    state.log(if ok { "info" } else { "warn" }, format!("Gephi Full DB Sync: {}", msg)).await;
    Json(json!({"ok": ok, "message": msg})).into_response()
}

async fn gephi_clear(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_gephi { return gephi_disabled_response().into_response(); }
    let res = crate::gephi::clear_workspace(&settings).await;
    let (ok, msg) = match res { Ok(m) => (true, m), Err(e) => (false, e.to_string()) };
    state.log(if ok { "info" } else { "warn" }, format!("Gephi Clear Workspace: {}", msg)).await;
    Json(json!({"ok": ok, "message": if ok { "Cleared all nodes & edges in Gephi.".into() } else { msg }})).into_response()
}

async fn cluster_lease(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<LeaseRequest>,
) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return (StatusCode::FORBIDDEN, Json(json!({"ok": false, "message": "Cluster plugin disabled"}))).into_response();
    }
    let ip = extract_client_ip(&headers, peer);
    match lease_tasks(&state, req, ip).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": e.to_string(), "error": e.to_string()}))).into_response(),
    }
}

async fn cluster_submit(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<SubmitRequest>,
) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return (StatusCode::FORBIDDEN, Json(json!({"ok": false, "message": "Cluster plugin disabled"}))).into_response();
    }
    let ip = extract_client_ip(&headers, peer);
    match submit_results(&state, req, ip).await {
        Ok(r) => Json(r).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": e.to_string(), "error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize, Default)]
struct ClusterSecretReq { #[serde(default)] secret: Option<String> }

fn verify_cluster_secret(settings: &Settings, secret: &Option<String>) -> bool {
    settings.cluster_secret.is_empty() || secret.as_deref() == Some(settings.cluster_secret.as_str())
}

async fn cluster_wake(State(state): State<AppState>, Json(body): Json<ClusterSecretReq>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return (StatusCode::FORBIDDEN, Json(json!({"ok": false, "message": "Cluster plugin disabled"}))).into_response();
    }
    if !verify_cluster_secret(&settings, &body.secret) {
        return (StatusCode::FORBIDDEN, Json(json!({"ok": false, "message": "Invalid cluster secret"}))).into_response();
    }
    state.wake_worker().await;
    state.log("info", "Worker node woken by Primary Server").await;
    Json(json!({"ok": true, "message": "Worker node woken by Primary Server."})).into_response()
}

async fn cluster_sleep(State(state): State<AppState>, Json(body): Json<ClusterSecretReq>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return (StatusCode::FORBIDDEN, Json(json!({"ok": false, "message": "Cluster plugin disabled"}))).into_response();
    }
    if !verify_cluster_secret(&settings, &body.secret) {
        return (StatusCode::FORBIDDEN, Json(json!({"ok": false, "message": "Invalid cluster secret"}))).into_response();
    }
    state.sleep_worker().await;
    state.log("info", "Worker node returned to standby by Primary Server").await;
    Json(json!({"ok": true, "message": "Worker node returned to standby."})).into_response()
}

async fn cluster_test(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_cluster {
        return (StatusCode::FORBIDDEN, Json(json!({"ok": false, "message": "Cluster plugin disabled"}))).into_response();
    }
    let (ok, msg) = cluster::test_primary_connection(&state).await;
    state.log(if ok { "info" } else { "warn" }, format!("Cluster connection test {}: {}", if ok { "succeeded" } else { "failed" }, msg)).await;
    Json(json!({"ok": ok, "message": msg})).into_response()
}

fn discord_disabled_response() -> impl IntoResponse {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "ok": false,
            "message": "Plugin 'discord' is currently disabled in Settings -> Modular Plugins."
        })),
    )
}

async fn discord_test(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_discord { return discord_disabled_response().into_response(); }
    let (ok, msg) = crate::discord::send_test(&state).await;
    state.log(if ok { "info" } else { "warn" }, format!("Discord Connection Test: {}", msg)).await;
    Json(json!({"ok": ok, "message": msg})).into_response()
}

async fn discord_status(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_discord { return discord_disabled_response().into_response(); }
    let (ok, msg) = crate::discord::send_status(&state).await;
    state.log(if ok { "info" } else { "warn" }, format!("Discord live status push: {}", msg)).await;
    Json(json!({
        "ok": ok,
        "message": if ok { "Posted live status embed to Discord.".to_string() } else { msg },
    })).into_response()
}

async fn discord_sync_commands(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_discord { return discord_disabled_response().into_response(); }
    let (ok, msg) = crate::discord::register_slash_commands(&settings).await;
    state.log(if ok { "info" } else { "warn" }, format!("Discord slash command sync: {}", msg)).await;
    Json(json!({"ok": ok, "message": msg})).into_response()
}

#[derive(Deserialize)]
struct DiscordCommandReq { command: Option<String>, author: Option<String> }

async fn discord_command(State(state): State<AppState>, Json(body): Json<DiscordCommandReq>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_discord { return discord_disabled_response().into_response(); }
    let cmd = body.command.unwrap_or_default().trim().to_string();
    if cmd.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok": false, "message": "Missing 'command' field."}))).into_response();
    }
    let author = body.author.unwrap_or_else(|| "API".into());
    let mut res = crate::discord::handle_command(&state, &cmd, &author, true).await;
    if let Some(obj) = res.as_object_mut() {
        if !obj.contains_key("message") {
            let title = obj.get("title").and_then(|v| v.as_str()).unwrap_or("Duo Crawler").to_string();
            let desc = obj.get("description").and_then(|v| v.as_str()).unwrap_or("").to_string();
            obj.insert("message".into(), json!(if desc.is_empty() { title } else { format!("{} — {}", title, desc) }));
        }
    }
    Json(res).into_response()
}

#[derive(Deserialize, Default)]
struct DiscordTestReq {
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    author: Option<String>,
}

async fn discord_webhook_compat(State(state): State<AppState>, Json(body): Json<DiscordTestReq>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_discord { return discord_disabled_response().into_response(); }
    if let Some(url) = body.url.filter(|u| !u.trim().is_empty()) {
        let msg = body.message.unwrap_or_else(|| "Duo Crawler webhook test: hello!".into());
        let client = match reqwest::Client::builder().timeout(std::time::Duration::from_secs(8)).build() {
            Ok(c) => c,
            Err(e) => return Json(json!({"ok": false, "message": e.to_string()})).into_response(),
        };
        match client.post(url.trim()).json(&json!({"content": msg})).send().await {
            Ok(r) if r.status().is_success() => Json(json!({"ok": true, "message": "Webhook test sent."})).into_response(),
            Ok(r) => Json(json!({"ok": false, "message": format!("Webhook returned HTTP {}", r.status())})).into_response(),
            Err(e) => Json(json!({"ok": false, "message": e.to_string()})).into_response(),
        }
    } else {
        let (ok, msg) = crate::discord::send_test(&state).await;
        Json(json!({"ok": ok, "message": msg})).into_response()
    }
}
