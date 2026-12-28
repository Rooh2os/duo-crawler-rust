use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::json;

use crate::cluster::{lease_tasks, submit_results, LeaseRequest, SubmitRequest};
use crate::export;
use crate::model::{LogLine, ProfileResponse};
use crate::state::AppState;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/api/status", get(status))
        .route("/api/settings", get(get_settings).post(set_settings))
        .route("/api/logs", get(get_logs))
        .route("/api/crawl/start", post(start_crawl))
        .route("/api/crawl/resume", post(resume_crawl))
        .route("/api/crawl/stop", post(stop_crawl))
        .route("/api/db/clear", post(clear_db))
        .route("/api/profile/:username", get(lookup_profile))
        .route("/api/export/:kind", get(export_data))
        .route("/api/cluster/lease", post(cluster_lease))
        .route("/api/cluster/submit", post(cluster_submit))
        .route("/api/cluster/wake", post(cluster_wake))
        .route("/api/discord/webhook-test", post(discord_test))
        .route("/healthz", get(health))
        .with_state(state)
}

async fn index() -> Html<&'static str> {
    Html(include_str!("../static/index.html"))
}

async fn health() -> impl IntoResponse {
    Json(json!({"ok": true}))
}

async fn status(State(state): State<AppState>) -> impl IntoResponse {
    match state.status().await {
        Ok(s) => Json(json!({"ok": true, "status": s})).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"ok":false, "error": e.to_string()}))).into_response(),
    }
}

fn masked_settings_json(settings: &crate::config::Settings) -> serde_json::Value {
    let mut s = serde_json::to_value(settings).unwrap_or_else(|_| json!({}));
    let token = settings.jwt_token.clone();
    if let Some(obj) = s.as_object_mut() {
        // Never send the raw JWT back to the browser; keep only a masked hint.
        obj.remove("jwt_token");
    }
    if token.len() > 10 {
        let masked = format!("{}...{}", &token[..6], &token[token.len() - 4..]);
        s["jwt_token_masked"] = json!(masked);
    }
    s
}

async fn get_settings(State(state): State<AppState>) -> impl IntoResponse {
    let settings = state.settings().await;
    Json(json!({"ok": true, "settings": masked_settings_json(&settings)}))
}

async fn set_settings(State(state): State<AppState>, Json(body): Json<crate::config::Settings>) -> impl IntoResponse {
    match state.update_settings(body).await {
        Ok(s) => {
            state.log("info", "Settings updated").await;
            Json(json!({"ok": true, "settings": masked_settings_json(&s)})).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error": e.to_string()}))).into_response(),
    }
}

#[derive(Deserialize)]
struct LogsQuery { since: Option<u64> }

async fn get_logs(State(state): State<AppState>, Query(q): Query<LogsQuery>) -> impl IntoResponse {
    let since = q.since.unwrap_or(0);
    let logs: Vec<LogLine> = state.0.logs.lock().since(since);
    Json(json!({"ok": true, "logs": logs}))
}

async fn start_crawl(State(state): State<AppState>) -> impl IntoResponse {
    match state.start_crawl(false).await {
        Ok(msg) => { state.log("info", &msg).await; Json(json!({"ok":true,"message":msg})).into_response() }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":e.to_string()}))).into_response(),
    }
}
async fn resume_crawl(State(state): State<AppState>) -> impl IntoResponse {
    match state.start_crawl(true).await {
        Ok(msg) => { state.log("info", &msg).await; Json(json!({"ok":true,"message":msg})).into_response() }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":e.to_string()}))).into_response(),
    }
}
async fn stop_crawl(State(state): State<AppState>) -> impl IntoResponse {
    match state.stop_crawl().await {
        Ok(msg) => { state.log("info", &msg).await; Json(json!({"ok":true,"message":msg})).into_response() }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":e.to_string()}))).into_response(),
    }
}

async fn clear_db(State(state): State<AppState>) -> impl IntoResponse {
    if state.0.runtime.running.load(std::sync::atomic::Ordering::Relaxed) {
        return (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":"Stop crawl before clearing DB"}))).into_response();
    }
    match state.0.db.clear_all() {
        Ok(_) => { state.log("warn", "Database cleared").await; Json(json!({"ok":true})).into_response() }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"ok":false,"error":e.to_string()}))).into_response(),
    }
}

async fn lookup_profile(State(state): State<AppState>, Path(username): Path<String>) -> impl IntoResponse {
    let settings = state.settings().await;
    let client = match crate::duolingo::DuolingoClient::new(&settings.jwt_token) {
        Ok(c) => c,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":e.to_string()}))).into_response(),
    };
    // try live fetch, fall back to DB
    match client.fetch_profile_base(&username, None).await {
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
            Json(json!({"ok":true, "profile": ProfileResponse{found:true, profile:Some(p), followers, following, error:social_error}})).into_response()
        }
        Ok(None) => {
            // try DB
            match state.0.db.get_user_profile(&username) {
                Ok(Some(p)) => {
                    let (followers, following) = state.0.db.get_friends(&username).unwrap_or_default();
                    Json(json!({"ok":true, "profile": ProfileResponse{found:true, profile:Some(p), followers, following, error:Some("Loaded from local DB (not found live)".into())}})).into_response()
                }
                _ => Json(json!({"ok":true, "profile": ProfileResponse{found:false, profile:None, followers:vec![], following:vec![], error:Some("User not found".into())}})).into_response(),
            }
        }
        Err(e) => {
            // fallback DB
            if let Ok(Some(p)) = state.0.db.get_user_profile(&username) {
                let (followers, following) = state.0.db.get_friends(&username).unwrap_or_default();
                return Json(json!({"ok":true, "profile": ProfileResponse{found:true, profile:Some(p), followers, following, error:Some(format!("Live fetch failed, showing cached: {}", e))}})).into_response();
            }
            (StatusCode::BAD_GATEWAY, Json(json!({"ok":false,"error":e.to_string()}))).into_response()
        }
    }
}

async fn export_data(State(state): State<AppState>, Path(kind): Path<String>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.plugin_exports {
        return (StatusCode::FORBIDDEN, "Exports plugin disabled").into_response();
    }
    let db = state.0.db.clone();
    let result = tokio::task::spawn_blocking(move || -> anyhow::Result<(String, String, String)> {
        match kind.as_str() {
            "csv" => Ok((export::export_csv(&db)?, "text/csv; charset=utf-8".into(), "duolingo_edges.csv".into())),
            "json" => Ok((export::export_json(&db)?, "application/json; charset=utf-8".into(), "duolingo_network.json".into())),
            "graphml" => Ok((export::export_graphml(&db)?, "application/graphml+xml; charset=utf-8".into(), "duolingo_network.graphml".into())),
            "gexf" => Ok((export::export_gexf(&db)?, "application/gexf+xml; charset=utf-8".into(), "duolingo_network.gexf".into())),
            "html" => Ok((export::export_html_map(&db, 5000)?, "text/html; charset=utf-8".into(), "duolingo_map.html".into())),
            _ => anyhow::bail!("unknown export type"),
        }
    }).await;

    match result {
        Ok(Ok((body, content_type, filename))) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, content_type), (header::CONTENT_DISPOSITION, format!("attachment; filename=\"{}\"", filename))],
            body
        ).into_response(),
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[derive(Deserialize)]
struct ClusterWake { secret: Option<String> }

async fn cluster_lease(State(state): State<AppState>, headers: axum::http::HeaderMap, Json(req): Json<LeaseRequest>) -> impl IntoResponse {
    let ip = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()).unwrap_or("unknown").to_string();
    match lease_tasks(&state, req, ip).await {
        Ok(r) => Json(json!(r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":e.to_string()}))).into_response(),
    }
}
async fn cluster_submit(State(state): State<AppState>, headers: axum::http::HeaderMap, Json(req): Json<SubmitRequest>) -> impl IntoResponse {
    let ip = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()).unwrap_or("unknown").to_string();
    match submit_results(&state, req, ip).await {
        Ok(r) => Json(json!(r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":e.to_string()}))).into_response(),
    }
}
async fn cluster_wake(State(state): State<AppState>, Json(body): Json<ClusterWake>) -> impl IntoResponse {
    let settings = state.settings().await;
    if !settings.cluster_secret.is_empty() && body.secret.as_deref() != Some(settings.cluster_secret.as_str()) {
        return (StatusCode::FORBIDDEN, Json(json!({"ok":false,"error":"bad secret"}))).into_response();
    }
    state.0.runtime.paused.store(false, std::sync::atomic::Ordering::Relaxed);
    state.start_worker().await;
    Json(json!({"ok":true})).into_response()
}

#[derive(Deserialize)]
struct DiscordTestReq { url: Option<String>, message: Option<String> }
async fn discord_test(State(state): State<AppState>, Json(body): Json<DiscordTestReq>) -> impl IntoResponse {
    let settings = state.settings().await;
    let url = body.url.unwrap_or(settings.discord_webhook_url);
    let msg = body.message.unwrap_or_else(|| "Duo Crawler webhook test: hello!".to_string());
    match crate::discord::send_webhook(&url, &msg).await {
        Ok(_) => Json(json!({"ok":true})).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({"ok":false,"error":e.to_string()}))).into_response(),
    }
}
