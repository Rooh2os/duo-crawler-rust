use anyhow::{anyhow, Result};
use rand::Rng;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, USER_AGENT};
use serde_json::Value;
use std::time::Duration;

use crate::model::{Course, Friend, Profile};

#[derive(Clone)]
pub struct DuolingoClient {
    http: reqwest::Client,
}

impl DuolingoClient {
    pub fn new(jwt_token: &str) -> Result<Self> {
        let mut headers = HeaderMap::new();
        headers.insert(USER_AGENT, HeaderValue::from_static("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36 duo-crawler-rust/0.1"));
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        let clean = jwt_token.trim().trim_matches('"').trim();
        let clean = clean.strip_prefix("Bearer ").unwrap_or(clean);
        let clean = clean.strip_prefix("jwt_token=").unwrap_or(clean);
        if !clean.is_empty() {
            let v = HeaderValue::from_str(&format!("Bearer {}", clean))
                .map_err(|_| anyhow!("Invalid JWT token header value"))?;
            headers.insert(AUTHORIZATION, v);
            if let Ok(cookie) = HeaderValue::from_str(&format!("jwt_token={}", clean)) {
                headers.insert(reqwest::header::COOKIE, cookie);
            }
        }
        let http = reqwest::Client::builder()
            .default_headers(headers)
            .pool_max_idle_per_host(64)
            .tcp_keepalive(Duration::from_secs(30))
            .timeout(Duration::from_secs(15))
            .gzip(true)
            .brotli(true)
            .deflate(true)
            .build()?;
        Ok(Self { http })
    }

    pub fn has_token(&self) -> bool {
        // we don't store the token separately; just expose via config if needed
        true
    }

    pub async fn fetch_profile(&self, username: &str, user_id_hint: Option<&str>) -> Result<Option<Profile>> {
        // Do not pass a restrictive `fields=` list: Duolingo returns empty results for some field combos.
        let url = format!(
            "https://www.duolingo.com/2017-06-30/users?username={}",
            urlencoding::encode(username)
        );
        let resp = self.http.get(&url).send().await?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(anyhow!("rate_limited:429"));
        }
        let resp = resp.error_for_status()?;
        let body: Value = resp.json().await?;
        let Some(user) = body.get("users").and_then(|u| u.as_array()).and_then(|a| a.first()) else {
            return Ok(None);
        };
        let uid = user.get("id").and_then(as_id_string).or_else(|| user_id_hint.map(|s| s.to_string()));
        let mut profile = parse_profile(user, username, uid.clone());

        // Enrich with v2 course data (includes chess/math/music) when we know user id
        if let Some(uid) = uid.as_deref() {
            if let Ok(v2) = self.fetch_v2_courses(uid).await {
                merge_courses(&mut profile, v2);
            }
        }
        Ok(Some(profile))
    }

    async fn fetch_v2_courses(&self, user_id: &str) -> Result<Vec<Course>> {
        // 2023-05-23 endpoint exposes newer course types; best-effort
        let url = format!("https://www.duolingo.com/2023-05-23/users/{}?fields=courses,streak,streakData,totalXp", user_id);
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            return Ok(vec![]);
        }
        let body: Value = resp.json().await?;
        let courses = body
            .get("courses")
            .and_then(|c| c.as_array())
            .cloned()
            .unwrap_or_default();
        Ok(courses.into_iter().filter_map(parse_course).collect())
    }

    pub async fn fetch_followers(&self, user_id: &str) -> Result<Vec<Friend>> {
        self.fetch_social(user_id, true).await
    }
    pub async fn fetch_following(&self, user_id: &str) -> Result<Vec<Friend>> {
        self.fetch_social(user_id, false).await
    }

    async fn fetch_social(&self, user_id: &str, followers: bool) -> Result<Vec<Friend>> {
        // The v2 social endpoints are paginated in some cases; we fetch a generous page
        // and also follow nextCursor if present.
        let kind = if followers { "followers" } else { "following" };
        let candidate_urls = vec![
            format!("https://www.duolingo.com/2023-05-23/friends/users/{}/{}?pageSize=500", user_id, kind),
            format!("https://www.duolingo.com/2017-06-30/friends/users/{}/{}?pageSize=500&viewerId={}", user_id, kind, user_id),
            format!("https://www.duolingo.com/2017-06-30/users/{}/{}?pageSize=500", user_id, kind),
        ];
        let mut last_status: Option<u16> = None;
        let mut auth_rejected = false;

        for base in candidate_urls {
            let mut out: Vec<Friend> = Vec::new();
            let mut page: Option<String> = None;
            let mut ok_any = false;
            for _ in 0..20 {
                let mut url = base.clone();
                if let Some(p) = &page {
                    if p.starts_with("http") {
                        url = p.clone();
                    } else if url.contains('?') {
                        url.push_str(&format!("&page={}", urlencoding::encode(p)));
                    } else {
                        url.push_str(&format!("?page={}", urlencoding::encode(p)));
                    }
                }
                let resp = match self.http.get(&url).send().await {
                    Ok(r) => r,
                    Err(_) => break,
                };
                last_status = Some(resp.status().as_u16());
                if resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    return Err(anyhow!("rate_limited:429"));
                }
                if resp.status() == reqwest::StatusCode::UNAUTHORIZED || resp.status() == reqwest::StatusCode::FORBIDDEN {
                    auth_rejected = true;
                    break;
                }
                if !resp.status().is_success() {
                    break;
                }
                let body: Value = match resp.json().await {
                    Ok(v) => v,
                    Err(_) => break,
                };
                ok_any = true;
                let (items, next) = extract_social_page(&body, kind);
                for it in items {
                    if let Some(f) = parse_friend(&it) {
                        out.push(f);
                    }
                }
                match next {
                    Some(n) if !n.is_empty() => page = Some(n),
                    _ => break,
                }
            }
            if !out.is_empty() {
                let mut seen = std::collections::HashSet::new();
                out.retain(|f| seen.insert(f.username.to_lowercase()));
                return Ok(out);
            }
            if ok_any && !auth_rejected {
                // This endpoint shape responded OK but returned no users; try next endpoint shape.
                continue;
            }
        }

        if auth_rejected {
            anyhow::bail!("social_auth_rejected:{}:http{}", kind, last_status.unwrap_or(0));
        }
        // no data found from any endpoint; could genuinely be empty
        let _ = last_status;
        Ok(vec![])
    }
}

fn as_id_string(v: &Value) -> Option<String> {
    match v {
        Value::Number(n) => Some(n.to_string()),
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

fn parse_profile(user: &Value, fallback_username: &str, user_id: Option<String>) -> Profile {
    let username = user.get("username").and_then(|v| v.as_str()).unwrap_or(fallback_username).to_string();
    let display_name = user.get("name").and_then(|v| v.as_str()).map(|s| s.to_string());
    let bio = user.get("bio").and_then(|v| v.as_str()).map(|s| s.to_string());
    let total_xp = user.get("totalXp").and_then(|v| v.as_i64()).unwrap_or(0);
    let streak = extract_streak(user);
    let learning_language = user.get("learningLanguage").and_then(|v| v.as_str()).map(|s| s.to_string());
    let has_plus = user.get("hasPlus").and_then(|v| v.as_bool()).unwrap_or(false)
        || user.get("hasSuper").and_then(|v| v.as_bool()).unwrap_or(false);
    let picture = user.get("picture").and_then(|v| v.as_str()).map(normalize_picture);
    let courses = user.get("courses").and_then(|c| c.as_array()).cloned().unwrap_or_default()
        .into_iter().filter_map(parse_course).collect();
    Profile {
        username,
        user_id,
        display_name,
        bio,
        total_xp,
        streak,
        learning_language,
        has_plus,
        picture,
        courses,
        raw: user.clone(),
    }
}

fn extract_streak(user: &Value) -> i64 {
    // Try multiple locations Duolingo has used over time
    if let Some(s) = user.get("streak").and_then(|v| v.as_i64()) { if s > 0 { return s; } }
    if let Some(s) = user.get("streakData").and_then(|d| d.get("currentStreak")).and_then(|c| c.get("length")).and_then(|v| v.as_i64()) {
        if s > 0 { return s; }
    }
    if let Some(s) = user.get("site_streak").and_then(|v| v.as_i64()) { if s > 0 { return s; } }
    // sometimes nested
    if let Some(s) = user.get("streakData").and_then(|d| d.get("currentStreak")).and_then(|v| v.as_i64()) { if s > 0 { return s; } }
    0
}

fn parse_course(v: Value) -> Option<Course> {
    let obj = v.as_object()?;
    let learning_language = obj.get("learningLanguage").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let from_language = obj.get("fromLanguage").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let xp = obj.get("xp").and_then(|v| v.as_i64()).unwrap_or(0);
    let title = obj.get("title").and_then(|v| v.as_str()).map(|s| s.to_string())
        .or_else(|| {
            // derive from subject/id for math/music/chess etc
            obj.get("subject").and_then(|v| v.as_str()).map(|s| {
                let mut c = s.chars();
                match c.next() { None => s.to_string(), Some(f) => f.to_uppercase().collect::<String>() + c.as_str() }
            })
        })
        .or_else(|| obj.get("id").and_then(|v| v.as_str()).map(|s| s.to_string()))
        .unwrap_or_else(|| "Unknown".into());
    Some(Course { title, learning_language, from_language, xp })
}

fn merge_courses(profile: &mut Profile, extra: Vec<Course>) {
    for c in extra {
        let exists = profile.courses.iter().any(|e| e.title.eq_ignore_ascii_case(&c.title) && e.learning_language == c.learning_language);
        if !exists {
            profile.courses.push(c);
        }
    }
    profile.courses.sort_by(|a,b| b.xp.cmp(&a.xp).then(a.title.cmp(&b.title)));
}

fn normalize_picture(p: &str) -> String {
    if p.starts_with("//") { return format!("https:{}", p); }
    // upgrade size if it's a duolingo avatar url
    if p.contains("duolingo") && !p.contains("/xlarge") && !p.contains("/xxlarge") {
        // many avatars end with /large or /xlarge; leave as-is otherwise
        return p.to_string();
    }
    p.to_string()
}

fn extract_social_page(body: &Value, kind: &str) -> (Vec<Value>, Option<String>) {
    // Handle several shapes:
    // 1) { followers: [ {username,...}, ... ] }  or following
    // 2) { users: [...] }
    // 3) { followers: { users: [...] , nextCursor: .. } }
    // 4) direct array
    let mut next: Option<String> = None;
    let container = body.get(kind).unwrap_or(body);
    if let Some(obj) = container.as_object() {
        if let Some(n) = obj.get("nextCursor").and_then(|v| v.as_str()) { next = Some(n.to_string()); }
        if let Some(n) = obj.get("nextPage").and_then(|v| v.as_str()) { next = Some(n.to_string()); }
        if let Some(arr) = obj.get("users").and_then(|v| v.as_array()) { return (arr.clone(), next); }
        if let Some(arr) = obj.get("items").and_then(|v| v.as_array()) { return (arr.clone(), next); }
    }
    if let Some(arr) = container.as_array() { return (arr.clone(), next); }
    if let Some(arr) = body.get("users").and_then(|v| v.as_array()) { return (arr.clone(), next); }
    (vec![], next)
}

fn parse_friend(v: &Value) -> Option<Friend> {
    let obj = v.as_object()?;
    let username = obj.get("username").and_then(|v| v.as_str())?.to_string();
    if username.is_empty() { return None; }
    let user_id = obj.get("id").and_then(as_id_string).or_else(|| obj.get("userId").and_then(as_id_string));
    let display_name = obj.get("displayName").and_then(|v| v.as_str())
        .or_else(|| obj.get("name").and_then(|v| v.as_str()))
        .map(|s| s.to_string());
    let total_xp = obj.get("totalXp").and_then(|v| v.as_i64());
    let has_subscription = obj.get("hasSubscription").and_then(|v| v.as_bool());
    let picture = obj.get("picture").and_then(|v| v.as_str()).map(normalize_picture);
    Some(Friend { username, user_id, display_name, total_xp, has_subscription, picture })
}

/// Small helper for polite jittered backoff.
pub async fn backoff_ms(base_ms: u64, attempt: u32) {
    let factor = 1u64 << attempt.min(5);
    let max = (base_ms.max(200) * factor).min(15_000);
    let jitter = rand::thread_rng().gen_range(0..(max / 2 + 1));
    tokio::time::sleep(Duration::from_millis(max / 2 + jitter)).await;
}
