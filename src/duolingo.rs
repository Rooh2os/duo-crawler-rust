use anyhow::{anyhow, Result};
use rand::Rng;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, USER_AGENT};
use serde_json::{Map, Value};
use std::time::Duration;

use crate::model::{Course, Friend, Profile};

#[derive(Clone)]
pub struct DuolingoClient {
    http: reqwest::Client,
    simulation: bool,
}

impl DuolingoClient {
    pub fn new(jwt_token: &str) -> Result<Self> {
        Self::new_config(jwt_token, false)
    }

    pub fn new_config(jwt_token: &str, simulation: bool) -> Result<Self> {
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
            .tcp_nodelay(true)
            .tcp_keepalive(Duration::from_secs(30))
            .timeout(Duration::from_secs(15))
            .gzip(true)
            .brotli(true)
            .deflate(true)
            .build()?;
        Ok(Self { http, simulation })
    }

    pub fn is_simulation(&self) -> bool {
        self.simulation
    }

    pub fn has_token(&self) -> bool {
        // we don't store the token separately; just expose via config if needed
        true
    }

    /// Fetch the base profile only (no extra course lookup).
    /// Keeping this separate lets the crawler run the extra-course and
    /// follower/following requests concurrently after the profile resolves.
    pub async fn fetch_profile_base(&self, username: &str, user_id_hint: Option<&str>) -> Result<Option<Profile>> {
        if self.simulation {
            let mut p = simulate_profile(username, user_id_hint);
            let _ = &mut p;
            return Ok(Some(p));
        }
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
        Ok(Some(parse_profile(user, username, uid)))
    }

    /// Fetch profile including extra (non-language) courses, used by the lookup API.
    pub async fn fetch_profile(&self, username: &str, user_id_hint: Option<&str>) -> Result<Option<Profile>> {
        let Some(mut profile) = self.fetch_profile_base(username, user_id_hint).await? else {
            return Ok(None);
        };
        if let Some(uid) = profile.user_id.clone() {
            if let Ok(v2) = self.fetch_v2_courses(&uid).await {
                merge_courses(&mut profile, v2);
            }
        }
        Ok(Some(profile))
    }

    pub async fn fetch_extra_courses(&self, user_id: &str) -> Result<Vec<Course>> {
        self.fetch_v2_courses(user_id).await
    }

    pub fn apply_extra_courses(profile: &mut Profile, extra: Vec<Course>) {
        merge_courses(profile, extra);
    }

    async fn fetch_v2_courses(&self, user_id: &str) -> Result<Vec<Course>> {
        if self.simulation {
            let _ = user_id;
            return Ok(vec![]);
        }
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
        if self.simulation {
            return Ok(simulate_friends(user_id, followers));
        }
        // kind is "followers" or "following"
        // Try the modern friends endpoints first (matches Duolingo web), then legacy fallback.
        let kind = if followers { "followers" } else { "following" };
        let candidate_urls = [
            format!("https://www.duolingo.com/2023-05-23/friends/users/{}/{}?pageSize=500", user_id, kind),
            format!("https://www.duolingo.com/2017-06-30/friends/users/{}/{}?pageSize=500&viewerId={}", user_id, kind, user_id),
            format!("https://www.duolingo.com/2017-06-30/users/{}/{}?pageSize=500", user_id, kind),
        ];
        let mut last_status: Option<u16> = None;

        for base in candidate_urls {
            let mut out: Vec<Friend> = Vec::new();
            let mut cursor: Option<String> = None;
            let mut seen_cursors: std::collections::HashSet<String> = std::collections::HashSet::new();
            let mut recognized_any = false;

            for _ in 0..50 {
                let mut url = base.clone();
                if let Some(c) = &cursor {
                    if c.starts_with("http://") || c.starts_with("https://") {
                        url = c.clone();
                    } else {
                        url.push_str("&cursor=");
                        url.push_str(&urlencoding::encode(c));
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
                    // Authentication is per-session, so other endpoint shapes will reject too.
                    return Err(anyhow!("social_auth_rejected:{}:http{}", kind, last_status.unwrap_or(0)));
                }
                if !resp.status().is_success() {
                    break;
                }
                let body: Value = match resp.json().await {
                    Ok(v) => v,
                    Err(_) => break,
                };
                let (items, next, recognized) = extract_social_page(&body, kind);
                if !recognized {
                    break;
                }
                recognized_any = true;
                for it in items {
                    if let Some(f) = parse_friend(&it) {
                        out.push(f);
                    }
                }
                match next {
                    Some(n) if seen_cursors.insert(n.clone()) => cursor = Some(n),
                    _ => break,
                }
            }
            if !out.is_empty() {
                let mut seen = std::collections::HashSet::new();
                out.retain(|f| seen.insert(f.username.to_lowercase()));
                return Ok(out);
            }
            if recognized_any {
                // A valid successful response that is genuinely empty: no need to hit other URLs.
                return Ok(out);
            }
        }

        anyhow::bail!("social_fetch_failed:{}:http{}", kind, last_status.unwrap_or(0))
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
        raw: compact_raw(user),
    }
}

/// Keep only useful profile fields. Duolingo's authenticated user payload includes
/// multi-megabyte experiment/config blobs that are useless to store or return.
pub(crate) fn compact_raw(user: &Value) -> Value {
    const KEEP: &[&str] = &[
        "id", "username", "name", "bio", "totalXp", "streak", "streakData",
        "learningLanguage", "fromLanguage", "hasPlus", "hasSuper", "hasSubscription",
        "picture", "courses", "creationDate", "currentCourseId", "profileCountry",
        "motivation", "betaStatus",
    ];
    let Some(obj) = user.as_object() else {
        return Value::Null;
    };
    let mut out = Map::new();
    for key in KEEP {
        if let Some(v) = obj.get(*key) {
            out.insert((*key).to_string(), v.clone());
        }
    }
    Value::Object(out)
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
    let id = obj.get("id").and_then(|v| v.as_str()).map(|s| s.to_string());
    let subject = obj.get("subject").and_then(|v| v.as_str()).map(|s| s.to_lowercase());
    let mut learning_language = obj.get("learningLanguage").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let from_language = obj.get("fromLanguage").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let xp = obj.get("xp").and_then(|v| v.as_i64()).unwrap_or(0);
    let crowns = obj.get("crowns").and_then(|v| v.as_i64()).unwrap_or(0);
    let title = obj.get("title").and_then(|v| v.as_str()).map(|s| s.to_string())
        .or_else(|| {
            if let Some(subj) = &subject {
                if ["chess", "math", "music"].contains(&subj.as_str()) {
                    let mut c = subj.chars();
                    return Some(match c.next() { None => subj.clone(), Some(f) => f.to_uppercase().collect::<String>() + c.as_str() });
                }
            }
            let id_l = id.as_deref().unwrap_or("").to_uppercase();
            if id_l.contains("CHESS") { return Some("Chess".into()); }
            if id_l.contains("MATH") { return Some("Math".into()); }
            if id_l.contains("MUSIC") { return Some("Music".into()); }
            id.clone()
        })
        .unwrap_or_else(|| "Unknown".into());
    if learning_language.is_empty() {
        if let Some(subj) = &subject {
            if subj != "language" { learning_language = subj.clone(); }
        }
    }
    Some(Course { title, learning_language, from_language, xp, crowns, id, subject })
}

fn merge_courses(profile: &mut Profile, extra: Vec<Course>) {
    for c in extra {
        let existing = profile.courses.iter_mut().find(|e| {
            match (&e.id, &c.id) {
                (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
                _ => e.title.eq_ignore_ascii_case(&c.title) && e.learning_language == c.learning_language,
            }
        });
        if let Some(e) = existing {
            if c.xp > 0 { e.xp = c.xp; }
            if c.crowns > 0 { e.crowns = c.crowns; }
            if c.title != "Unknown" && (e.title == "Unknown" || e.title.is_empty()) { e.title = c.title; }
            if e.learning_language.is_empty() { e.learning_language = c.learning_language; }
            if e.from_language.is_empty() { e.from_language = c.from_language; }
            if e.subject.is_none() { e.subject = c.subject; }
        } else {
            profile.courses.push(c);
        }
    }
    profile.courses.sort_by(|a,b| b.xp.cmp(&a.xp).then(a.title.cmp(&b.title)));
}

fn fnv1a(s: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

fn simulate_profile(username: &str, user_id_hint: Option<&str>) -> Profile {
    let h = fnv1a(&username.to_lowercase());
    let uid = user_id_hint
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("{}", 100_000_000 + (h % 900_000_000)));
    let streak = ((h >> 7) % 651) as i64;
    let total_xp = 450 + ((h >> 17) % 47_000) as i64;
    let all = [
        ("Spanish", "language", "es", "en", "DUOLINGO_ES_EN"),
        ("French", "language", "fr", "en", "DUOLINGO_FR_EN"),
        ("Japanese", "language", "ja", "en", "DUOLINGO_JA_EN"),
        ("Chess", "chess", "chess", "en", "DUOLINGO_CHESS_EN"),
        ("Math", "math", "math", "en", "DUOLINGO_MATH_EN"),
        ("Music", "music", "music", "en", "DUOLINGO_MUSIC_EN"),
    ];
    let mut courses = Vec::new();
    let count = 2 + ((h >> 3) % 3) as usize;
    for i in 0..count {
        let idx = ((h >> (i * 5 + 11)) as usize + i * 2) % all.len();
        let (title, subject, learn, from, id) = all[idx];
        if courses.iter().any(|c: &Course| c.title == title) { continue; }
        courses.push(Course {
            title: title.to_string(),
            learning_language: learn.to_string(),
            from_language: from.to_string(),
            xp: 100 + (((h >> (i * 4 + 20)) % 4500) as i64),
            crowns: 5 + (((h >> (i * 3 + 30)) % 100) as i64),
            id: Some(id.to_string()),
            subject: Some(subject.to_string()),
        });
    }
    courses.sort_by(|a,b| b.xp.cmp(&a.xp));
    let primary = courses.first().cloned();
    let country = ["US", "CA", "GB", "DE", "JP", "ES"][((h >> 9) % 6) as usize];
    let motivation = ["travel", "school", "career", "culture"][((h >> 21) % 4) as usize];
    let raw = serde_json::json!({
        "id": uid,
        "username": username,
        "name": username.replace(['_', '.'], " "),
        "bio": format!("Learning {} on Duolingo!", primary.as_ref().map(|c| c.title.as_str()).unwrap_or("languages")),
        "streak": streak,
        "totalXp": total_xp,
        "fromLanguage": primary.as_ref().map(|c| c.from_language.clone()).unwrap_or_else(|| "en".into()),
        "learningLanguage": primary.as_ref().map(|c| c.learning_language.clone()).unwrap_or_else(|| "es".into()),
        "currentCourseId": primary.as_ref().and_then(|c| c.id.clone()),
        "courses": courses.iter().map(|c| serde_json::json!({
            "id": c.id, "title": c.title, "subject": c.subject,
            "learningLanguage": c.learning_language, "fromLanguage": c.from_language,
            "xp": c.xp, "crowns": c.crowns
        })).collect::<Vec<_>>(),
        "hasPlus": (h % 3) == 0,
        "creationDate": 1450000000i64 + ((h >> 12) % 250_000_000) as i64,
        "profileCountry": country,
        "motivation": motivation,
    });
    Profile {
        username: username.to_string(),
        user_id: Some(uid),
        display_name: Some(username.replace(['_', '.'], " ")),
        bio: Some(format!("Learning {} on Duolingo!", primary.as_ref().map(|c| c.title.as_str()).unwrap_or("languages"))),
        total_xp,
        streak,
        learning_language: Some(primary.as_ref().map(|c| c.learning_language.clone()).unwrap_or_else(|| "es".into())),
        has_plus: (h % 3) == 0,
        picture: None,
        courses,
        raw,
    }
}

fn simulate_friends(seed_key: &str, followers: bool) -> Vec<Friend> {
    const POOL: &[&str] = &[
        "DuoOwl", "Lily_Goth", "Zari_Sparkle", "Falstaff_Bear", "Junior_Champ",
        "Eddy_Runner", "Vikram_Chef", "Lin_Chill", "Lucy_Secret", "Bea_Smart",
        "Oscar_Art", "Polyglot_Sam", "Spanish_Queen", "Tokyo_Learner", "French_Toast",
    ];
    let h = fnv1a(&format!("{}|{}", seed_key.to_lowercase(), if followers { "f" } else { "g" }));
    let count = 2 + (h % 4) as usize;
    let mut out = Vec::new();
    for i in 0..count {
        let idx = ((h >> ((i as u32 + 1) * 6)) as usize + i) % POOL.len();
        let name = POOL[idx];
        if out.iter().any(|f: &Friend| f.username.eq_ignore_ascii_case(name)) { continue; }
        let fh = fnv1a(name);
        out.push(Friend {
            username: name.to_string(),
            user_id: Some(format!("{}", 100_000_000 + (fh % 900_000_000))),
            display_name: Some(name.replace('_', " ")),
            total_xp: Some(450 + ((fh >> 11) % 40_000) as i64),
            has_subscription: Some((fh % 4) == 0),
            picture: None,
        });
    }
    out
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

fn extract_next_cursor(obj: &serde_json::Map<String, Value>) -> Option<String> {
    for key in ["cursor", "nextCursor", "nextPage"] {
        if let Some(s) = obj.get(key).and_then(|v| v.as_str()) {
            if !s.is_empty() {
                return Some(s.to_string());
            }
        }
    }
    None
}

fn extract_social_page(body: &Value, kind: &str) -> (Vec<Value>, Option<String>, bool) {
    // Shapes:
    // 1) { followers: { users: [...], cursor: ..., totalUsers: N } }
    // 2) { followers: [...] } or { users: [...] }
    // 3) direct array
    if let Some(section) = body.get(kind) {
        if let Some(arr) = section.as_array() {
            return (arr.clone(), None, true);
        }
        if let Some(obj) = section.as_object() {
            let next = extract_next_cursor(obj);
            if let Some(arr) = obj.get("users").and_then(|v| v.as_array()) {
                return (arr.clone(), next, true);
            }
            if let Some(arr) = obj.get("items").and_then(|v| v.as_array()) {
                return (arr.clone(), next, true);
            }
            if obj.contains_key("users") || obj.contains_key("totalUsers") {
                return (vec![], next, true);
            }
        }
    }
    if let Some(arr) = body.as_array() {
        return (arr.clone(), None, true);
    }
    if let Some(obj) = body.as_object() {
        let next = extract_next_cursor(obj);
        if let Some(arr) = obj.get("users").and_then(|v| v.as_array()) {
            return (arr.clone(), next, true);
        }
    }
    (vec![], None, false)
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


#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn extracts_friends_users_cursor() {
        let body = json!({
            "followers": {
                "cursor": "abc",
                "totalUsers": 3,
                "users": [{"username": "a"}, {"username": "b"}]
            }
        });
        let (items, next, recognized) = extract_social_page(&body, "followers");
        assert!(recognized);
        assert_eq!(items.len(), 2);
        assert_eq!(next.as_deref(), Some("abc"));
    }

    #[test]
    fn empty_recognized_page_does_not_fall_back() {
        let body = json!({"followers": {"cursor": null, "totalUsers": 0, "users": []}});
        let (items, next, recognized) = extract_social_page(&body, "followers");
        assert!(recognized);
        assert!(items.is_empty());
        assert!(next.is_none());
    }

    #[test]
    fn unknown_error_shape_not_recognized() {
        let body = json!({"details": "some error"});
        let (_, _, recognized) = extract_social_page(&body, "followers");
        assert!(!recognized);
    }

    #[test]
    fn compact_raw_drops_heavy_blobs_and_keeps_core() {
        let user = json!({
            "id": 1, "username": "test", "name": "Test", "totalXp": 42,
            "courses": [{"title": "French"}], "experiments": {"huge": "x".repeat(100000)}
        });
        let c = compact_raw(&user);
        assert!(c.get("experiments").is_none());
        assert_eq!(c.get("username").and_then(|v| v.as_str()), Some("test"));
        assert!(c.get("courses").is_some());
    }
}
