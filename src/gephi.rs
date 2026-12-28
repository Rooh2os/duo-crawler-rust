use anyhow::{anyhow, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

use crate::config::Settings;
use crate::db::Db;
use crate::model::{Friend, Profile};

/// Builds Gephi Graph Streaming events (`an`, `cn`, `ae`) from crawler data.
#[derive(Default)]
pub struct GephiTracker {
    known_nodes: HashSet<String>,
    inspected_nodes: HashSet<String>,
    known_edges: HashSet<String>,
    canonical_names: HashMap<String, String>,
    node_depths: HashMap<String, i64>,
}

impl GephiTracker {
    pub fn reset(&mut self) {
        self.known_nodes.clear();
        self.inspected_nodes.clear();
        self.known_edges.clear();
        self.canonical_names.clear();
        self.node_depths.clear();
    }

    fn canonical_id(&mut self, username: &str) -> String {
        let low = username.trim().to_lowercase();
        self.canonical_names
            .entry(low)
            .or_insert_with(|| username.trim().to_string())
            .clone()
    }

    fn build_node_event(
        &mut self,
        username: &str,
        display_name: &str,
        user_id: &str,
        streak: i64,
        total_xp: i64,
        learning_language: &str,
        role: &str,
        depth: Option<i64>,
    ) -> Option<Value> {
        let node_id = self.canonical_id(username);
        let low = node_id.to_lowercase();
        if role == "start" || role == "inspected" {
            self.inspected_nodes.insert(low.clone());
        }
        let mut best_depth = depth;
        if role == "start" && best_depth.is_none() {
            best_depth = Some(0);
        }
        if let Some(d) = best_depth {
            if d >= 0 {
                let entry = self.node_depths.entry(low.clone()).or_insert(d);
                if d < *entry {
                    *entry = d;
                }
            }
        }
        let depth_val = self.node_depths.get(&low).copied().unwrap_or(-1);
        let (r, g, b, size) = match role {
            "start" => (0.35, 0.80, 0.01, 22.0),
            "inspected" => (0.11, 0.69, 0.96, 16.0),
            _ => (0.38, 0.78, 0.98, 11.0),
        };
        let mut attrs = serde_json::Map::new();
        attrs.insert("label".into(), json!(node_id));
        attrs.insert("display_name".into(), json!(if display_name.is_empty() { node_id.clone() } else { display_name.to_string() }));
        attrs.insert("user_id".into(), json!(user_id));
        attrs.insert("streak".into(), json!(streak));
        attrs.insert("total_xp".into(), json!(total_xp));
        attrs.insert("learning_language".into(), json!(if learning_language.is_empty() { "unknown" } else { learning_language }));
        attrs.insert("depth".into(), json!(depth_val));
        attrs.insert("depth_layer".into(), json!(if depth_val >= 0 { format!("Depth {}", depth_val) } else { "Unknown".into() }));
        attrs.insert("profile_inspected".into(), json!(self.inspected_nodes.contains(&low)));
        attrs.insert("r".into(), json!(r));
        attrs.insert("g".into(), json!(g));
        attrs.insert("b".into(), json!(b));
        attrs.insert("size".into(), json!(size));

        if !self.known_nodes.contains(&low) {
            self.known_nodes.insert(low);
            return Some(json!({ "an": { node_id: attrs } }));
        }
        if role == "discovered" {
            if self.inspected_nodes.contains(&low) {
                return None;
            }
            attrs.remove("r");
            attrs.remove("g");
            attrs.remove("b");
            attrs.remove("size");
            if streak == 0 { attrs.remove("streak"); }
            if learning_language.is_empty() || learning_language == "unknown" { attrs.remove("learning_language"); }
            if total_xp == 0 { attrs.remove("total_xp"); }
            if depth_val < 0 {
                attrs.remove("depth");
                attrs.remove("depth_layer");
            }
        }
        Some(json!({ "cn": { node_id: attrs } }))
    }

    fn build_edge_events(&mut self, follower: &str, following: &str) -> Vec<Value> {
        let mut events = Vec::new();
        let src_id = self.canonical_id(follower);
        let dst_id = self.canonical_id(following);
        if src_id.eq_ignore_ascii_case(&dst_id) {
            return events;
        }
        let src_low = src_id.to_lowercase();
        let dst_low = dst_id.to_lowercase();
        if !self.known_nodes.contains(&src_low) {
            if let Some(ev) = self.build_node_event(&src_id, "", "", 0, 0, "unknown", "discovered", None) {
                events.push(ev);
            }
        }
        if !self.known_nodes.contains(&dst_low) {
            if let Some(ev) = self.build_node_event(&dst_id, "", "", 0, 0, "unknown", "discovered", None) {
                events.push(ev);
            }
        }
        let edge_id = format!("{}->{}", src_id, dst_id);
        let edge_key = edge_id.to_lowercase();
        if self.known_edges.insert(edge_key) {
            events.push(json!({
                "ae": {
                    edge_id: {
                        "source": src_id,
                        "target": dst_id,
                        "directed": true,
                        "weight": 1.0
                    }
                }
            }));
        }
        events
    }

    /// Live-streaming events for a crawled profile. Duplicate nodes/edges are skipped.
    pub fn profile_events(
        &mut self,
        profile: &Profile,
        followers: &[Friend],
        following: &[Friend],
        depth: u32,
        start_username: &str,
    ) -> Vec<Value> {
        let mut events = Vec::new();
        let role = if profile.username.eq_ignore_ascii_case(start_username) { "start" } else { "inspected" };
        if let Some(ev) = self.build_node_event(
            &profile.username,
            profile.display_name.as_deref().unwrap_or(""),
            profile.user_id.as_deref().unwrap_or(""),
            profile.streak,
            profile.total_xp,
            profile.learning_language.as_deref().unwrap_or("unknown"),
            role,
            Some(depth as i64),
        ) {
            events.push(ev);
        }
        for f in followers {
            let f_xp = f.total_xp.unwrap_or(0);
            if let Some(ev) = self.build_node_event(
                &f.username,
                f.display_name.as_deref().unwrap_or(""),
                f.user_id.as_deref().unwrap_or(""),
                0,
                f_xp,
                "unknown",
                "discovered",
                Some(depth as i64 + 1),
            ) {
                events.push(ev);
            }
            events.extend(self.build_edge_events(&f.username, &profile.username));
        }
        for f in following {
            let f_xp = f.total_xp.unwrap_or(0);
            if let Some(ev) = self.build_node_event(
                &f.username,
                f.display_name.as_deref().unwrap_or(""),
                f.user_id.as_deref().unwrap_or(""),
                0,
                f_xp,
                "unknown",
                "discovered",
                Some(depth as i64 + 1),
            ) {
                events.push(ev);
            }
            events.extend(self.build_edge_events(&profile.username, &f.username));
        }
        events
    }
}

/// Build full snapshot events from SQLite, independent of the live tracker.
pub fn build_full_database_events(db: &Db, start_username: &str) -> Result<(Vec<Value>, usize, usize)> {
    let users = db.all_users_for_export()?;
    let edges = db.all_edges_for_export()?;
    let mut tracker = GephiTracker::default();
    let start_low = start_username.trim().to_lowercase();
    let mut events = Vec::new();
    for u in &users {
        let uname = u.get("username").and_then(|v| v.as_str()).unwrap_or("");
        if uname.is_empty() { continue; }
        let crawled = u.get("crawled").and_then(|v| v.as_bool()).unwrap_or(false);
        let role = if !start_low.is_empty() && uname.to_lowercase() == start_low {
            "start"
        } else if crawled {
            "inspected"
        } else {
            "discovered"
        };
        let depth = u.get("discovered_depth").and_then(|v| v.as_i64());
        if let Some(ev) = tracker.build_node_event(
            uname,
            u.get("display_name").and_then(|v| v.as_str()).unwrap_or(""),
            u.get("user_id").and_then(|v| v.as_str()).unwrap_or(""),
            u.get("streak").and_then(|v| v.as_i64()).unwrap_or(0),
            u.get("total_xp").and_then(|v| v.as_i64()).unwrap_or(0),
            u.get("learning_language").and_then(|v| v.as_str()).unwrap_or("unknown"),
            role,
            depth,
        ) {
            events.push(ev);
        }
    }
    for (s, t) in &edges {
        events.extend(tracker.build_edge_events(s, t));
    }
    Ok((events, users.len(), edges.len()))
}

fn encode_events(events: &[Value]) -> String {
    let mut out = String::with_capacity(events.len() * 96);
    for ev in events {
        out.push_str(&ev.to_string());
        out.push_str("\r\n");
    }
    out
}

pub fn stream_body(db: &Db, start_username: &str) -> Result<String> {
    let (events, _, _) = build_full_database_events(db, start_username)?;
    Ok(encode_events(&events))
}

async fn post_events(settings: &Settings, events: &[Value]) -> Result<String> {
    if events.is_empty() {
        return Ok("No events to send.".into());
    }
    let workspace = settings.gephi_workspace.trim().trim_matches('/');
    let workspace = if workspace.is_empty() { "workspace1" } else { workspace };
    let mut candidates = vec![workspace.to_string()];
    if workspace.eq_ignore_ascii_case("workspace1") {
        candidates.push("workspace0".into());
    } else if workspace.eq_ignore_ascii_case("workspace0") {
        candidates.push("workspace1".into());
    }
    let host = {
        let h = settings.gephi_host.trim();
        if h.is_empty() { "127.0.0.1" } else { h }
    };
    let client = reqwest::Client::builder().timeout(std::time::Duration::from_secs(8)).build()?;
    let payload = encode_events(events);
    let mut last_err = String::from("Gephi unreachable");
    for ws in candidates {
        let url = format!("http://{}:{}/{}/?operation=updateGraph", host, settings.gephi_port, ws);
        match client
            .post(&url)
            .header("Content-Type", "application/json; charset=utf-8")
            .body(payload.clone())
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => return Ok(format!("Connected to Gephi ({})", ws)),
            Ok(resp) => {
                last_err = format!("HTTP {} on {}", resp.status(), url);
            }
            Err(e) => {
                last_err = e.to_string();
            }
        }
    }
    Err(anyhow!(last_err))
}

pub async fn test_connection(settings: &Settings) -> Result<String> {
    let events = vec![json!({"dn": {"filter": "NONE_TEST"}})];
    post_events(settings, &events).await
}

pub async fn clear_workspace(settings: &Settings) -> Result<String> {
    let events = vec![json!({"dn": {"filter": "ALL"}})];
    post_events(settings, &events).await?;
    Ok("Cleared all nodes & edges in Gephi.".into())
}

pub async fn sync_entire_database(settings: &Settings, db: &Db) -> Result<String> {
    let (events, users, edges) = build_full_database_events(db, &settings.start_username)?;
    if events.is_empty() {
        return Err(anyhow!("Database is empty - run a crawl first."));
    }
    post_events(settings, &events).await?;
    Ok(format!(
        "Synced {} users & {} edges to Gephi ({}:{}/{}).",
        users, edges, settings.gephi_host, settings.gephi_port, settings.gephi_workspace
    ))
}

pub async fn push_live_events(settings: &Settings, events: Vec<Value>) -> Result<()> {
    if events.is_empty() {
        return Ok(());
    }
    let _ = post_events(settings, &events).await?;
    Ok(())
}
