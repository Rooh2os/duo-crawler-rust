use anyhow::{anyhow, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};
use crate::json_util::{push_i64, push_json_escaped, push_json_str};
use std::io::Write;
use std::rc::Rc;
use std::sync::Arc;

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

struct FnvHasher(u64);

impl Hasher for FnvHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        let mut h = self.0;
        for &b in bytes {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        self.0 = h;
    }
}

impl Default for FnvHasher {
    fn default() -> Self {
        Self(0xcbf29ce484222325)
    }
}

type FnvBuild = BuildHasherDefault<FnvHasher>;

fn push_node_event(
    buf: &mut Vec<u8>,
    username: &str,
    display_name: &str,
    user_id: &str,
    streak: i64,
    total_xp: i64,
    learning_language: &str,
    role: &str,
    depth: Option<i64>,
) -> Result<()> {
    let depth_val = depth.unwrap_or(-1);
    let (r, g, b, size) = match role {
        "start" => ("0.35", "0.8", "0.01", "22.0"),
        "inspected" => ("0.11", "0.69", "0.96", "16.0"),
        _ => ("0.38", "0.78", "0.98", "11.0"),
    };
    let display = if display_name.is_empty() { username } else { display_name };
    let lang = if learning_language.is_empty() { "unknown" } else { learning_language };
    buf.clear();
    buf.extend_from_slice(b"{\"an\":{\"label\":");
    push_json_str(buf, username);
    buf.extend_from_slice(b",\"display_name\":");
    push_json_str(buf, display);
    buf.extend_from_slice(b",\"user_id\":");
    push_json_str(buf, user_id);
    buf.extend_from_slice(b",\"streak\":");
    push_i64(buf, streak);
    buf.extend_from_slice(b",\"total_xp\":");
    push_i64(buf, total_xp);
    buf.extend_from_slice(b",\"learning_language\":");
    push_json_str(buf, lang);
    buf.extend_from_slice(b",\"depth\":");
    push_i64(buf, depth_val);
    buf.extend_from_slice(b",\"depth_layer\":");
    if depth_val >= 0 {
        buf.extend_from_slice(b"\"Depth ");
        push_i64(buf, depth_val);
        buf.push(b'"');
    } else {
        buf.extend_from_slice(b"\"Unknown\"");
    }
    buf.extend_from_slice(if role == "start" || role == "inspected" {
        b",\"profile_inspected\":true,\"r\":"
    } else {
        b",\"profile_inspected\":false,\"r\":"
    });
    buf.extend_from_slice(r.as_bytes());
    buf.extend_from_slice(b",\"g\":");
    buf.extend_from_slice(g.as_bytes());
    buf.extend_from_slice(b",\"b\":");
    buf.extend_from_slice(b.as_bytes());
    buf.extend_from_slice(b",\"size\":");
    buf.extend_from_slice(size.as_bytes());
    buf.extend_from_slice(b"}}");
    Ok(())
}

fn push_edge_event(buf: &mut Vec<u8>, src: &str, dst: &str) -> Result<()> {
    buf.clear();
    buf.extend_from_slice(b"{\"ae\":{\"");
    // Build the `<src>-><dst>` edge id without allocating an intermediate String.
    push_json_escaped(buf, src);
    buf.extend_from_slice(b"->");
    push_json_escaped(buf, dst);
    buf.extend_from_slice(b"\":{\"source\":");
    push_json_str(buf, src);
    buf.extend_from_slice(b",\"target\":");
    push_json_str(buf, dst);
    buf.extend_from_slice(b",\"directed\":true,\"weight\":1.0}}}");
    Ok(())
}

#[inline]
fn lowercase_into(s: &str, buf: &mut String) {
    buf.clear();
    if s.is_ascii() {
        buf.reserve(s.len());
        for &b in s.as_bytes() {
            buf.push(b.to_ascii_lowercase() as char);
        }
    } else {
        buf.extend(s.chars().flat_map(|c| c.to_lowercase()));
    }
}

/// Stream Gephi Graph Streaming events (`an` nodes, then `ae` edges) directly
/// from SQLite as pre-encoded JSON bytes. This avoids materializing millions of
/// serde_json Values/strings in memory and skips a second serialization pass
/// when pushing a full snapshot to Gephi.
pub fn stream_full_event_bytes<F>(db: &Db, start_username: &str, emit: &mut F) -> Result<(usize, usize)>
where
    F: FnMut(&[u8]) -> Result<()>,
{
    let start_low = start_username.trim().to_lowercase();
    let mut canonical: HashMap<String, Rc<str>, FnvBuild> = HashMap::default();
    let mut users_count = 0usize;
    let mut buf: Vec<u8> = Vec::with_capacity(512);

    db.for_each_export_user(None, &mut |u| {
        if u.username.is_empty() {
            return Ok(());
        }
        let low = u.username.to_lowercase();
        if canonical.contains_key(&low) {
            return Ok(());
        }
        let role = if !start_low.is_empty() && low == start_low {
            "start"
        } else if u.crawled {
            "inspected"
        } else {
            "discovered"
        };
        let id: Rc<str> = Rc::from(u.username.as_str());
        canonical.insert(low, id.clone());
        push_node_event(
            &mut buf,
            &id,
            u.display_name.as_deref().unwrap_or(""),
            u.user_id.as_deref().unwrap_or(""),
            u.streak,
            u.total_xp,
            u.learning_language.as_deref().unwrap_or("unknown"),
            role,
            u.discovered_depth,
        )?;
        emit(&buf)?;
        users_count += 1;
        Ok(())
    })?;

    let mut edge_count = 0usize;
    let mut lookup = String::with_capacity(64);
    db.for_each_export_edge(&mut |s, t| {
        if s.eq_ignore_ascii_case(t) {
            return Ok(());
        }
        lowercase_into(s, &mut lookup);
        let s_id: Rc<str> = match canonical.get(lookup.as_str()) {
            Some(v) => v.clone(),
            None => {
                let low = lookup.clone();
                let id: Rc<str> = Rc::from(s);
                canonical.insert(low, id.clone());
                push_node_event(&mut buf, &id, "", "", 0, 0, "unknown", "discovered", None)?;
                emit(&buf)?;
                users_count += 1;
                id
            }
        };
        lowercase_into(t, &mut lookup);
        let t_id: Rc<str> = match canonical.get(lookup.as_str()) {
            Some(v) => v.clone(),
            None => {
                let low = lookup.clone();
                let id: Rc<str> = Rc::from(t);
                canonical.insert(low, id.clone());
                push_node_event(&mut buf, &id, "", "", 0, 0, "unknown", "discovered", None)?;
                emit(&buf)?;
                users_count += 1;
                id
            }
        };
        if s_id.eq_ignore_ascii_case(&t_id) {
            return Ok(());
        }
        push_edge_event(&mut buf, &s_id, &t_id)?;
        emit(&buf)?;
        edge_count += 1;
        Ok(())
    })?;

    Ok((users_count, edge_count))
}

pub fn write_stream<W: Write>(db: &Db, start_username: &str, out: &mut W) -> Result<()> {
    const FLUSH_AT: usize = 512 * 1024;
    let mut batch: Vec<u8> = Vec::with_capacity(FLUSH_AT + 2048);
    stream_full_event_bytes(db, start_username, &mut |line| {
        batch.extend_from_slice(line);
        batch.extend_from_slice(b"\r\n");
        if batch.len() >= FLUSH_AT {
            out.write_all(&batch)?;
            batch.clear();
        }
        Ok(())
    })?;
    if !batch.is_empty() {
        out.write_all(&batch)?;
    }
    Ok(())
}

/// Kept for callers/tests that want an in-memory body; prefer `write_stream`
/// or the streaming HTTP endpoint on large databases.
pub fn stream_body(db: &Db, start_username: &str) -> Result<String> {
    let mut buf = Vec::new();
    write_stream(db, start_username, &mut buf)?;
    Ok(String::from_utf8(buf)?)
}

fn encode_events(events: &[Value]) -> String {
    let mut out = String::new();
    for (i, ev) in events.iter().enumerate() {
        if i > 0 {
            out.push_str("\r\n");
        }
        out.push_str(&ev.to_string());
    }
    out
}

async fn post_payload(settings: &Settings, payload: Vec<u8>) -> Result<String> {
    if payload.is_empty() {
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

async fn post_events(settings: &Settings, events: &[Value]) -> Result<String> {
    if events.is_empty() {
        return Ok("No events to send.".into());
    }
    post_payload(settings, encode_events(events).into_bytes()).await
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

pub async fn sync_entire_database(settings: &Settings, db: Arc<Db>) -> Result<String> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(4);
    let start_username = settings.start_username.clone();
    let producer = tokio::task::spawn_blocking(move || -> Result<(usize, usize)> {
        let mut batch: Vec<u8> = Vec::with_capacity(4 * 1024 * 1024);
        let result = stream_full_event_bytes(&db, &start_username, &mut |line| {
            batch.extend_from_slice(line);
            batch.extend_from_slice(b"\r\n");
            if batch.len() >= 4 * 1024 * 1024 {
                let chunk = std::mem::take(&mut batch);
                if tx.blocking_send(chunk).is_err() {
                    anyhow::bail!("Gephi sync cancelled");
                }
            }
            Ok(())
        });
        let (users, edges) = result?;
        if !batch.is_empty() {
            let _ = tx.blocking_send(batch);
        }
        Ok((users, edges))
    });

    let mut send_result: Result<()> = Ok(());
    while let Some(chunk) = rx.recv().await {
        match post_payload(settings, chunk).await {
            Ok(_) => {}
            Err(e) => {
                send_result = Err(e);
                break;
            }
        }
    }
    drop(rx);
    let produced = producer.await;
    send_result?;
    let (users, edges) = match produced {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return Err(e),
        Err(e) => return Err(anyhow!("Gephi sync task error: {}", e)),
    };
    if users + edges == 0 {
        return Err(anyhow!("Database is empty - run a crawl first."));
    }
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
