use anyhow::{Context, Result};
use parking_lot::Mutex;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::path::Path;
use std::collections::HashMap;

use crate::model::{CheckpointInfo, DbStats, Friend, Profile};

pub struct Db {
    conn: Mutex<Connection>,
}

#[derive(Debug, Clone)]
pub struct CachedUser {
    pub username: String,
    pub user_id: Option<String>,
    pub streak: i64,
    pub crawled: bool,
    pub raw_json: Option<String>,
    pub followers: Vec<String>,
    pub following: Vec<String>,
}

fn profile_raw_json(profile: &Profile) -> String {
    let mut raw = profile.raw.clone();
    if !profile.courses.is_empty() {
        if let Some(obj) = raw.as_object_mut() {
            obj.insert("courses".into(), serde_json::json!(profile.courses.iter().map(|c| serde_json::json!({
                "id": c.id, "title": c.title, "subject": c.subject,
                "learningLanguage": c.learning_language, "fromLanguage": c.from_language,
                "xp": c.xp, "crowns": c.crowns,
            })).collect::<Vec<_>>()));
        }
    }
    serde_json::to_string(&raw).unwrap_or_else(|_| "{}".into())
}

impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("opening sqlite db {}", path.display()))?;
        conn.execute_batch(
            r#"
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA temp_store=MEMORY;
            PRAGMA busy_timeout=5000;
            PRAGMA foreign_keys=OFF;
            "#,
        )?;
        let db = Self { conn: Mutex::new(conn) };
        db.init()?;
        Ok(db)
    }

    fn init(&self) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS users (
                username TEXT PRIMARY KEY,
                user_id TEXT,
                display_name TEXT,
                bio TEXT,
                total_xp INTEGER DEFAULT 0,
                streak INTEGER DEFAULT 0,
                learning_language TEXT,
                has_plus INTEGER DEFAULT 0,
                picture TEXT,
                raw_json TEXT,
                crawled INTEGER DEFAULT 0,
                discovered_depth INTEGER,
                updated_at TEXT DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS follows (
                follower TEXT NOT NULL,
                following TEXT NOT NULL,
                PRIMARY KEY (follower, following)
            );
            CREATE TABLE IF NOT EXISTS crawl_checkpoint (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                start_username TEXT NOT NULL,
                visited_json TEXT NOT NULL,
                queue_json TEXT NOT NULL,
                crawled_count INTEGER NOT NULL DEFAULT 0,
                visited_count INTEGER,
                queue_count INTEGER,
                updated_at TEXT DEFAULT (datetime('now'))
            );
            CREATE INDEX IF NOT EXISTS idx_users_crawled ON users(crawled);
            CREATE INDEX IF NOT EXISTS idx_users_crawled_depth ON users(crawled, discovered_depth, username);
            CREATE INDEX IF NOT EXISTS idx_users_user_id ON users(user_id);
            CREATE INDEX IF NOT EXISTS idx_users_username_nocase ON users(lower(username));
            CREATE INDEX IF NOT EXISTS idx_follows_follower ON follows(follower);
            CREATE INDEX IF NOT EXISTS idx_follows_following ON follows(following);
            CREATE INDEX IF NOT EXISTS idx_follows_follower_nocase ON follows(lower(follower));
            CREATE INDEX IF NOT EXISTS idx_follows_following_nocase ON follows(lower(following));
            "#,
        )?;
        // migration safety: add columns if missing (ignore errors)
        let _ = conn.execute("ALTER TABLE users ADD COLUMN discovered_depth INTEGER", []);
        let _ = conn.execute("ALTER TABLE users ADD COLUMN picture TEXT", []);
        let _ = conn.execute("ALTER TABLE crawl_checkpoint ADD COLUMN visited_count INTEGER", []);
        let _ = conn.execute("ALTER TABLE crawl_checkpoint ADD COLUMN queue_count INTEGER", []);

        // Schema v2: older versions marked profiles crawled=1 even when the
        // follower/following fetch silently failed, and skip_scanned then
        // skipped them forever. Reset completion flags once so those rows are
        // re-verified, and drop any stale checkpoint built from them.
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version < 2 {
            conn.execute("UPDATE users SET crawled=0", [])?;
            conn.execute("DELETE FROM crawl_checkpoint", [])?;
            conn.execute("PRAGMA user_version=2", [])?;
        }
        Ok(())
    }

    pub fn stats(&self) -> Result<DbStats> {
        let conn = self.conn.lock();
        let (users, edges, crawled): (u64, u64, u64) = conn.query_row(
            "SELECT (SELECT COUNT(*) FROM users), (SELECT COUNT(*) FROM follows), (SELECT COUNT(*) FROM users WHERE crawled=1)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        Ok(DbStats { users, edges, crawled })
    }

    pub fn get_checkpoint(&self) -> Result<CheckpointInfo> {
        let conn = self.conn.lock();
        let row = conn
            .query_row(
                "SELECT start_username, visited_count, queue_count, updated_at FROM crawl_checkpoint WHERE id=1",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<i64>>(1)?,
                        r.get::<_, Option<i64>>(2)?,
                        r.get::<_, Option<String>>(3)?,
                    ))
                },
            )
            .optional()?;
        if let Some((start_username, visited_count, queue_count, updated_at)) = row {
            // Only read the full JSON blobs for legacy checkpoints that predate the
            // count columns (avoids loading a huge queue on every UI poll).
            let visited_count = match visited_count {
                Some(v) => v as usize,
                None => conn
                    .query_row("SELECT visited_json FROM crawl_checkpoint WHERE id=1", [], |r| r.get::<_, String>(0))
                    .optional()?
                    .and_then(|s| serde_json::from_str::<Vec<String>>(&s).ok())
                    .map(|v| v.len())
                    .unwrap_or(0),
            };
            let queue_count = match queue_count {
                Some(v) => v as usize,
                None => conn
                    .query_row("SELECT queue_json FROM crawl_checkpoint WHERE id=1", [], |r| r.get::<_, String>(0))
                    .optional()?
                    .and_then(|s| serde_json::from_str::<Vec<(String, u32)>>(&s).ok())
                    .map(|v| v.len())
                    .unwrap_or(0),
            };
            Ok(CheckpointInfo { exists: true, start_username, visited_count, queue_count, updated_at })
        } else {
            Ok(CheckpointInfo { exists: false, start_username: String::new(), visited_count: 0, queue_count: 0, updated_at: None })
        }
    }

    pub fn load_checkpoint(&self) -> Result<Option<(String, Vec<String>, Vec<(String, u32)>, u64)>> {
        let conn = self.conn.lock();
        let row = conn
            .query_row(
                "SELECT start_username, visited_json, queue_json, crawled_count FROM crawl_checkpoint WHERE id=1",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, u64>(3)?,
                    ))
                },
            )
            .optional()?;
        if let Some((start, visited_json, queue_json, crawled_count)) = row {
            let visited: Vec<String> = serde_json::from_str(&visited_json).unwrap_or_default();
            let queue: Vec<(String, u32)> = serde_json::from_str(&queue_json).unwrap_or_default();
            Ok(Some((start, visited, queue, crawled_count)))
        } else {
            Ok(None)
        }
    }

    pub fn save_checkpoint(&self, start_username: &str, visited: &[String], queue: &[(String, u32)], crawled_count: u64) -> Result<()> {
        let visited_json = serde_json::to_string(visited)?;
        let queue_json = serde_json::to_string(queue)?;
        let conn = self.conn.lock();
        conn.execute(
            r#"INSERT INTO crawl_checkpoint (id, start_username, visited_json, queue_json, crawled_count, visited_count, queue_count, updated_at)
               VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, datetime('now'))
               ON CONFLICT(id) DO UPDATE SET
                 start_username=excluded.start_username,
                 visited_json=excluded.visited_json,
                 queue_json=excluded.queue_json,
                 crawled_count=excluded.crawled_count,
                 visited_count=excluded.visited_count,
                 queue_count=excluded.queue_count,
                 updated_at=datetime('now')"#,
            params![start_username, visited_json, queue_json, crawled_count as i64, visited.len() as i64, queue.len() as i64],
        )?;
        Ok(())
    }

    pub fn clear_checkpoint(&self) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute("DELETE FROM crawl_checkpoint WHERE id=1", [])?;
        Ok(())
    }

    pub fn clear_all(&self) -> Result<()> {
        let conn = self.conn.lock();
        conn.execute_batch(
            "DELETE FROM follows; DELETE FROM users; DELETE FROM crawl_checkpoint; VACUUM;",
        )?;
        Ok(())
    }

    pub fn is_crawled(&self, username: &str) -> Result<bool> {
        let conn = self.conn.lock();
        let v: Option<i64> = conn
            .query_row(
                "SELECT crawled FROM users WHERE lower(username)=lower(?1)",
                params![username],
                |r| r.get(0),
            )
            .optional()?;
        Ok(v.unwrap_or(0) == 1)
    }

    pub fn get_known_user_id(&self, username: &str) -> Result<Option<String>> {
        let conn = self.conn.lock();
        let v: Option<Option<String>> = conn
            .query_row(
                "SELECT user_id FROM users WHERE lower(username)=lower(?1) AND user_id IS NOT NULL AND user_id != ''",
                params![username],
                |r| r.get(0),
            )
            .optional()?;
        Ok(v.flatten())
    }

    /// Insert/update a full profile and mark as crawled. Also upsert neighbor stubs.
    pub fn save_crawl_result(
        &self,
        profile: &Profile,
        followers: &[Friend],
        following: &[Friend],
        discovered_depth: u32,
    ) -> Result<()> {
        self.save_crawl_batch_refs(&[(profile, followers, following, discovered_depth)])
    }

    /// Save multiple crawl results in one transaction using borrowed inputs.
    pub fn save_crawl_batch_refs(
        &self,
        results: &[(&Profile, &[Friend], &[Friend], u32)],
    ) -> Result<()> {
        let flagged: Vec<(&Profile, &[Friend], &[Friend], u32, bool)> = results
            .iter()
            .map(|(p, f, g, d)| (*p, *f, *g, *d, true))
            .collect();
        self.save_crawl_batch_refs_with_flags(&flagged)
    }

    /// Same as `save_crawl_batch_refs`, with a per-result `complete` flag. An
    /// incomplete crawl (e.g. social lists rejected due to auth) is stored but
    /// left as crawled=0 so a later run retries it instead of skipping it.
    pub fn save_crawl_batch_refs_with_flags(
        &self,
        results: &[(&Profile, &[Friend], &[Friend], u32, bool)],
    ) -> Result<()> {
        if results.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        {
            let mut upsert_profile = tx.prepare(
                r#"INSERT INTO users (username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, raw_json, crawled, discovered_depth, updated_at)
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, datetime('now'))
                   ON CONFLICT(username) DO UPDATE SET
                     user_id=COALESCE(excluded.user_id, users.user_id),
                     display_name=COALESCE(excluded.display_name, users.display_name),
                     bio=COALESCE(excluded.bio, users.bio),
                     total_xp=excluded.total_xp,
                     streak=excluded.streak,
                     learning_language=COALESCE(excluded.learning_language, users.learning_language),
                     has_plus=excluded.has_plus,
                     picture=COALESCE(excluded.picture, users.picture),
                     raw_json=excluded.raw_json,
                     crawled=CASE WHEN excluded.crawled=1 THEN 1 ELSE users.crawled END,
                     discovered_depth=CASE
                        WHEN users.discovered_depth IS NULL THEN excluded.discovered_depth
                        WHEN excluded.discovered_depth < users.discovered_depth THEN excluded.discovered_depth
                        ELSE users.discovered_depth END,
                     updated_at=datetime('now')"#,
            )?;
            let mut upsert_stub = tx.prepare(
                r#"INSERT INTO users (username, user_id, display_name, total_xp, picture, crawled, discovered_depth, updated_at)
                   VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, datetime('now'))
                   ON CONFLICT(username) DO UPDATE SET
                     user_id=COALESCE(excluded.user_id, users.user_id),
                     display_name=COALESCE(excluded.display_name, users.display_name),
                     total_xp=CASE WHEN excluded.total_xp > 0 THEN excluded.total_xp ELSE users.total_xp END,
                     picture=COALESCE(excluded.picture, users.picture),
                     discovered_depth=CASE
                        WHEN users.discovered_depth IS NULL THEN excluded.discovered_depth
                        WHEN excluded.discovered_depth < users.discovered_depth THEN excluded.discovered_depth
                        ELSE users.discovered_depth END,
                     updated_at=datetime('now')"#,
            )?;
            let mut insert_edge = tx.prepare(
                "INSERT OR IGNORE INTO follows (follower, following) VALUES (?1, ?2)",
            )?;

            for (profile, followers, following, discovered_depth, complete) in results {
                let raw_json = profile_raw_json(profile);
                upsert_profile.execute(params![
                    profile.username,
                    profile.user_id,
                    profile.display_name,
                    profile.bio,
                    profile.total_xp,
                    profile.streak,
                    profile.learning_language,
                    profile.has_plus as i64,
                    profile.picture,
                    raw_json,
                    if *complete { 1i64 } else { 0i64 },
                    *discovered_depth as i64,
                ])?;
                let next_depth = (*discovered_depth + 1) as i64;
                for f in *followers {
                    upsert_stub.execute(params![
                        f.username,
                        f.user_id,
                        f.display_name,
                        f.total_xp.unwrap_or(0),
                        f.picture,
                        next_depth
                    ])?;
                    insert_edge.execute(params![f.username, profile.username])?;
                }
                for f in *following {
                    upsert_stub.execute(params![
                        f.username,
                        f.user_id,
                        f.display_name,
                        f.total_xp.unwrap_or(0),
                        f.picture,
                        next_depth
                    ])?;
                    insert_edge.execute(params![profile.username, f.username])?;
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Save owned results in one transaction (used for cluster batch submit).
    pub fn save_crawl_batch(&self, results: &[(Profile, Vec<Friend>, Vec<Friend>, u32)]) -> Result<()> {
        let refs: Vec<(&Profile, &[Friend], &[Friend], u32)> = results
            .iter()
            .map(|(p, f, g, d)| (p, f.as_slice(), g.as_slice(), *d))
            .collect();
        self.save_crawl_batch_refs(&refs)
    }

    /// Update/insert profile metadata for an outer-edge frontier user without
    /// marking it as fully crawled (backfill must not suppress later expansion).
    pub fn update_user_profile_only(&self, profile: &Profile) -> Result<()> {
        let conn = self.conn.lock();
        let raw_json = profile_raw_json(profile);
        let found: Option<Option<i64>> = conn
            .query_row(
                "SELECT discovered_depth FROM users WHERE lower(username)=lower(?1)",
                params![profile.username],
                |r| r.get(0),
            )
            .optional()?;
        let depth = found.flatten();
        conn.execute(
            r#"INSERT INTO users (username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, raw_json, crawled, discovered_depth, updated_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, ?11, datetime('now'))
               ON CONFLICT(username) DO UPDATE SET
                 user_id=COALESCE(excluded.user_id, users.user_id),
                 display_name=COALESCE(excluded.display_name, users.display_name),
                 bio=COALESCE(excluded.bio, users.bio),
                 total_xp=excluded.total_xp,
                 streak=excluded.streak,
                 learning_language=COALESCE(excluded.learning_language, users.learning_language),
                 has_plus=excluded.has_plus,
                 picture=COALESCE(excluded.picture, users.picture),
                 raw_json=excluded.raw_json,
                 updated_at=datetime('now')"#,
            params![
                profile.username,
                profile.user_id,
                profile.display_name,
                profile.bio,
                profile.total_xp,
                profile.streak,
                profile.learning_language,
                profile.has_plus as i64,
                profile.picture,
                raw_json,
                depth,
            ],
        )?;
        Ok(())
    }

    pub fn get_user_profile(&self, username: &str) -> Result<Option<Profile>> {
        let conn = self.conn.lock();
        let row = conn.query_row(
            "SELECT username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, raw_json
             FROM users WHERE lower(username)=lower(?1)",
            params![username],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, i64>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, Option<String>>(9)?,
                ))
            },
        ).optional()?;
        let Some((username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, raw_json)) = row else {
            return Ok(None);
        };
        let raw: Value = raw_json.as_deref().and_then(|s| serde_json::from_str(s).ok()).unwrap_or(Value::Null);
        let mut courses: Vec<crate::model::Course> = raw.get("courses").and_then(|c| c.as_array()).cloned().unwrap_or_default()
            .into_iter().filter_map(|v| {
                let o = v.as_object()?;
                Some(crate::model::Course {
                    title: o.get("title").and_then(|x| x.as_str()).unwrap_or("Unknown").to_string(),
                    learning_language: o.get("learningLanguage").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                    from_language: o.get("fromLanguage").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                    xp: o.get("xp").and_then(|x| x.as_i64()).unwrap_or(0),
                    crowns: o.get("crowns").and_then(|x| x.as_i64()).unwrap_or(0),
                    id: o.get("id").and_then(|x| x.as_str()).map(|s| s.to_string()),
                    subject: o.get("subject").and_then(|x| x.as_str()).map(|s| s.to_string()),
                })
            }).collect();
        courses.sort_by(|a,b| b.xp.cmp(&a.xp));
        let raw = crate::duolingo::compact_raw(&raw);
        Ok(Some(Profile { username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus: has_plus != 0, picture, courses, raw }))
    }

    pub fn get_friends(&self, username: &str) -> Result<(Vec<Friend>, Vec<Friend>)> {
        let conn = self.conn.lock();
        let mut followers = Vec::new();
        let mut stmt = conn.prepare(
            "SELECT u.username, u.user_id, u.display_name, u.total_xp, u.picture
             FROM follows f JOIN users u ON lower(u.username)=lower(f.follower)
             WHERE lower(f.following)=lower(?1)
             ORDER BY u.total_xp DESC LIMIT 2000"
        )?;
        let rows = stmt.query_map(params![username], |r| {
            Ok(Friend {
                username: r.get(0)?,
                user_id: r.get(1)?,
                display_name: r.get(2)?,
                total_xp: r.get(3)?,
                has_subscription: None,
                picture: r.get(4)?,
            })
        })?;
        for row in rows { followers.push(row?); }

        let mut following = Vec::new();
        let mut stmt = conn.prepare(
            "SELECT u.username, u.user_id, u.display_name, u.total_xp, u.picture
             FROM follows f JOIN users u ON lower(u.username)=lower(f.following)
             WHERE lower(f.follower)=lower(?1)
             ORDER BY u.total_xp DESC LIMIT 2000"
        )?;
        let rows = stmt.query_map(params![username], |r| {
            Ok(Friend {
                username: r.get(0)?,
                user_id: r.get(1)?,
                display_name: r.get(2)?,
                total_xp: r.get(3)?,
                has_subscription: None,
                picture: r.get(4)?,
            })
        })?;
        for row in rows { following.push(row?); }
        Ok((followers, following))
    }

    pub fn get_cached_user_for_skip(&self, username: &str) -> Result<Option<CachedUser>> {
        let conn = self.conn.lock();
        let row = conn.query_row(
            "SELECT username, user_id, streak, crawled, raw_json FROM users WHERE lower(username)=lower(?1)",
            params![username],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?, r.get::<_, Option<String>>(4)?))
        ).optional()?;
        let Some((username, user_id, streak, crawled, raw_json)) = row else { return Ok(None); };
        if crawled != 1 { return Ok(None); }
        let mut followers = Vec::new();
        let mut stmt = conn.prepare("SELECT follower FROM follows WHERE lower(following)=lower(?1)")?;
        let rows = stmt.query_map(params![username], |r| r.get::<_, String>(0))?;
        for r in rows { followers.push(r?); }
        let mut following = Vec::new();
        let mut stmt = conn.prepare("SELECT following FROM follows WHERE lower(follower)=lower(?1)")?;
        let rows = stmt.query_map(params![username], |r| r.get::<_, String>(0))?;
        for r in rows { following.push(r?); }
        Ok(Some(CachedUser { username, user_id, streak, crawled: true, raw_json, followers, following }))
    }

    pub fn all_users_for_export(&self) -> Result<Vec<HashMap<String, Value>>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare(
            "SELECT username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, crawled, discovered_depth FROM users ORDER BY username"
        )?;
        let rows = stmt.query_map([], |r| {
            let mut m = HashMap::new();
            m.insert("username".into(), Value::String(r.get(0)?));
            m.insert("user_id".into(), r.get::<_, Option<String>>(1)?.map(Value::String).unwrap_or(Value::Null));
            m.insert("display_name".into(), r.get::<_, Option<String>>(2)?.map(Value::String).unwrap_or(Value::Null));
            m.insert("bio".into(), r.get::<_, Option<String>>(3)?.map(Value::String).unwrap_or(Value::Null));
            m.insert("total_xp".into(), Value::from(r.get::<_, i64>(4)?));
            m.insert("streak".into(), Value::from(r.get::<_, i64>(5)?));
            m.insert("learning_language".into(), r.get::<_, Option<String>>(6)?.map(Value::String).unwrap_or(Value::Null));
            m.insert("has_plus".into(), Value::from(r.get::<_, i64>(7)? != 0));
            m.insert("picture".into(), r.get::<_, Option<String>>(8)?.map(Value::String).unwrap_or(Value::Null));
            m.insert("crawled".into(), Value::from(r.get::<_, i64>(9)? != 0));
            m.insert("discovered_depth".into(), r.get::<_, Option<i64>>(10)?.map(Value::from).unwrap_or(Value::Null));
            Ok(m)
        })?;
        let mut out = Vec::new();
        for r in rows { out.push(r?); }
        Ok(out)
    }

    pub fn all_edges_for_export(&self) -> Result<Vec<(String, String)>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare("SELECT follower, following FROM follows ORDER BY follower, following")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
        let mut out = Vec::new();
        for r in rows { out.push(r?); }
        Ok(out)
    }

    /// Frontier users that only have friend-card summary data (no full profile
    /// raw payload with courses/creation date) and should be backfilled.
    pub fn get_uninspected_users(&self) -> Result<Vec<String>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare("SELECT username, raw_json FROM users ORDER BY username")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)))?;
        let mut out = Vec::new();
        for row in rows {
            let (username, raw_json) = row?;
            let needs = match raw_json.as_deref() {
                None | Some("") => true,
                Some(s) => match serde_json::from_str::<Value>(s) {
                    Ok(v) => v.get("courses").is_none() && v.get("creationDate").is_none(),
                    Err(_) => true,
                },
            };
            if needs {
                out.push(username);
            }
        }
        Ok(out)
    }

    pub fn uncrawled_users(&self, limit: usize) -> Result<Vec<String>> {
        let conn = self.conn.lock();
        let mut stmt = conn.prepare("SELECT username FROM users WHERE crawled=0 ORDER BY discovered_depth ASC, username ASC LIMIT ?1")?;
        let rows = stmt.query_map(params![limit as i64], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for r in rows { out.push(r?); }
        Ok(out)
    }
}
