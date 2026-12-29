use anyhow::{Context, Result};
use parking_lot::Mutex;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use crate::model::{CheckpointInfo, DbStats, Friend, Profile};

const READ_POOL_MAX: usize = 4;

/// Smaller SQLite pages reduce write amplification for random B-tree inserts:
/// every dirty leaf page rewritten into the WAL and checkpointed to the main
/// database costs the whole page. 1 KiB pages cut that cost 4x compared with
/// the SQLite 4 KiB default. `users` is deliberately a rowid table rather
/// than WITHOUT ROWID: at 1 KiB, WITHOUT ROWID stores rows as index entries
/// with a ~220 B local-payload limit, so the ~400 B user rows (mostly picture
/// URLs) each spill to an overflow page and double database size and writes.
/// A rowid table keeps rows inline (its tiny username index stays cached) and
/// still looks users up case-insensitively through the NOCASE primary key.
const TARGET_PAGE_SIZE: i64 = 1024;

const CREATE_TABLES_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS users (
    username TEXT PRIMARY KEY COLLATE NOCASE,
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
    follower TEXT NOT NULL COLLATE NOCASE,
    following TEXT NOT NULL COLLATE NOCASE,
    PRIMARY KEY (follower, following)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS crawl_checkpoint (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    start_username TEXT NOT NULL,
    visited_json TEXT NOT NULL,
    queue_json TEXT NOT NULL,
    crawled_count INTEGER NOT NULL DEFAULT 0,
    visited_count INTEGER,
    queue_count INTEGER,
    updated_at TEXT DEFAULT (datetime('now')),
    format_version INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS crawl_frontier (
    seq INTEGER PRIMARY KEY,
    username_lower TEXT NOT NULL,
    username TEXT NOT NULL,
    depth INTEGER NOT NULL,
    user_id_hint TEXT,
    retries INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS crawl_visited (
    username_lower TEXT PRIMARY KEY
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS db_meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
"#;

const CREATE_INDEXES_SQL: &str = r#"
-- Tiny partial index covering the crawled set; avoids indexing the
-- million-plus uncrawled stubs in the users table.
CREATE INDEX IF NOT EXISTS idx_users_crawled ON users(username) WHERE crawled=1;
-- The clustered primary key (follower, following) uses NOCASE columns, so
-- follower lookups need no extra index; only reverse lookups need one.
CREATE INDEX IF NOT EXISTS idx_follows_following_nocase ON follows(following);
CREATE UNIQUE INDEX IF NOT EXISTS idx_frontier_username ON crawl_frontier(username_lower);
"#;

/// A queued frontier item persisted in `crawl_frontier`.
#[derive(Debug, Clone)]
pub struct FrontierEntry {
    pub username: String,
    pub depth: u32,
    pub user_id_hint: Option<String>,
    pub retries: u32,
    pub seq: i64,
}

/// A checkpoint loaded either from the normalized frontier tables or from a
/// legacy JSON checkpoint.
#[derive(Debug, Clone)]
pub struct LoadedCheckpoint {
    pub start_username: String,
    pub visited: Vec<String>,
    pub queue: Vec<FrontierEntry>,
    pub crawled_count: u64,
    pub normalized: bool,
}

/// Ordered incremental mutations to the persisted crawl frontier/visited set.
/// Operations must be applied in order (an item can be added and removed, or
/// removed and re-added for a rate-limit retry, inside one flush interval).
#[derive(Debug, Clone)]
pub enum FrontierOp {
    Remove(String),
    Add(FrontierEntry),
    VisitedAdd(String),
    VisitedRemove(String),
}

#[derive(Debug, Clone, Default)]
pub struct WorkerSubmitStats {
    pub queue_count: usize,
    pub visited_count: usize,
    pub crawled_count: u64,
}

pub struct CachedUser {
    pub username: String,
    pub user_id: Option<String>,
    pub streak: i64,
    pub crawled: bool,
    pub raw_json: Option<String>,
    pub followers: Vec<String>,
    pub following: Vec<String>,
}

/// Typed projection of a user row used by streaming exporters/Gephi.
#[derive(Debug, Clone)]
pub struct ExportUser {
    pub username: String,
    pub user_id: Option<String>,
    pub display_name: Option<String>,
    pub bio: Option<String>,
    pub total_xp: i64,
    pub streak: i64,
    pub learning_language: Option<String>,
    pub has_plus: bool,
    pub picture: Option<String>,
    pub crawled: bool,
    pub discovered_depth: Option<i64>,
}

pub struct Db {
    conn: Mutex<Connection>,
    read_pool: Mutex<Vec<Connection>>,
    path: PathBuf,
    in_memory: bool,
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

struct StubData<'a> {
    username: &'a str,
    user_id: Option<&'a str>,
    display_name: Option<&'a str>,
    total_xp: i64,
    picture: Option<&'a str>,
    depth: i64,
}

/// Borrowed edge plus its NOCASE sort key matching SQLite's ASCII-only
/// case-insensitive collation.
struct EdgeRef<'a> {
    follower: &'a str,
    following: &'a str,
    key: String,
}

impl<'a> EdgeRef<'a> {
    fn new(follower: &'a str, following: &'a str) -> Self {
        let mut key = String::with_capacity(follower.len() + following.len() + 1);
        key.push_str(&follower.to_ascii_lowercase());
        key.push('\0');
        key.push_str(&following.to_ascii_lowercase());
        Self { follower, following, key }
    }
}

fn follows_needs_migration(conn: &Connection) -> Result<bool> {
    let sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='follows'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match sql {
        Some(s) => {
            let upper = s.to_ascii_uppercase();
            !upper.contains("WITHOUT ROWID") || !upper.contains("COLLATE NOCASE")
        }
        None => false,
    })
}

fn migrate_follows_nocase(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(
        r#"
        DROP TRIGGER IF EXISTS trg_follows_ins;
        DROP TRIGGER IF EXISTS trg_follows_del;
        DROP TABLE IF EXISTS follows_new;
        CREATE TABLE follows_new (
            follower TEXT NOT NULL COLLATE NOCASE,
            following TEXT NOT NULL COLLATE NOCASE,
            PRIMARY KEY (follower, following)
        ) WITHOUT ROWID;
        "#,
    )?;
    // OR IGNORE also collapses any legacy rows that differ only by casing,
    // matching the case-insensitive lookups used everywhere else.
    let inserted = tx.execute(
        "INSERT OR IGNORE INTO follows_new (follower, following)
         SELECT follower, following FROM follows ORDER BY follower, following",
        [],
    )? as i64;
    tx.execute_batch(
        r#"
        DROP TABLE follows;
        ALTER TABLE follows_new RENAME TO follows;
        CREATE INDEX IF NOT EXISTS idx_follows_following_nocase ON follows(following);
        "#,
    )?;
    tx.execute(
        "INSERT INTO db_meta(key, value) VALUES ('edges', ?1)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![inserted],
    )?;
    tx.commit()?;
    Ok(())
}

fn frontier_needs_migration(conn: &Connection) -> Result<bool> {
    let sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='crawl_frontier'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match sql {
        Some(s) => !s.to_ascii_uppercase().contains("SEQ INTEGER PRIMARY KEY"),
        None => false,
    })
}

fn visited_needs_migration(conn: &Connection) -> Result<bool> {
    let sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='crawl_visited'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match sql {
        Some(s) => !s.to_ascii_uppercase().contains("WITHOUT ROWID"),
        None => false,
    })
}

fn migrate_frontier_and_visited(conn: &mut Connection) -> Result<()> {
    let migrate_frontier = frontier_needs_migration(conn)?;
    let migrate_visited = visited_needs_migration(conn)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if migrate_frontier {
        tx.execute_batch(
            r#"
            DROP TABLE IF EXISTS crawl_frontier_new;
            CREATE TABLE crawl_frontier_new (
                seq INTEGER PRIMARY KEY,
                username_lower TEXT NOT NULL,
                username TEXT NOT NULL,
                depth INTEGER NOT NULL,
                user_id_hint TEXT,
                retries INTEGER NOT NULL DEFAULT 0
            );
            "#,
        )?;
        let total: i64 = tx.query_row("SELECT COUNT(*) FROM crawl_frontier", [], |r| r.get(0))?;
        let distinct: i64 = tx.query_row("SELECT COUNT(DISTINCT seq) FROM crawl_frontier", [], |r| r.get(0))?;
        if total == distinct {
            tx.execute(
                "INSERT INTO crawl_frontier_new (seq, username_lower, username, depth, user_id_hint, retries)
                 SELECT seq, username_lower, username, depth, user_id_hint, retries
                 FROM crawl_frontier ORDER BY seq",
                [],
            )?;
        } else {
            // Extremely defensive: legacy rows with duplicate seq values are
            // renumbered while preserving their original ordering.
            tx.execute(
                "INSERT INTO crawl_frontier_new (seq, username_lower, username, depth, user_id_hint, retries)
                 SELECT ROW_NUMBER() OVER (ORDER BY seq, username_lower) - 1,
                        username_lower, username, depth, user_id_hint, retries
                 FROM crawl_frontier",
                [],
            )?;
        }
        tx.execute_batch(
            r#"
            DROP TABLE crawl_frontier;
            ALTER TABLE crawl_frontier_new RENAME TO crawl_frontier;
            CREATE UNIQUE INDEX IF NOT EXISTS idx_frontier_username ON crawl_frontier(username_lower);
            "#,
        )?;
    }
    if migrate_visited {
        tx.execute_batch(
            r#"
            DROP TABLE IF EXISTS crawl_visited_new;
            CREATE TABLE crawl_visited_new (
                username_lower TEXT PRIMARY KEY
            ) WITHOUT ROWID;
            INSERT OR IGNORE INTO crawl_visited_new (username_lower)
                SELECT username_lower FROM crawl_visited;
            DROP TABLE crawl_visited;
            ALTER TABLE crawl_visited_new RENAME TO crawl_visited;
            "#,
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn users_needs_nocase_migration(conn: &Connection) -> Result<bool> {
    let sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='users'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match sql {
        Some(s) => {
            let upper = s.to_ascii_uppercase();
            upper.contains("WITHOUT ROWID") || !upper.contains("COLLATE NOCASE")
        }
        None => false,
    })
}

fn migrate_users_nocase(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(
        r#"
        DROP TRIGGER IF EXISTS trg_users_ins;
        DROP TRIGGER IF EXISTS trg_users_del;
        DROP TRIGGER IF EXISTS trg_users_crawled;
        DROP TABLE IF EXISTS users_new;
        CREATE TABLE users_new (
            username TEXT PRIMARY KEY COLLATE NOCASE,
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
        INSERT INTO users_new
            (username, user_id, display_name, bio, total_xp, streak, learning_language,
             has_plus, picture, raw_json, crawled, discovered_depth, updated_at)
        SELECT username, user_id, display_name, bio, total_xp, streak, learning_language,
               has_plus, picture, raw_json, crawled, discovered_depth, updated_at
        FROM (
            SELECT username, user_id, display_name, bio, total_xp, streak, learning_language,
                   has_plus, picture, raw_json, crawled, discovered_depth, updated_at,
                   ROW_NUMBER() OVER (
                       PARTITION BY username COLLATE NOCASE
                       ORDER BY COALESCE(crawled,0) DESC,
                                (raw_json IS NOT NULL AND raw_json != '') DESC,
                                COALESCE(total_xp,0) DESC,
                                COALESCE(updated_at,'') DESC,
                                username ASC
                   ) AS rn
            FROM users
        )
        WHERE rn = 1
        ORDER BY username COLLATE NOCASE;
        DROP TABLE users;
        ALTER TABLE users_new RENAME TO users;
        "#,
    )?;
    // Triggers are dropped while the table is rebuilt, so refresh the cached
    // counters explicitly. Legacy databases can contain case-variant
    // duplicate usernames; the dedupe above collapses them.
    if table_exists(&tx, "main", "db_meta")? {
        tx.execute_batch(
            r#"
            UPDATE db_meta SET value = (SELECT COUNT(*) FROM users) WHERE key = 'users';
            UPDATE db_meta SET value = (SELECT COUNT(*) FROM users WHERE crawled = 1) WHERE key = 'crawled';
            "#,
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn database_needs_rebuild(path: &Path) -> Result<bool> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)
        .with_context(|| format!("inspecting sqlite db {}", path.display()))?;
    conn.execute_batch("PRAGMA busy_timeout=5000;")?;
    let page_size: i64 = conn.query_row("PRAGMA page_size", [], |r| r.get(0))?;
    if page_size != TARGET_PAGE_SIZE {
        return Ok(true);
    }
    // Also rebuild when users still uses the legacy BINARY primary key or a
    // WITHOUT ROWID layout that bloats at 1 KiB pages; the compacted schema
    // deduplicates case-variant usernames and writes rows inline.
    Ok(users_needs_nocase_migration(&conn)?)
}

fn table_exists(conn: &Connection, schema: &str, table: &str) -> Result<bool> {
    let sql = format!("SELECT 1 FROM {}.sqlite_master WHERE type='table' AND name=?1", schema);
    Ok(conn.query_row(&sql, params![table], |_| Ok(())).optional()?.is_some())
}

fn table_has_column(conn: &Connection, schema: &str, table: &str, column: &str) -> Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA {}.table_info({})", schema, table))?;
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        let name: String = r.get(1)?;
        if name.eq_ignore_ascii_case(column) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn col_expr(has: bool, name: &str, fallback: &str) -> String {
    if has { name.to_string() } else { fallback.to_string() }
}

/// Rebuild the database with a compact 1 KiB page size and the current
/// schema. Tables and indexes are written in sorted key order, which packs
/// them tightly and avoids paying random B-tree writes for millions of rows.
/// The original file is left untouched until the new copy is complete and
/// fsynced, then atomically replaced.
fn compact_database(path: &Path) -> Result<()> {
    let tmp = PathBuf::from(format!("{}.compact.tmp", path.to_string_lossy()));
    let _ = std::fs::remove_file(&tmp);
    let tmp_str = tmp.to_string_lossy().to_string();
    let source_str = path.to_string_lossy().to_string();
    let build = (|| -> Result<()> {
        let dst = Connection::open(&tmp)
            .with_context(|| format!("creating compacted sqlite db {}", tmp.display()))?;
        dst.execute_batch(&format!(
            "PRAGMA page_size={}; PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
             PRAGMA temp_store=MEMORY; PRAGMA cache_size=-262144; PRAGMA mmap_size=0;",
            TARGET_PAGE_SIZE
        ))?;
        dst.execute_batch(CREATE_TABLES_SQL)?;
        dst.execute("ATTACH DATABASE ?1 AS src", params![source_str])?;

        let has_users = table_exists(&dst, "src", "users")?;
        let has_follows = table_exists(&dst, "src", "follows")?;
        let has_frontier = table_exists(&dst, "src", "crawl_frontier")?;
        let has_visited = table_exists(&dst, "src", "crawl_visited")?;
        let has_checkpoint = table_exists(&dst, "src", "crawl_checkpoint")?;
        let has_meta = table_exists(&dst, "src", "db_meta")?;

        let src_version: i64 = dst
            .query_row("PRAGMA src.user_version", [], |r| r.get(0))
            .unwrap_or(0);

        let user_select = if has_users {
            let has = |c: &str| table_has_column(&dst, "src", "users", c).unwrap_or(false);
            let crawled_expr = if has("crawled") {
                "COALESCE(crawled,0)".to_string()
            } else if has("is_crawled") {
                "COALESCE(is_crawled,0)".to_string()
            } else {
                "0".to_string()
            };
            let depth_expr = if has("discovered_depth") {
                "discovered_depth".to_string()
            } else if has("depth") {
                "depth".to_string()
            } else {
                "NULL".to_string()
            };
            let select = format!(
                "SELECT username, user_id, display_name, bio, total_xp, streak, learning_language,
                        has_plus, picture, raw_json, crawled, discovered_depth, updated_at
                 FROM (
                    SELECT username, user_id, display_name, bio, total_xp, streak, learning_language,
                           has_plus, picture, raw_json, crawled, discovered_depth, updated_at,
                           ROW_NUMBER() OVER (
                               PARTITION BY username COLLATE NOCASE
                               ORDER BY crawled DESC,
                                        (raw_json IS NOT NULL AND raw_json != '') DESC,
                                        total_xp DESC,
                                        COALESCE(updated_at,'') DESC,
                                        username ASC
                           ) AS rn
                    FROM (
                        SELECT {} AS username, {} AS user_id, {} AS display_name,
                               {} AS bio, {} AS total_xp, {} AS streak,
                               {} AS learning_language, {} AS has_plus,
                               {} AS picture, {} AS raw_json, {} AS crawled,
                               {} AS discovered_depth, {} AS updated_at
                        FROM src.users
                    )
                 )
                 WHERE rn = 1
                 ORDER BY username COLLATE NOCASE",
                col_expr(has("username"), "username", "''"),
                col_expr(has("user_id"), "user_id", "NULL"),
                col_expr(has("display_name"), "display_name", "NULL"),
                col_expr(has("bio"), "bio", "NULL"),
                col_expr(has("total_xp"), "COALESCE(total_xp,0)", "0"),
                col_expr(has("streak"), "COALESCE(streak,0)", "0"),
                col_expr(has("learning_language"), "learning_language", "NULL"),
                col_expr(has("has_plus"), "COALESCE(has_plus,0)", "0"),
                col_expr(has("picture"), "picture", "NULL"),
                col_expr(has("raw_json"), "raw_json", "NULL"),
                crawled_expr.clone(),
                depth_expr,
                col_expr(has("updated_at"), "updated_at", "datetime('now')"),
            );
            Some(select)
        } else {
            None
        };
        dst.execute_batch("BEGIN IMMEDIATE")?;

        let mut inserted_users = 0i64;
        if let Some(select) = user_select {
            inserted_users = dst.execute(
                &format!(
                    "INSERT INTO users (username, user_id, display_name, bio, total_xp, streak,
                        learning_language, has_plus, picture, raw_json, crawled, discovered_depth, updated_at)
                     {}",
                    select
                ),
                [],
            )? as i64;
        }
        let crawled_count: i64 = if has_users {
            dst.query_row("SELECT COUNT(*) FROM users WHERE crawled = 1", [], |r| r.get(0))?
        } else {
            0
        };

        let mut inserted_edges = 0i64;
        if has_follows {
            // Order by the target primary key so the clustered table is
            // bulk-loaded in key order (~full pages) instead of random B-tree
            // splits (~50-60% page fill, nearly doubling database size).
            inserted_edges = dst.execute(
                "INSERT OR IGNORE INTO follows (follower, following)
                 SELECT follower, following FROM src.follows
                 ORDER BY follower COLLATE NOCASE, following COLLATE NOCASE",
                [],
            )? as i64;
        }

        if has_frontier {
            dst.execute(
                "INSERT INTO crawl_frontier (seq, username_lower, username, depth, user_id_hint, retries)
                 SELECT seq, username_lower, username, depth, user_id_hint, retries
                 FROM src.crawl_frontier ORDER BY seq ASC",
                [],
            )?;
        }
        if has_visited {
            dst.execute(
                "INSERT OR IGNORE INTO crawl_visited (username_lower)
                 SELECT username_lower FROM src.crawl_visited
                 ORDER BY username_lower",
                [],
            )?;
        }
        if has_checkpoint {
            let has = |c: &str| table_has_column(&dst, "src", "crawl_checkpoint", c).unwrap_or(false);
            let select = format!(
                "SELECT {}, {}, {}, {}, {}, {}, {}, {}, {} FROM src.crawl_checkpoint",
                col_expr(has("id"), "id", "1"),
                col_expr(has("start_username"), "COALESCE(start_username,'')", "''"),
                col_expr(has("visited_json"), "COALESCE(visited_json,'')", "''"),
                col_expr(has("queue_json"), "COALESCE(queue_json,'')", "''"),
                col_expr(has("crawled_count"), "COALESCE(crawled_count,0)", "0"),
                col_expr(has("visited_count"), "visited_count", "NULL"),
                col_expr(has("queue_count"), "queue_count", "NULL"),
                col_expr(has("updated_at"), "updated_at", "datetime('now')"),
                col_expr(has("format_version"), "COALESCE(format_version,0)", "0"),
            );
            dst.execute(
                &format!(
                    "INSERT INTO crawl_checkpoint (id, start_username, visited_json, queue_json,
                        crawled_count, visited_count, queue_count, updated_at, format_version)
                     {}",
                    select
                ),
                [],
            )?;
        }
        if has_meta {
            dst.execute("INSERT INTO db_meta (key, value) SELECT key, value FROM src.db_meta", [])?;
        }
        // Exact counters keep the UI accurate even if an old database had
        // drifted metadata or legacy duplicate rows collapsed on copy.
        dst.execute(
            "INSERT INTO db_meta (key, value) VALUES ('users', ?1), ('edges', ?2), ('crawled', ?3)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![inserted_users, inserted_edges, crawled_count],
        )?;

        dst.execute_batch(CREATE_INDEXES_SQL)?;
        dst.execute_batch("COMMIT;")?;
        if src_version > 0 {
            dst.execute_batch(&format!("PRAGMA user_version={};", src_version))?;
        }
        dst.execute_batch("DETACH DATABASE src;")?;
        dst.close().map_err(|(_, e)| e)?;
        Ok(())
    })();
    if let Err(e) = build {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    {
        let f = std::fs::OpenOptions::new().read(true).open(&tmp)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)
        .with_context(|| format!("replacing {} with compacted database", path.display()))?;
    let _ = std::fs::remove_file(format!("{}-wal", path.to_string_lossy()));
    let _ = std::fs::remove_file(format!("{}-shm", path.to_string_lossy()));
    let _ = tmp_str;
    Ok(())
}

fn create_triggers(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        r#"
        CREATE TRIGGER IF NOT EXISTS trg_users_ins AFTER INSERT ON users BEGIN
            UPDATE db_meta SET value = value + 1 WHERE key = 'users';
            UPDATE db_meta SET value = value + (CASE WHEN NEW.crawled = 1 THEN 1 ELSE 0 END) WHERE key = 'crawled';
        END;
        CREATE TRIGGER IF NOT EXISTS trg_users_del AFTER DELETE ON users BEGIN
            UPDATE db_meta SET value = value - 1 WHERE key = 'users';
            UPDATE db_meta SET value = value - (CASE WHEN OLD.crawled = 1 THEN 1 ELSE 0 END) WHERE key = 'crawled';
        END;
        CREATE TRIGGER IF NOT EXISTS trg_users_crawled AFTER UPDATE OF crawled ON users
        WHEN OLD.crawled IS NOT NEW.crawled BEGIN
            UPDATE db_meta SET value = value + (CASE WHEN NEW.crawled = 1 THEN 1 ELSE -1 END) WHERE key = 'crawled';
        END;
        CREATE TRIGGER IF NOT EXISTS trg_follows_ins AFTER INSERT ON follows BEGIN
            UPDATE db_meta SET value = value + 1 WHERE key = 'edges';
        END;
        CREATE TRIGGER IF NOT EXISTS trg_follows_del AFTER DELETE ON follows BEGIN
            UPDATE db_meta SET value = value - 1 WHERE key = 'edges';
        END;
        "#,
    )?;
    Ok(())
}

fn drop_triggers(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        r#"
        DROP TRIGGER IF EXISTS trg_users_ins;
        DROP TRIGGER IF EXISTS trg_users_del;
        DROP TRIGGER IF EXISTS trg_users_crawled;
        DROP TRIGGER IF EXISTS trg_follows_ins;
        DROP TRIGGER IF EXISTS trg_follows_del;
        "#,
    )?;
    Ok(())
}

/// Convert a legacy JSON checkpoint row into normalized frontier/visited
/// tables. Must be called with the write connection already locked.
fn normalize_legacy_conn(conn: &mut Connection) -> Result<()> {
    let row = conn
        .query_row(
            "SELECT start_username, visited_json, queue_json, crawled_count, COALESCE(format_version, 0)
             FROM crawl_checkpoint WHERE id=1",
            [],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, u64>(3)?,
                    r.get::<_, i64>(4)?,
                ))
            },
        )
        .optional()?;
    let Some((start, visited_json, queue_json, crawled_count, version)) = row else {
        return Ok(());
    };
    if version >= 2 {
        return Ok(());
    }
    let visited: Vec<String> = serde_json::from_str(&visited_json).unwrap_or_default();
    let queue: Vec<(String, u32)> = serde_json::from_str(&queue_json).unwrap_or_default();

    let tx = conn.transaction()?;
    tx.execute("DELETE FROM crawl_frontier", [])?;
    tx.execute("DELETE FROM crawl_visited", [])?;
    {
        let mut ins_visited = tx.prepare("INSERT OR IGNORE INTO crawl_visited (username_lower) VALUES (?1)")?;
        for v in &visited {
            ins_visited.execute(params![v.to_lowercase()])?;
        }
        let mut ins_frontier = tx.prepare(
            "INSERT OR IGNORE INTO crawl_frontier
             (username_lower, username, depth, user_id_hint, retries, seq)
             VALUES (?1, ?2, ?3, NULL, 0, ?4)",
        )?;
        for (idx, (u, d)) in queue.iter().enumerate() {
            ins_frontier.execute(params![u.to_lowercase(), u, *d as i64, idx as i64])?;
        }
    }
    let visited_count: i64 = tx.query_row("SELECT COUNT(*) FROM crawl_visited", [], |r| r.get(0))?;
    let queue_count: i64 = tx.query_row("SELECT COUNT(*) FROM crawl_frontier", [], |r| r.get(0))?;
    tx.execute(
        "UPDATE crawl_checkpoint SET start_username=?1, visited_json='', queue_json='',
         crawled_count=?2, visited_count=?3, queue_count=?4, format_version=2,
         updated_at=COALESCE(updated_at, datetime('now')) WHERE id=1",
        params![start, crawled_count as i64, visited_count, queue_count],
    )?;
    tx.commit()?;
    Ok(())
}

fn init_read_conn(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        r#"
        PRAGMA query_only=ON;
        PRAGMA busy_timeout=5000;
        PRAGMA cache_size=-32768;
        PRAGMA temp_store=MEMORY;
        PRAGMA mmap_size=268435456;
        "#,
    )?;
    Ok(())
}

impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let in_memory = path.to_string_lossy() == ":memory:";
        if !in_memory
            && std::fs::metadata(path).map(|m| m.len() > 0).unwrap_or(false)
            && database_needs_rebuild(path)?
        {
            compact_database(path)?;
        }
        let conn = if in_memory {
            Connection::open_in_memory()
        } else {
            Connection::open(path)
        }
        .with_context(|| format!("opening sqlite db {}", path.display()))?;
        conn.execute_batch(&format!(
            r#"
            PRAGMA page_size={};
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA temp_store=MEMORY;
            PRAGMA busy_timeout=5000;
            PRAGMA foreign_keys=OFF;
            PRAGMA cache_size=-131072;
            PRAGMA mmap_size=268435456;
            PRAGMA wal_autocheckpoint=8192;
            PRAGMA journal_size_limit=67108864;
            "#,
            TARGET_PAGE_SIZE
        ))?;
        let db = Self {
            conn: Mutex::new(conn),
            read_pool: Mutex::new(Vec::new()),
            path: path.to_path_buf(),
            in_memory,
        };
        db.init()?;
        Ok(db)
    }

    fn open_read_conn(&self) -> Result<Connection> {
        let conn = Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .with_context(|| format!("opening sqlite read connection {}", self.path.display()))?;
        init_read_conn(&conn)?;
        Ok(conn)
    }

    fn with_read<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        if self.in_memory {
            let conn = self.conn.lock();
            return f(&conn);
        }
        let conn = {
            let mut pool = self.read_pool.lock();
            pool.pop()
        };
        let conn = match conn {
            Some(c) => c,
            None => self.open_read_conn()?,
        };
        let result = f(&conn);
        {
            let mut pool = self.read_pool.lock();
            if pool.len() < READ_POOL_MAX {
                pool.push(conn);
            }
        }
        result
    }

    fn init(&self) -> Result<()> {
        let mut conn = self.conn.lock();
        conn.execute_batch(CREATE_TABLES_SQL)?;

        // migration safety: add columns if missing (ignore errors)
        let _ = conn.execute("ALTER TABLE users ADD COLUMN discovered_depth INTEGER", []);
        let _ = conn.execute("ALTER TABLE users ADD COLUMN picture TEXT", []);
        let _ = conn.execute("ALTER TABLE crawl_checkpoint ADD COLUMN visited_count INTEGER", []);
        let _ = conn.execute("ALTER TABLE crawl_checkpoint ADD COLUMN queue_count INTEGER", []);
        let _ = conn.execute("ALTER TABLE crawl_checkpoint ADD COLUMN format_version INTEGER NOT NULL DEFAULT 0", []);

        // One-time compaction of the edges table: clustered NOCASE primary key
        // plus a single reverse index cuts each new edge from five B-tree
        // updates (table + PK autoindex + three secondary indexes) to two.
        if follows_needs_migration(&conn)? {
            migrate_follows_nocase(&mut conn)?;
        }
        // Frontier rows are mostly inserted with increasing seq. Making seq
        // the rowid primary key removes the separate seq index and makes those
        // inserts sequential; the unique username lookup stays a single index.
        if frontier_needs_migration(&conn)? || visited_needs_migration(&conn)? {
            migrate_frontier_and_visited(&mut conn)?;
        }
        // Usernames are looked up case-insensitively everywhere. Using a
        // NOCASE primary key removes a second full B-tree index from the hot
        // stub-insert path.
        if users_needs_nocase_migration(&conn)? {
            migrate_users_nocase(&mut conn)?;
        }

        // Drop indexes that are redundant with the primary keys or unused by
        // the current query set; every extra index slows down hot edge/user writes.
        conn.execute_batch(
            r#"
            DROP INDEX IF EXISTS idx_users_crawled;
            DROP INDEX IF EXISTS idx_users_crawled_lower;
            DROP INDEX IF EXISTS idx_users_username_nocase;
            DROP INDEX IF EXISTS idx_users_user_id;
            DROP INDEX IF EXISTS idx_users_crawled_depth;
            DROP INDEX IF EXISTS idx_users_missing_profile;
            DROP INDEX IF EXISTS idx_follows_follower;
            DROP INDEX IF EXISTS idx_follows_following;
            DROP INDEX IF EXISTS idx_frontier_seq;
            "#,
        )?;
        conn.execute_batch(CREATE_INDEXES_SQL)?;

        // Schema v2: older versions marked profiles crawled=1 even when the
        // follower/following fetch silently failed, and skip_scanned then
        // skipped them forever. Reset completion flags once so those rows are
        // re-verified, and drop any stale checkpoint built from them.
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version < 2 {
            conn.execute("UPDATE users SET crawled=0", [])?;
            conn.execute("DELETE FROM crawl_checkpoint", [])?;
            conn.execute("DELETE FROM crawl_frontier", [])?;
            conn.execute("DELETE FROM crawl_visited", [])?;
            conn.execute("PRAGMA user_version=2", [])?;
        }

        // Initialize exact counters once, then keep them up to date with triggers.
        let meta_initialized: Option<i64> = conn
            .query_row("SELECT value FROM db_meta WHERE key='users'", [], |r| r.get(0))
            .optional()?;
        if meta_initialized.is_none() {
            let users: i64 = conn.query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0))?;
            let edges: i64 = conn.query_row("SELECT COUNT(*) FROM follows", [], |r| r.get(0))?;
            let crawled: i64 = conn.query_row("SELECT COUNT(*) FROM users WHERE crawled=1", [], |r| r.get(0))?;
            conn.execute_batch("DELETE FROM db_meta")?;
            conn.execute("INSERT INTO db_meta(key,value) VALUES ('users', ?1)", params![users])?;
            conn.execute("INSERT INTO db_meta(key,value) VALUES ('edges', ?1)", params![edges])?;
            conn.execute("INSERT INTO db_meta(key,value) VALUES ('crawled', ?1)", params![crawled])?;
        }
        create_triggers(&conn)?;
        Ok(())
    }

    pub fn stats(&self) -> Result<DbStats> {
        self.with_read(|conn| {
            let mut users = 0u64;
            let mut edges = 0u64;
            let mut crawled = 0u64;
            let mut stmt = conn.prepare("SELECT key, value FROM db_meta WHERE key IN ('users','edges','crawled')")?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
            for row in rows {
                let (k, v) = row?;
                match k.as_str() {
                    "users" => users = v.max(0) as u64,
                    "edges" => edges = v.max(0) as u64,
                    "crawled" => crawled = v.max(0) as u64,
                    _ => {}
                }
            }
            Ok(DbStats { users, edges, crawled })
        })
    }

    pub fn get_checkpoint(&self) -> Result<CheckpointInfo> {
        self.with_read(|conn| {
            // Do not select visited_json/queue_json here: legacy checkpoints can
            // contain tens of megabytes of JSON and the metadata counts are
            // normally already stored. Only fall back to the blobs when a
            // legacy row is missing its count columns.
            let row = conn
                .query_row(
                    "SELECT start_username, visited_count, queue_count, updated_at, COALESCE(format_version,0)
                     FROM crawl_checkpoint WHERE id=1",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, Option<i64>>(1)?,
                            r.get::<_, Option<i64>>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, i64>(4)?,
                        ))
                    },
                )
                .optional()?;
            let Some((start_username, mut visited_count, mut queue_count, updated_at, version)) = row else {
                return Ok(CheckpointInfo { exists: false, start_username: String::new(), visited_count: 0, queue_count: 0, updated_at: None });
            };
            if version < 2 && (visited_count.is_none() || queue_count.is_none()) {
                if visited_count.is_none() {
                    let visited_json: String = conn.query_row(
                        "SELECT visited_json FROM crawl_checkpoint WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    visited_count = Some(serde_json::from_str::<Vec<String>>(&visited_json).map(|v| v.len() as i64).unwrap_or(0));
                }
                if queue_count.is_none() {
                    let queue_json: String = conn.query_row(
                        "SELECT queue_json FROM crawl_checkpoint WHERE id=1",
                        [],
                        |r| r.get(0),
                    )?;
                    queue_count = Some(serde_json::from_str::<Vec<(String, u32)>>(&queue_json).map(|v| v.len() as i64).unwrap_or(0));
                }
            }
            Ok(CheckpointInfo {
                exists: true,
                start_username,
                visited_count: visited_count.unwrap_or(0).max(0) as usize,
                queue_count: queue_count.unwrap_or(0).max(0) as usize,
                updated_at,
            })
        })
    }

    /// Load the crawl checkpoint in normalized form. Legacy JSON checkpoints
    /// are parsed once; callers that intend to mutate/continue should call
    /// `ensure_checkpoint_normalized` first so subsequent operations use the
    /// incremental frontier tables.
    pub fn load_crawl_checkpoint(&self) -> Result<Option<LoadedCheckpoint>> {
        self.with_read(|conn| {
            let row = conn
                .query_row(
                    "SELECT start_username, visited_json, queue_json, crawled_count,
                            COALESCE(format_version,0)
                     FROM crawl_checkpoint WHERE id=1",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, u64>(3)?,
                            r.get::<_, i64>(4)?,
                        ))
                    },
                )
                .optional()?;
            let Some((start, visited_json, queue_json, crawled_count, version)) = row else {
                return Ok(None);
            };
            if version >= 2 {
                let mut visited = Vec::new();
                let mut stmt = conn.prepare("SELECT username_lower FROM crawl_visited")?;
                let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
                for r in rows {
                    visited.push(r?);
                }
                let mut queue = Vec::new();
                let mut stmt = conn.prepare(
                    "SELECT username, depth, user_id_hint, retries, seq
                     FROM crawl_frontier ORDER BY seq ASC",
                )?;
                let rows = stmt.query_map([], |r| {
                    Ok(FrontierEntry {
                        username: r.get(0)?,
                        depth: r.get::<_, i64>(1)?.max(0) as u32,
                        user_id_hint: r.get(2)?,
                        retries: r.get::<_, i64>(3)?.max(0) as u32,
                        seq: r.get(4)?,
                    })
                })?;
                for r in rows {
                    queue.push(r?);
                }
                Ok(Some(LoadedCheckpoint { start_username: start, visited, queue, crawled_count, normalized: true }))
            } else {
                let visited: Vec<String> = serde_json::from_str(&visited_json).unwrap_or_default();
                let legacy: Vec<(String, u32)> = serde_json::from_str(&queue_json).unwrap_or_default();
                let queue = legacy
                    .into_iter()
                    .enumerate()
                    .map(|(idx, (username, depth))| FrontierEntry {
                        username,
                        depth,
                        user_id_hint: None,
                        retries: 0,
                        seq: idx as i64,
                    })
                    .collect();
                Ok(Some(LoadedCheckpoint { start_username: start, visited, queue, crawled_count, normalized: false }))
            }
        })
    }

    /// Convert any legacy JSON checkpoint in place into normalized tables.
    pub fn ensure_checkpoint_normalized(&self) -> Result<()> {
        let mut conn = self.conn.lock();
        normalize_legacy_conn(&mut conn)
    }

    /// Persist an ordered batch of frontier/visited mutations plus checkpoint
    /// metadata in one small transaction. Queue/visited counters are adjusted
    /// from the exact rows changed by the ops, and the caller's local crawl
    /// progress `crawled_delta` is added to the stored run counter atomically,
    /// so concurrent primary + cluster worker updates cannot overwrite each
    /// other with stale local counts.
    pub fn save_frontier_delta(&self, start_username: &str, ops: &[FrontierOp], crawled_delta: u64) -> Result<()> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        let existing = tx
            .query_row(
                "SELECT queue_count, visited_count FROM crawl_checkpoint WHERE id=1",
                [],
                |r| Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, Option<i64>>(1)?)),
            )
            .optional()?;
        let mut queue_count = existing
            .as_ref()
            .and_then(|(q, _)| *q)
            .unwrap_or(0)
            .max(0);
        let mut visited_count = existing
            .as_ref()
            .and_then(|(_, v)| *v)
            .unwrap_or(0)
            .max(0);
        {
            let mut del_frontier = tx.prepare("DELETE FROM crawl_frontier WHERE username_lower=?1")?;
            let mut ins_frontier = tx.prepare(
                "INSERT OR IGNORE INTO crawl_frontier
                 (username_lower, username, depth, user_id_hint, retries, seq)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            let mut ins_visited = tx.prepare("INSERT OR IGNORE INTO crawl_visited (username_lower) VALUES (?1)")?;
            let mut del_visited = tx.prepare("DELETE FROM crawl_visited WHERE username_lower=?1")?;
            for op in ops {
                match op {
                    FrontierOp::Remove(lower) => {
                        let changed = del_frontier.execute(params![lower])? as i64;
                        queue_count = (queue_count - changed).max(0);
                    }
                    FrontierOp::Add(e) => {
                        let changed = ins_frontier.execute(params![
                            e.username.to_lowercase(),
                            e.username,
                            e.depth as i64,
                            e.user_id_hint,
                            e.retries as i64,
                            e.seq
                        ])? as i64;
                        queue_count += changed;
                    }
                    FrontierOp::VisitedAdd(lower) => {
                        let changed = ins_visited.execute(params![lower])? as i64;
                        visited_count += changed;
                    }
                    FrontierOp::VisitedRemove(lower) => {
                        let changed = del_visited.execute(params![lower])? as i64;
                        visited_count = (visited_count - changed).max(0);
                    }
                }
            }
        }
        tx.execute(
            "INSERT INTO crawl_checkpoint
             (id, start_username, visited_json, queue_json, crawled_count, visited_count, queue_count, updated_at, format_version)
             VALUES (1, ?1, '', '', ?2, ?3, ?4, datetime('now'), 2)
             ON CONFLICT(id) DO UPDATE SET
               start_username=excluded.start_username,
               visited_json='',
               queue_json='',
               crawled_count=crawl_checkpoint.crawled_count + excluded.crawled_count,
               visited_count=excluded.visited_count,
               queue_count=excluded.queue_count,
               updated_at=datetime('now'),
               format_version=2",
            params![start_username, crawled_delta as i64, visited_count, queue_count],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn clear_checkpoint(&self) -> Result<()> {
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM crawl_checkpoint WHERE id=1", [])?;
        tx.execute("DELETE FROM crawl_frontier", [])?;
        tx.execute("DELETE FROM crawl_visited", [])?;
        tx.commit()?;
        Ok(())
    }

    pub fn clear_all(&self) -> Result<()> {
        let mut conn = self.conn.lock();
        drop_triggers(&conn)?;
        conn.execute_batch(
            "DELETE FROM follows;
             DELETE FROM users;
             DELETE FROM crawl_checkpoint;
             DELETE FROM crawl_frontier;
             DELETE FROM crawl_visited;
             DELETE FROM db_meta;
             INSERT INTO db_meta(key,value) VALUES ('users',0),('edges',0),('crawled',0);",
        )?;
        create_triggers(&conn)?;
        conn.execute_batch("VACUUM;")?;
        Ok(())
    }

    pub fn is_crawled(&self, username: &str) -> Result<bool> {
        self.with_read(|conn| {
            let v: Option<i64> = conn
                .query_row(
                    "SELECT crawled FROM users WHERE username=?1 COLLATE NOCASE",
                    params![username],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(v.unwrap_or(0) == 1)
        })
    }

    /// Whether a lowercase username is already recorded in the normalized
    /// visited set (used by the primary to skip entries a worker completed
    /// while they were still sitting in the primary's in-memory queue).
    pub fn is_visited_lower(&self, username_lower: &str) -> Result<bool> {
        self.with_read(|conn| {
            let v: Option<i64> = conn
                .query_row(
                    "SELECT 1 FROM crawl_visited WHERE username_lower=?1",
                    params![username_lower],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(v.is_some())
        })
    }

    /// All usernames currently marked fully crawled (lowercase), used to keep
    /// the skip_scanned check off the per-item SQL hot path.
    pub fn crawled_usernames(&self) -> Result<HashSet<String>> {
        self.with_read(|conn| {
            let mut out = HashSet::new();
            let mut stmt = conn.prepare("SELECT username FROM users WHERE crawled=1")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            for r in rows {
                out.insert(r?.to_lowercase());
            }
            Ok(out)
        })
    }

    pub fn get_known_user_id(&self, username: &str) -> Result<Option<String>> {
        self.with_read(|conn| {
            let v: Option<Option<String>> = conn
                .query_row(
                    "SELECT user_id FROM users WHERE username=?1 COLLATE NOCASE AND user_id IS NOT NULL AND user_id != ''",
                    params![username],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(v.flatten())
        })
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
            // Only write when a friend-card field actually changes or gives a
            // shallower depth. Avoids rewriting hundreds of thousands of
            // already-known frontier stubs on every batch.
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
                     updated_at=datetime('now')
                   WHERE
                     (excluded.user_id IS NOT NULL AND excluded.user_id != COALESCE(users.user_id, ''))
                     OR (excluded.display_name IS NOT NULL AND excluded.display_name != COALESCE(users.display_name, ''))
                     OR (excluded.total_xp > 0 AND excluded.total_xp != COALESCE(users.total_xp, 0))
                     OR (excluded.picture IS NOT NULL AND excluded.picture != COALESCE(users.picture, ''))
                     OR (users.discovered_depth IS NULL OR excluded.discovered_depth < users.discovered_depth)"#,
            )?;
            let mut insert_edge = tx.prepare(
                "INSERT OR IGNORE INTO follows (follower, following) VALUES (?1, ?2)",
            )?;

            let mut stubs: HashMap<String, StubData> = HashMap::new();
            let mut edges: Vec<EdgeRef> = Vec::new();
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
                    edges.push(EdgeRef::new(f.username.as_str(), profile.username.as_str()));
                    merge_stub(&mut stubs, f, next_depth);
                }
                for f in *following {
                    edges.push(EdgeRef::new(profile.username.as_str(), f.username.as_str()));
                    merge_stub(&mut stubs, f, next_depth);
                }
            }
            // Write new users in key order so both the username PK index and
            // the case-insensitive lookup index get sequential B-tree inserts.
            let mut stub_rows: Vec<(&StubData, String)> = stubs
                .values()
                .map(|s| (s, s.username.to_ascii_lowercase()))
                .collect();
            stub_rows.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.username.cmp(b.0.username)));
            for (stub, _) in stub_rows {
                upsert_stub.execute(params![
                    stub.username,
                    stub.user_id,
                    stub.display_name,
                    stub.total_xp,
                    stub.picture,
                    stub.depth,
                ])?;
            }
            // Sort edges by the clustered (follower, following) NOCASE primary
            // key. Sequential clustered inserts turn thousands of random
            // B-tree page reads/writes per batch into mostly sequential ones.
            edges.sort_by(|a, b| a.key.cmp(&b.key));
            let mut last_key: Option<&str> = None;
            for edge in &edges {
                if last_key == Some(edge.key.as_str()) {
                    continue;
                }
                last_key = Some(edge.key.as_str());
                insert_edge.execute(params![edge.follower, edge.following])?;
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
        conn.execute(
            r#"INSERT INTO users (username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, raw_json, crawled, discovered_depth, updated_at)
               VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, NULL, datetime('now'))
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
            ],
        )?;
        Ok(())
    }

    /// Update/insert profile metadata for multiple backfilled profiles in one
    /// transaction without marking any of them as fully crawled.
    pub fn update_user_profiles_only_batch(&self, profiles: &[Profile]) -> Result<()> {
        if profiles.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                r#"INSERT INTO users (username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, raw_json, crawled, discovered_depth, updated_at)
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0, NULL, datetime('now'))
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
            )?;
            for profile in profiles {
                let raw_json = profile_raw_json(profile);
                stmt.execute(params![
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
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn get_user_profile(&self, username: &str) -> Result<Option<Profile>> {
        self.with_read(|conn| {
            let row = conn.query_row(
                "SELECT username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, raw_json
                 FROM users WHERE username=?1 COLLATE NOCASE",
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
        })
    }

    pub fn get_friends(&self, username: &str) -> Result<(Vec<Friend>, Vec<Friend>)> {
        self.with_read(|conn| {
            let mut followers = Vec::new();
            let mut stmt = conn.prepare(
                "SELECT u.username, u.user_id, u.display_name, u.total_xp, u.picture
                 FROM follows f JOIN users u ON u.username=f.follower
                 WHERE f.following=?1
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
                 FROM follows f JOIN users u ON u.username=f.following
                 WHERE f.follower=?1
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
        })
    }

    pub fn get_cached_user_for_skip(&self, username: &str) -> Result<Option<CachedUser>> {
        self.with_read(|conn| {
            let row = conn.query_row(
                "SELECT username, user_id, streak, crawled, raw_json FROM users WHERE username=?1 COLLATE NOCASE",
                params![username],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?, r.get::<_, Option<String>>(4)?))
            ).optional()?;
            let Some((username, user_id, streak, crawled, raw_json)) = row else { return Ok(None); };
            if crawled != 1 { return Ok(None); }
            let mut followers = Vec::new();
            let mut stmt = conn.prepare("SELECT follower FROM follows WHERE following=?1")?;
            let rows = stmt.query_map(params![username], |r| r.get::<_, String>(0))?;
            for r in rows { followers.push(r?); }
            let mut following = Vec::new();
            let mut stmt = conn.prepare("SELECT following FROM follows WHERE follower=?1")?;
            let rows = stmt.query_map(params![username], |r| r.get::<_, String>(0))?;
            for r in rows { following.push(r?); }
            Ok(Some(CachedUser { username, user_id, streak, crawled: true, raw_json, followers, following }))
        })
    }

    /// Stream users in username order without materializing the whole table.
    pub fn for_each_export_user(
        &self,
        limit: Option<usize>,
        f: &mut dyn FnMut(&ExportUser) -> Result<()>,
    ) -> Result<()> {
        self.with_read(|conn| {
            // Full exports are sequential table scans on purpose: an
            // `ORDER BY username` forces ~1M random index->row lookups and is
            // 4-5x slower than scanning the table, with no benefit for a
            // streaming download. The limited HTML map still uses the index so
            // it can stop after the first N sorted usernames.
            let sql = match limit {
                Some(_) => "SELECT username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, crawled, discovered_depth FROM users ORDER BY username LIMIT ?1",
                None => "SELECT username, user_id, display_name, bio, total_xp, streak, learning_language, has_plus, picture, crawled, discovered_depth FROM users",
            };
            let mut stmt = conn.prepare(sql)?;
            let mut rows = if let Some(lim) = limit {
                stmt.query(params![lim as i64])?
            } else {
                stmt.query([])?
            };
            while let Some(r) = rows.next()? {
                let u = ExportUser {
                    username: r.get(0)?,
                    user_id: r.get(1)?,
                    display_name: r.get(2)?,
                    bio: r.get(3)?,
                    total_xp: r.get(4)?,
                    streak: r.get(5)?,
                    learning_language: r.get(6)?,
                    has_plus: r.get::<_, i64>(7)? != 0,
                    picture: r.get(8)?,
                    crawled: r.get::<_, i64>(9)? != 0,
                    discovered_depth: r.get(10)?,
                };
                f(&u)?;
            }
            Ok(())
        })
    }

    /// Stream follows edges in (follower, following) order.
    pub fn for_each_export_edge(
        &self,
        f: &mut dyn FnMut(&str, &str) -> Result<()>,
    ) -> Result<()> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare("SELECT follower, following FROM follows ORDER BY follower, following")?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                let s: String = r.get(0)?;
                let t: String = r.get(1)?;
                f(&s, &t)?;
            }
            Ok(())
        })
    }

    /// Emit follow edges whose both endpoints are in the given user subset
    /// (matched case-insensitively). Used by the limited HTML map export so it
    /// does not have to scan every edge in a multi-million-edge database.
    pub fn for_each_export_edge_within(
        &self,
        usernames: &[String],
        f: &mut dyn FnMut(&str, &str) -> Result<()>,
    ) -> Result<()> {
        let allowed: HashSet<String> = usernames.iter().map(|u| u.to_lowercase()).collect();
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT follower, following FROM follows WHERE following=?1",
            )?;
            for u in usernames {
                let low = u.to_lowercase();
                let rows = stmt.query_map(params![low], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?;
                for row in rows {
                    let (src, dst) = row?;
                    if allowed.contains(&src.to_lowercase()) {
                        f(&src, &dst)?;
                    }
                }
            }
            Ok(())
        })
    }

    pub fn all_users_for_export(&self) -> Result<Vec<HashMap<String, Value>>> {
        let mut out = Vec::new();
        self.for_each_export_user(None, &mut |u| {
            let mut m = HashMap::new();
            m.insert("username".into(), Value::String(u.username.clone()));
            m.insert("user_id".into(), u.user_id.clone().map(Value::String).unwrap_or(Value::Null));
            m.insert("display_name".into(), u.display_name.clone().map(Value::String).unwrap_or(Value::Null));
            m.insert("bio".into(), u.bio.clone().map(Value::String).unwrap_or(Value::Null));
            m.insert("total_xp".into(), Value::from(u.total_xp));
            m.insert("streak".into(), Value::from(u.streak));
            m.insert("learning_language".into(), u.learning_language.clone().map(Value::String).unwrap_or(Value::Null));
            m.insert("has_plus".into(), Value::from(u.has_plus));
            m.insert("picture".into(), u.picture.clone().map(Value::String).unwrap_or(Value::Null));
            m.insert("crawled".into(), Value::from(u.crawled));
            m.insert("discovered_depth".into(), u.discovered_depth.map(Value::from).unwrap_or(Value::Null));
            out.push(m);
            Ok(())
        })?;
        Ok(out)
    }

    pub fn all_edges_for_export(&self) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        self.for_each_export_edge(&mut |s, t| {
            out.push((s.to_string(), t.to_string()));
            Ok(())
        })?;
        Ok(out)
    }

    /// Frontier users that only have friend-card summary data (no full profile
    /// raw payload with courses/creation date) and should be backfilled.
    pub fn get_uninspected_users(&self) -> Result<Vec<String>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                // Full profile saves always write compact raw_json; stubs never
                // do. This runs only for an explicit backfill with the crawl
                // stopped, so a sequential scan is cheaper than maintaining a
                // multi-million-entry partial index on every crawl write.
                "SELECT username FROM users WHERE raw_json IS NULL OR raw_json = ''",
            )?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            Ok(out)
        })
    }

    pub fn uncrawled_users(&self, limit: usize) -> Result<Vec<String>> {
        self.with_read(|conn| {
            // Cluster fallback only (callers assign depth 0). Scan stops as soon
            // as enough uncrawled rows are found, avoiding an index over the
            // mostly-uncrawled users table.
            let mut stmt = conn.prepare("SELECT username FROM users WHERE crawled=0 LIMIT ?1")?;
            let rows = stmt.query_map(params![limit as i64], |r| r.get::<_, String>(0))?;
            let mut out = Vec::new();
            for r in rows { out.push(r?); }
            Ok(out)
        })
    }

    /// Read frontier rows for cluster leasing, in queue sequence order.
    /// Rows in `excluded` (lowercase usernames already leased), deeper than
    /// `max_depth`, or already fully crawled when `skip_scanned` is set are
    /// skipped while streaming the index, so leasing still works even when a
    /// large block of frontier entries is currently leased out.
    pub fn frontier_lease_candidates_filtered(
        &self,
        excluded: &HashSet<String>,
        max_depth: Option<u32>,
        skip_scanned: bool,
        limit: usize,
    ) -> Result<Vec<FrontierEntry>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT cf.username, cf.depth, cf.user_id_hint, cf.retries, cf.seq
                 FROM crawl_frontier cf
                 WHERE (?1 IS NULL OR cf.depth <= ?1)
                 ORDER BY cf.seq ASC",
            )?;
            let mut crawled_stmt = if skip_scanned {
                Some(conn.prepare(
                    "SELECT crawled FROM users WHERE username=?1 COLLATE NOCASE",
                )?)
            } else {
                None
            };
            let mut rows = stmt.query(params![max_depth.map(|d| d as i64)])?;
            let mut out = Vec::with_capacity(limit.min(256));
            while let Some(r) = rows.next()? {
                let entry = FrontierEntry {
                    username: r.get(0)?,
                    depth: r.get::<_, i64>(1)?.max(0) as u32,
                    user_id_hint: r.get(2)?,
                    retries: r.get::<_, i64>(3)?.max(0) as u32,
                    seq: r.get(4)?,
                };
                if excluded.contains(&entry.username.to_lowercase()) {
                    continue;
                }
                if let Some(cstmt) = crawled_stmt.as_mut() {
                    // Query each candidate separately: SQLite's planner prefers
                    // the low-cardinality `crawled` index for a correlated
                    // subquery and falls back to scanning all crawled users.
                    // Looking up by username uses the NOCASE users primary key.
                    let crawled: Option<i64> = cstmt
                        .query_row(params![entry.username], |row| row.get(0))
                        .optional()?;
                    if crawled.unwrap_or(0) == 1 {
                        continue;
                    }
                }
                out.push(entry);
                if out.len() >= limit {
                    break;
                }
            }
            Ok(out)
        })
    }

    /// Convenience wrapper without filters (used by tests and callers that
    /// just need the head of the frontier).
    pub fn frontier_lease_candidates(&self, limit: usize) -> Result<Vec<FrontierEntry>> {
        self.frontier_lease_candidates_filtered(&HashSet::new(), None, false, limit)
    }

    /// Load all pending frontier entries in queue order. Used by the primary
    /// scheduler to pick up work discovered by cluster workers (or entries
    /// whose leases expired) before deciding the crawl is complete.
    pub fn load_frontier_entries(&self) -> Result<Vec<FrontierEntry>> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT username, depth, user_id_hint, retries, seq
                 FROM crawl_frontier ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok(FrontierEntry {
                    username: r.get(0)?,
                    depth: r.get::<_, i64>(1)?.max(0) as u32,
                    user_id_hint: r.get(2)?,
                    retries: r.get::<_, i64>(3)?.max(0) as u32,
                    seq: r.get(4)?,
                })
            })?;
            let mut out = Vec::new();
            for r in rows {
                out.push(r?);
            }
            Ok(out)
        })
    }

    /// Merge results submitted by a cluster worker into the normalized frontier
    /// and update checkpoint counters in a single transaction.
    pub fn apply_worker_submit(
        &self,
        start_fallback: &str,
        remove_lower: &[String],
        visited_add: &[String],
        new_entries: &[(String, u32, Option<String>)],
        accepted: u64,
    ) -> Result<WorkerSubmitStats> {
        // Ensure a legacy JSON checkpoint is converted first (no-op otherwise).
        let mut conn = self.conn.lock();
        normalize_legacy_conn(&mut conn)?;
        let tx = conn.transaction()?;
        let existing = tx
            .query_row(
                "SELECT start_username, visited_count, queue_count, crawled_count
                 FROM crawl_checkpoint WHERE id=1",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<i64>>(1)?,
                        r.get::<_, Option<i64>>(2)?,
                        r.get::<_, u64>(3)?,
                    ))
                },
            )
            .optional()?;
        let (existing_start, mut visited_count, mut queue_count, mut crawled_count) = match existing {
            Some((s, v, q, c)) => (s, v.unwrap_or(0).max(0) as usize, q.unwrap_or(0).max(0) as usize, c),
            None => {
                let v: i64 = tx.query_row("SELECT COUNT(*) FROM crawl_visited", [], |r| r.get(0))?;
                let q: i64 = tx.query_row("SELECT COUNT(*) FROM crawl_frontier", [], |r| r.get(0))?;
                (String::new(), v.max(0) as usize, q.max(0) as usize, 0)
            }
        };
        let start = if existing_start.trim().is_empty() { start_fallback.to_string() } else { existing_start };

        let mut removed_total = 0usize;
        let mut added_total = 0usize;
        let mut visited_added_total = 0usize;
        {
            let mut del_frontier = tx.prepare("DELETE FROM crawl_frontier WHERE username_lower=?1")?;
            let mut ins_visited = tx.prepare("INSERT OR IGNORE INTO crawl_visited (username_lower) VALUES (?1)")?;
            let mut ins_frontier = tx.prepare(
                "INSERT OR IGNORE INTO crawl_frontier
                 (username_lower, username, depth, user_id_hint, retries, seq)
                 SELECT ?1, ?2, ?3, ?4, 0, ?5
                 WHERE NOT EXISTS (SELECT 1 FROM crawl_visited WHERE username_lower=?1)",
            )?;
            for lower in remove_lower {
                removed_total += del_frontier.execute(params![lower])?;
            }
            for lower in visited_add {
                visited_added_total += ins_visited.execute(params![lower])?;
            }
            let max_seq: i64 = tx.query_row("SELECT COALESCE(MAX(seq), -1) FROM crawl_frontier", [], |r| r.get(0))?;
            let mut next_seq = max_seq + 1;
            for (username, depth, hint) in new_entries {
                let lower = username.to_lowercase();
                let changed = ins_frontier.execute(params![lower, username, *depth as i64, hint, next_seq])?;
                if changed > 0 {
                    added_total += changed;
                    next_seq += 1;
                }
            }
        }
        queue_count = queue_count.saturating_sub(removed_total).saturating_add(added_total);
        visited_count = visited_count.saturating_add(visited_added_total);
        crawled_count = crawled_count.saturating_add(accepted);
        tx.execute(
            "INSERT INTO crawl_checkpoint
             (id, start_username, visited_json, queue_json, crawled_count, visited_count, queue_count, updated_at, format_version)
             VALUES (1, ?1, '', '', ?2, ?3, ?4, datetime('now'), 2)
             ON CONFLICT(id) DO UPDATE SET
               start_username=excluded.start_username,
               visited_json='',
               queue_json='',
               crawled_count=excluded.crawled_count,
               visited_count=excluded.visited_count,
               queue_count=excluded.queue_count,
               updated_at=datetime('now'),
               format_version=2",
            params![start, crawled_count as i64, visited_count as i64, queue_count as i64],
        )?;
        tx.commit()?;
        Ok(WorkerSubmitStats { queue_count, visited_count, crawled_count })
    }
}

fn merge_stub<'a>(stubs: &mut HashMap<String, StubData<'a>>, f: &'a Friend, depth: i64) {
    let lower = f.username.to_lowercase();
    let xp = f.total_xp.unwrap_or(0);
    if let Some(entry) = stubs.get_mut(&lower) {
        if entry.user_id.is_none() && f.user_id.is_some() {
            entry.user_id = f.user_id.as_deref();
        }
        if entry.display_name.is_none() && f.display_name.is_some() {
            entry.display_name = f.display_name.as_deref();
        }
        if xp > entry.total_xp {
            entry.total_xp = xp;
        }
        if entry.picture.is_none() && f.picture.is_some() {
            entry.picture = f.picture.as_deref();
        }
        if depth < entry.depth {
            entry.depth = depth;
        }
    } else {
        stubs.insert(
            lower,
            StubData {
                username: &f.username,
                user_id: f.user_id.as_deref(),
                display_name: f.display_name.as_deref(),
                total_xp: xp,
                picture: f.picture.as_deref(),
                depth,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_ID: AtomicU64 = AtomicU64::new(1);

    fn temp_db_path(tag: &str) -> PathBuf {
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("duo_db_test_{}_{}_{}.sqlite", tag, std::process::id(), id))
    }

    fn profile(username: &str, uid: Option<&str>, xp: i64) -> Profile {
        Profile {
            username: username.into(),
            user_id: uid.map(|s| s.to_string()),
            display_name: Some(format!("Display {}", username)),
            bio: Some("bio & <test>".into()),
            total_xp: xp,
            streak: 7,
            learning_language: Some("es".into()),
            has_plus: false,
            picture: None,
            courses: vec![],
            raw: json!({"id": uid, "username": username, "creationDate": 1}),
        }
    }

    fn friend(username: &str, uid: &str) -> Friend {
        Friend {
            username: username.into(),
            user_id: Some(uid.into()),
            display_name: None,
            total_xp: Some(10),
            has_subscription: None,
            picture: None,
        }
    }

    #[test]
    fn normalized_checkpoint_round_trip() {
        let db = Db::open(Path::new(":memory:")).unwrap();
        let add = FrontierEntry {
            username: "Alice".into(),
            depth: 2,
            user_id_hint: Some("9".into()),
            retries: 0,
            seq: 7,
        };
        db.save_frontier_delta(
            "root",
            &[FrontierOp::Add(add), FrontierOp::VisitedAdd("root".into())],
            0,
        )
        .unwrap();
        let cp = db.load_crawl_checkpoint().unwrap().unwrap();
        assert!(cp.normalized);
        assert_eq!(cp.start_username, "root");
        assert_eq!(cp.visited, vec!["root".to_string()]);
        assert_eq!(cp.queue.len(), 1);
        assert_eq!(cp.queue[0].username, "Alice");
        assert_eq!(cp.queue[0].user_id_hint.as_deref(), Some("9"));
        assert_eq!(cp.queue[0].seq, 7);

        // Ordered mutation: remove frontier item, toggle visited state.
        db.save_frontier_delta(
            "root",
            &[
                FrontierOp::Remove("alice".into()),
                FrontierOp::VisitedAdd("alice".into()),
                FrontierOp::VisitedRemove("alice".into()),
                FrontierOp::VisitedAdd("bob".into()),
            ],
            4,
        )
        .unwrap();
        let cp = db.load_crawl_checkpoint().unwrap().unwrap();
        assert!(cp.queue.is_empty());
        let mut visited = cp.visited.clone();
        visited.sort();
        assert_eq!(visited, vec!["bob".to_string(), "root".to_string()]);
        assert_eq!(cp.crawled_count, 4);
        // A subsequent flush adds local progress instead of overwriting it.
        db.save_frontier_delta("root", &[], 2).unwrap();
        assert_eq!(db.load_crawl_checkpoint().unwrap().unwrap().crawled_count, 6);
        let info = db.get_checkpoint().unwrap();
        assert!(info.exists);
        assert_eq!(info.visited_count, 2);
        assert_eq!(info.queue_count, 0);
    }

    #[test]
    fn legacy_checkpoint_migrates_to_normalized_tables() {
        let db = Db::open(Path::new(":memory:")).unwrap();
        {
            let conn = db.conn.lock();
            conn.execute(
                "INSERT INTO crawl_checkpoint
                 (id, start_username, visited_json, queue_json, crawled_count, visited_count, queue_count, format_version)
                 VALUES (1, 'seed', '[\"Seed\"]', '[[\"A\",1],[\"B\",2]]', 5, 1, 2, 0)",
                [],
            )
            .unwrap();
        }
        let legacy = db.load_crawl_checkpoint().unwrap().unwrap();
        assert!(!legacy.normalized);
        assert_eq!(legacy.queue.len(), 2);
        assert_eq!(legacy.queue[1].username, "B");
        assert_eq!(legacy.queue[1].depth, 2);

        db.ensure_checkpoint_normalized().unwrap();
        let cp = db.load_crawl_checkpoint().unwrap().unwrap();
        assert!(cp.normalized);
        assert_eq!(cp.visited, vec!["seed".to_string()]);
        assert_eq!(cp.queue.len(), 2);
        assert_eq!(cp.queue[0].username, "A");
        assert_eq!(cp.queue[0].seq, 0);
        assert_eq!(cp.queue[1].seq, 1);
        // Calling again is a no-op and does not duplicate rows.
        db.ensure_checkpoint_normalized().unwrap();
        assert_eq!(db.load_crawl_checkpoint().unwrap().unwrap().queue.len(), 2);
        {
            let conn = db.conn.lock();
            let (version, vj, qj): (i64, String, String) = conn
                .query_row(
                    "SELECT format_version, visited_json, queue_json FROM crawl_checkpoint WHERE id=1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            assert_eq!(version, 2);
            assert!(vj.is_empty() && qj.is_empty());
        }
    }

    #[test]
    fn legacy_follows_migrates_to_nocase_clustered_table() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE follows (
                follower TEXT NOT NULL,
                following TEXT NOT NULL,
                PRIMARY KEY (follower, following)
            );
            CREATE TABLE db_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
            INSERT INTO db_meta(key, value) VALUES ('edges', 3);
            INSERT INTO follows VALUES ('Alice', 'Bob'), ('alice', 'BOB'), ('Bob', 'Carol');
            "#,
        )
        .unwrap();
        assert!(follows_needs_migration(&conn).unwrap());
        migrate_follows_nocase(&mut conn).unwrap();
        assert!(!follows_needs_migration(&conn).unwrap());
        let edges: i64 = conn.query_row("SELECT COUNT(*) FROM follows", [], |r| r.get(0)).unwrap();
        assert_eq!(edges, 2);
        let meta: i64 = conn
            .query_row("SELECT value FROM db_meta WHERE key='edges'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(meta, 2);
        let follower: String = conn
            .query_row("SELECT follower FROM follows WHERE following='bob'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(follower.to_lowercase(), "alice");
        let mut stmt = conn.prepare("SELECT following FROM follows WHERE follower='ALICE'").unwrap();
        let following: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(following.len(), 1);

        let db = Db::open(Path::new(":memory:")).unwrap();
        let fresh_sql: String = db
            .conn
            .lock()
            .query_row("SELECT sql FROM sqlite_master WHERE name='follows'", [], |r| r.get(0))
            .unwrap();
        assert!(fresh_sql.to_ascii_uppercase().contains("WITHOUT ROWID"));
        assert!(fresh_sql.to_ascii_uppercase().contains("COLLATE NOCASE"));
    }

    #[test]
    fn legacy_users_migrates_to_nocase_primary_key() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE users (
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
            ) WITHOUT ROWID;
            CREATE TABLE db_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
            INSERT INTO db_meta (key, value) VALUES ('users', 3), ('edges', 0), ('crawled', 2);
            INSERT INTO users (username, user_id, total_xp, crawled, raw_json)
            VALUES ('Alice', '1', 10, 1, '{}'), ('Bob', '2', 20, 0, NULL),
                   ('alice', '9', 999, 0, NULL), ('ALICE', '8', 5000, 1, NULL);
            "#,
        )
        .unwrap();
        assert!(users_needs_nocase_migration(&conn).unwrap());
        migrate_users_nocase(&mut conn).unwrap();
        assert!(!users_needs_nocase_migration(&conn).unwrap());
        let sql: String = conn
            .query_row("SELECT sql FROM sqlite_master WHERE name='users'", [], |r| r.get(0))
            .unwrap();
        assert!(sql.to_ascii_uppercase().contains("COLLATE NOCASE"));
        assert!(!sql.to_ascii_uppercase().contains("WITHOUT ROWID"));
        let uid: String = conn
            .query_row("SELECT user_id FROM users WHERE username='alice' COLLATE NOCASE", [], |r| r.get(0))
            .unwrap();
        assert_eq!(uid, "1");
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 2);
        // Prefer the crawled profile with raw_json over stub duplicates.
        let (uid, crawled): (String, i64) = conn
            .query_row("SELECT user_id, crawled FROM users WHERE username='alice'", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!((uid.as_str(), crawled), ("1", 1));
        let meta: Vec<(String, i64)> = {
            let mut stmt = conn.prepare("SELECT key, value FROM db_meta ORDER BY key").unwrap();
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
            rows.map(|r| r.unwrap()).collect()
        };
        assert_eq!(meta, vec![("crawled".into(), 1), ("edges".into(), 0), ("users".into(), 2)]);
    }

    #[test]
    fn legacy_page_size_database_compacts_to_1k_pages() {
        let path = temp_db_path("compact");
        for ext in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", path.display(), ext));
        }
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                r#"
                PRAGMA page_size=4096;
                CREATE TABLE users (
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
                ) WITHOUT ROWID;
                CREATE TABLE follows (
                    follower TEXT NOT NULL,
                    following TEXT NOT NULL,
                    PRIMARY KEY (follower, following)
                );
                CREATE TABLE db_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
                INSERT INTO users (username, user_id, display_name, total_xp, crawled, raw_json)
                VALUES ('Alice', '1', 'Alice A', 100, 1, '{}'), ('Bob', '2', 'Bob B', 50, 0, NULL),
                       ('alice', '9', 'Alice Stub', 5000, 0, NULL);
                INSERT INTO follows VALUES ('bob', 'alice');
                INSERT INTO db_meta VALUES ('users', 3), ('edges', 1), ('crawled', 2);
                PRAGMA user_version=2;
                "#,
            )
            .unwrap();
        }
        assert!(database_needs_rebuild(&path).unwrap());
        let db = Db::open(&path).unwrap();
        let page_size: i64 = db.conn.lock().query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
        assert_eq!(page_size, 1024);
        let s = db.stats().unwrap();
        assert_eq!((s.users, s.edges, s.crawled), (2, 1, 1));
        assert_eq!(db.get_known_user_id("ALICE").unwrap().as_deref(), Some("1"));
        let user_count: i64 = db.conn.lock().query_row("SELECT COUNT(*) FROM users", [], |r| r.get(0)).unwrap();
        assert_eq!(user_count, 2);
        let sql: String = db
            .conn
            .lock()
            .query_row("SELECT sql FROM sqlite_master WHERE name='users'", [], |r| r.get(0))
            .unwrap();
        assert!(sql.to_ascii_uppercase().contains("COLLATE NOCASE"));
        assert!(!sql.to_ascii_uppercase().contains("WITHOUT ROWID"));
        let f = db.get_friends("Alice").unwrap();
        assert_eq!(f.0.len(), 1);
        assert_eq!(f.0[0].username, "Bob");
        drop(db);
        assert!(!database_needs_rebuild(&path).unwrap());
        for ext in ["", "-wal", "-shm", ".compact.tmp"] {
            let _ = std::fs::remove_file(format!("{}{}", path.display(), ext));
        }
    }

    #[test]
    fn fresh_database_uses_target_page_size_and_without_rowid_users_rebuild() {
        let fresh = temp_db_path("fresh");
        for ext in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", fresh.display(), ext));
        }
        {
            let db = Db::open(&fresh).unwrap();
            let page_size: i64 = db.conn.lock().query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
            assert_eq!(page_size, TARGET_PAGE_SIZE);
        }
        for ext in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", fresh.display(), ext));
        }

        let path = temp_db_path("rebuild_rowid");
        for ext in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{}", path.display(), ext));
        }
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(
                r#"
                PRAGMA page_size=1024;
                CREATE TABLE users (
                    username TEXT PRIMARY KEY COLLATE NOCASE,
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
                ) WITHOUT ROWID;
                CREATE TABLE follows (
                    follower TEXT NOT NULL COLLATE NOCASE,
                    following TEXT NOT NULL COLLATE NOCASE,
                    PRIMARY KEY (follower, following)
                ) WITHOUT ROWID;
                CREATE TABLE db_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
                INSERT INTO users (username, user_id, total_xp, crawled) VALUES ('Alice', '1', 10, 1);
                INSERT INTO db_meta VALUES ('users', 1), ('edges', 0), ('crawled', 1);
                PRAGMA user_version=2;
                "#,
            )
            .unwrap();
        }
        assert!(database_needs_rebuild(&path).unwrap());
        let db = Db::open(&path).unwrap();
        let sql: String = db
            .conn
            .lock()
            .query_row("SELECT sql FROM sqlite_master WHERE name='users'", [], |r| r.get(0))
            .unwrap();
        assert!(sql.to_ascii_uppercase().contains("COLLATE NOCASE"));
        assert!(!sql.to_ascii_uppercase().contains("WITHOUT ROWID"));
        assert_eq!(db.stats().unwrap().users, 1);
        drop(db);
        assert!(!database_needs_rebuild(&path).unwrap());
        for ext in ["", "-wal", "-shm", ".compact.tmp"] {
            let _ = std::fs::remove_file(format!("{}{}", path.display(), ext));
        }
    }

    #[test]
    fn legacy_frontier_and_visited_migrate_to_compact_tables() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE crawl_frontier (
                username_lower TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                depth INTEGER NOT NULL,
                user_id_hint TEXT,
                retries INTEGER NOT NULL DEFAULT 0,
                seq INTEGER NOT NULL
            ) WITHOUT ROWID;
            CREATE INDEX idx_frontier_seq ON crawl_frontier(seq);
            CREATE TABLE crawl_visited (username_lower TEXT NOT NULL);
            INSERT INTO crawl_frontier VALUES ('alice', 'Alice', 1, '1', 0, 0);
            INSERT INTO crawl_visited VALUES ('seed'), ('seed'), ('alice');
            "#,
        )
        .unwrap();
        assert!(frontier_needs_migration(&conn).unwrap());
        assert!(visited_needs_migration(&conn).unwrap());
        migrate_frontier_and_visited(&mut conn).unwrap();
        assert!(!frontier_needs_migration(&conn).unwrap());
        assert!(!visited_needs_migration(&conn).unwrap());
        let sql: String = conn
            .query_row("SELECT sql FROM sqlite_master WHERE name='crawl_frontier'", [], |r| r.get(0))
            .unwrap();
        assert!(sql.contains("seq INTEGER PRIMARY KEY"));
        let seq: i64 = conn
            .query_row("SELECT seq FROM crawl_frontier WHERE username_lower='alice'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(seq, 0);
        let visited: i64 = conn.query_row("SELECT COUNT(*) FROM crawl_visited", [], |r| r.get(0)).unwrap();
        assert_eq!(visited, 2);
    }

    #[test]
    fn stats_triggers_track_profile_and_edge_saves() {
        let db = Db::open(Path::new(":memory:")).unwrap();
        let p = profile("alice", Some("1"), 100);
        let followers = vec![friend("bob", "2"), friend("bob", "2")];
        let following = vec![friend("carol", "3")];
        db.save_crawl_batch_refs_with_flags(&[(&p, &followers, &following, 1, true)]).unwrap();
        let s = db.stats().unwrap();
        assert_eq!((s.users, s.edges, s.crawled), (3, 2, 1));

        // A duplicate edge and unchanged stub must not inflate counts.
        db.save_crawl_batch_refs_with_flags(&[(&p, &followers, &following, 1, true)]).unwrap();
        let s = db.stats().unwrap();
        assert_eq!((s.users, s.edges, s.crawled), (3, 2, 1));

        // Incomplete crawl keeps existing crawled flag, new profile stays 0.
        let p2 = profile("dave", Some("4"), 10);
        db.save_crawl_batch_refs_with_flags(&[(&p, &[], &[], 0, false), (&p2, &[], &[], 0, false)]).unwrap();
        let s = db.stats().unwrap();
        assert_eq!((s.users, s.crawled), (4, 1));

        // Metadata-only backfill never marks crawled.
        db.update_user_profile_only(&p2).unwrap();
        assert_eq!(db.stats().unwrap().crawled, 1);
        assert_eq!(db.get_known_user_id("bob").unwrap().as_deref(), Some("2"));

        db.clear_all().unwrap();
        let s = db.stats().unwrap();
        assert_eq!((s.users, s.edges, s.crawled), (0, 0, 0));
    }

    #[test]
    fn worker_submit_applies_incremental_frontier_delta() {
        let db = Db::open(Path::new(":memory:")).unwrap();
        db.save_frontier_delta(
            "root",
            &[
                FrontierOp::Add(FrontierEntry { username: "alice".into(), depth: 1, user_id_hint: None, retries: 0, seq: 0 }),
                FrontierOp::Add(FrontierEntry { username: "root".into(), depth: 0, user_id_hint: None, retries: 0, seq: 1 }),
            ],
            0,
        )
        .unwrap();
        let stats = db
            .apply_worker_submit(
                "root",
                &["alice".into(), "root".into()],
                &["alice".into(), "root".into()],
                &[
                    ("bob".into(), 2, Some("22".into())),
                    ("alice".into(), 2, None),
                    ("bob".into(), 2, Some("22".into())),
                ],
                2,
            )
            .unwrap();
        assert_eq!(stats.queue_count, 1);
        assert_eq!(stats.visited_count, 2);
        assert_eq!(stats.crawled_count, 2);
        db.save_frontier_delta("root", &[], 3).unwrap();
        assert_eq!(db.load_crawl_checkpoint().unwrap().unwrap().crawled_count, 5);
        let cp = db.load_crawl_checkpoint().unwrap().unwrap();
        assert!(cp.normalized);
        assert_eq!(cp.queue.len(), 1);
        assert_eq!(cp.queue[0].username, "bob");
        assert_eq!(cp.queue[0].user_id_hint.as_deref(), Some("22"));
        assert_eq!(cp.visited.len(), 2);
        let candidates = db.frontier_lease_candidates(10).unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].username, "bob");
    }

    #[test]
    fn lease_candidates_skip_leased_and_respect_filters() {
        let db = Db::open(Path::new(":memory:")).unwrap();
        let mk = |name: &str, depth: u32, seq: i64| FrontierEntry {
            username: name.into(), depth, user_id_hint: None, retries: 0, seq,
        };
        db.save_frontier_delta(
            "root",
            &[
                FrontierOp::Add(mk("a", 1, 0)),
                FrontierOp::Add(mk("b", 4, 1)),
                FrontierOp::Add(mk("c", 2, 2)),
                FrontierOp::Add(mk("d", 1, 3)),
            ],
            0,
        )
        .unwrap();
        let mut excluded = HashSet::new();
        excluded.insert("a".to_string());
        excluded.insert("c".to_string());
        let got = db.frontier_lease_candidates_filtered(&excluded, Some(2), false, 10).unwrap();
        let names: Vec<&str> = got.iter().map(|e| e.username.as_str()).collect();
        assert_eq!(names, vec!["d"], "deep and leased rows filtered");

        // With max_depth covering everything, b and d remain.
        let got = db.frontier_lease_candidates_filtered(&excluded, Some(8), false, 10).unwrap();
        let names: Vec<&str> = got.iter().map(|e| e.username.as_str()).collect();
        assert_eq!(names, vec!["b", "d"]);
    }

    #[test]
    fn export_streams_and_gephi_snapshot_see_all_rows() {
        let path = temp_db_path("export");
        let _ = std::fs::remove_file(&path);
        {
            let db = Db::open(&path).unwrap();
            let p = profile("zed", Some("1"), 100);
            let followers = vec![friend("amy", "2")];
            let following = vec![friend("bob", "3")];
            db.save_crawl_batch_refs_with_flags(&[(&p, &followers, &following, 0, true)]).unwrap();

            let mut csv_buf = Vec::new();
            crate::export::write_csv(&db, &mut csv_buf).unwrap();
            let csv = String::from_utf8(csv_buf).unwrap();
            assert!(csv.starts_with("source,target\n"));
            assert!(csv.contains("amy,zed"));
            assert!(csv.contains("zed,bob"));

            let mut json_buf = Vec::new();
            crate::export::write_json(&db, &mut json_buf).unwrap();
            let v: Value = serde_json::from_slice(&json_buf).unwrap();
            assert_eq!(v["users"].as_array().unwrap().len(), 3);
            assert_eq!(v["edges"].as_array().unwrap().len(), 2);

            let mut html_buf = Vec::new();
            crate::export::write_html_map(&db, 100, &mut html_buf).unwrap();
            let html = String::from_utf8(html_buf).unwrap();
            assert!(html.contains("Duolingo Follower Map"));
            assert!(html.contains("amy"));

            let mut gephi_buf = Vec::new();
            crate::gephi::write_stream(&db, "zed", &mut gephi_buf).unwrap();
            let text = String::from_utf8(gephi_buf).unwrap();
            let lines: Vec<&str> = text.lines().filter(|l| !l.is_empty()).collect();
            assert_eq!(lines.len(), 5); // 3 nodes + 2 edges
            let events: Vec<Value> = lines.iter().map(|l| serde_json::from_str(l).unwrap()).collect();
            assert!(events.iter().any(|e| e.get("an").is_some()));
            assert!(events.iter().any(|e| e.get("ae").is_some()));
        }
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
    }
}
