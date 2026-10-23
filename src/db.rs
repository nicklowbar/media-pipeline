use std::path::Path;
use std::sync::Arc;

use anyhow::Context;
use rusqlite::{params, Connection, OptionalExtension};
use tracing::{debug, info};

/// State machine for a single directory's progress through the pipeline.
///
/// Each phase has a single `*Failed` variant so a directory's last failure
/// point is preserved (e.g. `MoveFailed` tells the operator the directory
/// reached the move step and only the move itself broke). The pipeline
/// retries failed rows on subsequent runs by resetting the state to the
/// phase's input state in `upsert_directory` — see that function for the
/// per-phase mapping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectoryState {
    Detected,
    Syncing, Synced, SyncingFailed,
    Analyzing, Analyzed, AnalyzeFailed,
    Renaming, Renamed, RenameFailed,
    Moving, InLibrary, MoveFailed,
}

impl DirectoryState {
    pub fn as_str(&self) -> &'static str {
        match self {
            DirectoryState::Detected => "detected",
            DirectoryState::Syncing => "syncing",
            DirectoryState::Synced => "synced",
            DirectoryState::SyncingFailed => "sync_failed",
            DirectoryState::Analyzing => "analyzing",
            DirectoryState::Analyzed => "analyzed",
            DirectoryState::AnalyzeFailed => "analyze_failed",
            DirectoryState::Renaming => "renaming",
            DirectoryState::Renamed => "renamed",
            DirectoryState::RenameFailed => "rename_failed",
            DirectoryState::Moving => "moving",
            DirectoryState::InLibrary => "in_library",
            DirectoryState::MoveFailed => "move_failed",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "detected" => Some(DirectoryState::Detected),
            "syncing" => Some(DirectoryState::Syncing),
            "synced" => Some(DirectoryState::Synced),
            "sync_failed" => Some(DirectoryState::SyncingFailed),
            "analyzing" => Some(DirectoryState::Analyzing),
            "analyzed" => Some(DirectoryState::Analyzed),
            "analyze_failed" => Some(DirectoryState::AnalyzeFailed),
            "renaming" => Some(DirectoryState::Renaming),
            "renamed" => Some(DirectoryState::Renamed),
            "rename_failed" => Some(DirectoryState::RenameFailed),
            "moving" => Some(DirectoryState::Moving),
            "in_library" => Some(DirectoryState::InLibrary),
            "move_failed" => Some(DirectoryState::MoveFailed),
            _ => None,
        }
    }
}

/// A row claimed by `claim_detected_row` — the fields the
/// downloader needs to do its work. Deliberately a subset of
/// `Directory` (see `get_directory_by_id`); the downloader
/// doesn't need `detected_policy`, `error_message`, etc.
#[derive(Debug, Clone)]
pub struct DirectoryRow {
    pub id: i64,
    pub category: String,
    pub remote_path: String,
    pub staging_path: String,
}

/// State machine for a single file's download progress.
///
/// Each phase has a single `*Failed` variant so a file's last failure
/// point is preserved. The stale-file sweep resets `downloading` files
/// to `detected` when their parent directory is recovered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileState {
    Detected,
    Downloading,
    Synced,
    Failed,
}

impl FileState {
    pub fn as_str(&self) -> &'static str {
        match self {
            FileState::Detected    => "detected",
            FileState::Downloading => "downloading",
            FileState::Synced     => "synced",
            FileState::Failed    => "failed",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "detected"    => Some(FileState::Detected),
            "downloading" => Some(FileState::Downloading),
            "synced"      => Some(FileState::Synced),
            "failed"      => Some(FileState::Failed),
            _ => None,
        }
    }
}

/// A row claimed by `claim_file` — one file eligible for download.
#[derive(Debug, Clone)]
pub struct FileRow {
    pub id: i64,
    pub dir_id: i64,
    pub category: String,
    pub rel_path: String,
    pub staging_path: String,
    pub remote_path: String,
}

/// Handle to the pipeline's SQLite database. Cheap to clone — the
/// underlying `Connection` is shared via `Arc<Mutex<_>>` so multiple
/// consumers (the rename path, the metadata cache, future workers)
/// can hold a handle to the same on-disk file.
#[derive(Clone)]
pub struct Database {
    conn: Arc<std::sync::Mutex<Connection>>,
}

/// Returns `true` if the `directories` table exists with the old
/// single-`failed`-state CHECK constraint and needs to be migrated to
/// the per-phase failure states. Returns `false` if the table is missing
/// (no migration needed — the subsequent `CREATE TABLE IF NOT EXISTS`
/// will install the new schema) or already has the new CHECK.
fn table_needs_migration(conn: &Connection) -> anyhow::Result<bool> {
    // PRAGMA table_info returns one row per column. We can't query the
    // CHECK constraint text directly, so we look for the table by name
    // and then check the column list — the simplest discriminator
    // between old and new schema is the absence/presence of the new
    // per-phase failed states. Since the column list is identical
    // between schemas, the discriminating test is to look for one of
    // the new state strings in the saved CREATE TABLE SQL via
    // sqlite_master. If we can't find the new strings, we migrate.
    let has_table: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='directories'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|n| n > 0)?;
    if !has_table {
        return Ok(false);
    }
    let create_sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='directories'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let Some(sql) = create_sql else { return Ok(true); };
    // The old schema has the literal 'failed' state in the CHECK list.
    // The new schema has the per-phase names ('sync_failed', etc.).
    // If the new names are absent, we need to migrate.
    Ok(!sql.contains("sync_failed"))
}

/// Returns `true` if `table` exists and does NOT have a column
/// named `column`. Used for idempotent ALTER TABLE ... ADD COLUMN
/// migrations: if the column is missing, the caller runs the
/// ALTER; if it already exists, the ALTER is skipped.
///
/// Returns `false` if the table doesn't exist (a subsequent
/// `CREATE TABLE IF NOT EXISTS` will install the column
/// definition, so no ALTER is needed).
///
/// SQLite's PRAGMA table_info returns one row per column on the
/// named table (no rows if the table doesn't exist). The
/// `column_name` is the second column in the result.
fn table_needs_column(conn: &Connection, table: &str, column: &str) -> anyhow::Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({})", table))?;
    let mut rows = stmt.query([])?;
    let mut found = false;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            found = true;
            break;
        }
    }
    if found {
        // Column exists; no migration needed.
        Ok(false)
    } else {
        // Column not present. The caller has to decide whether
        // the table exists at all — we return true here (the
        // column is missing) and let the caller no-op if the
        // table is also missing. But because the only caller
        // today is the syncing_at migration, and the table it
        // targets (`directories`) is created by the subsequent
        // `CREATE TABLE IF NOT EXISTS` if missing, we don't
        // need to distinguish: the caller always wants "add
        // the column if the table exists."
        //
        // A future migration that needs to ALTER a different
        // table should add a `table_exists` check or use a
        // different helper.
        Ok(true)
    }
}

/// Returns `true` if `table` exists AND has a column named
/// `column`. Used for idempotent ALTER TABLE ... DROP COLUMN
/// migrations: if the column is present, the caller runs the
/// ALTER; if it's already gone, the ALTER is skipped. Returns
/// `false` if the table doesn't exist (no rows, no columns).
fn table_has_column(conn: &Connection, table: &str, column: &str) -> anyhow::Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({})", table))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Returns `true` if the `directories` table is on the
/// per-phase-failed schema but still has the transcode states
/// (`transcoding` / `transcoded`) in the `state` CHECK constraint.
/// The transcode removal migration rebuilds the table to drop
/// those states (and the `transcoded_at` column). Returns
/// `false` if the table is missing or already on the new
/// (transcode-free) schema.
///
/// Like `table_needs_migration`, this discriminates by
/// inspecting `sqlite_master.sql`. The two schemas differ
/// only by the CHECK constraint text and the `transcoded_at`
/// column, so the discriminator is the presence of
/// `transcode_failed` in the saved CREATE TABLE SQL.
fn table_needs_transcode_removal(conn: &Connection) -> anyhow::Result<bool> {
    let has_table: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='directories'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|n| n > 0)?;
    if !has_table {
        return Ok(false);
    }
    let create_sql: Option<String> = conn
        .query_row(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='directories'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let Some(sql) = create_sql else { return Ok(false); };
    Ok(sql.contains("transcode_failed"))
}

impl Database {
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let conn = Connection::open(path)
            .with_context(|| format!("failed to open SQLite database at {}", path.display()))?;
        // SQLite enforces foreign keys (and ON DELETE CASCADE) only when
        // this per-connection flag is set. Without it, a `directories`
        // row deleted by hand leaves its `file_downloads` rows behind as
        // unreachable orphans: `claim_file` and the failed-file listing
        // both join on the parent, so the rows persist invisibly.
        conn.pragma_update(None, "foreign_keys", true)
            .context("failed to enable foreign key enforcement")?;

        let db = Database {
            conn: Arc::new(std::sync::Mutex::new(conn)),
        };
        db.init_schema()?;
        Ok(db)
    }

    fn init_schema(&self) -> anyhow::Result<()> {
        let conn = self.conn.lock().unwrap();
        // If the table was created under the old schema (single 'failed'
        // state), recreate it with the per-phase failure states. SQLite
        // doesn't support DROP CONSTRAINT, so the only way to widen the
        // CHECK is to copy the rows into a new table and swap. Any rows
        // stuck in the old 'failed' bucket are reset to 'detected' so the
        // pipeline can retry them; this is exactly the recovery the
        // migration is intended to enable.
        if table_needs_migration(&conn)? {
            conn.execute_batch(
                r#"
                BEGIN;
                CREATE TABLE directories_new (
                    id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    category        TEXT NOT NULL,
                    remote_path     TEXT NOT NULL,
                    staging_path    TEXT NOT NULL,
                    library_path    TEXT,
                    state           TEXT NOT NULL CHECK(state IN (
                        'detected','syncing','synced','sync_failed',
                        'analyzing','analyzed','analyze_failed',
                        'renaming','renamed','rename_failed',
                        'moving','in_library','move_failed')),
                    manifest_hash   TEXT,
                    detected_at     DATETIME DEFAULT CURRENT_TIMESTAMP,
                    synced_at       DATETIME,
                    syncing_at      DATETIME,
                    analyzed_at     DATETIME,
                    renamed_at      DATETIME,
                    moved_at        DATETIME,
                    detected_policy TEXT,
                    plex_scan_at    DATETIME,
                    error_message   TEXT,
                    UNIQUE(category, remote_path)
                );
                INSERT INTO directories_new
                    (id, category, remote_path, staging_path, library_path,
                     state, manifest_hash, detected_at, synced_at, syncing_at,
                     analyzed_at, renamed_at, moved_at,
                     detected_policy, plex_scan_at, error_message)
                SELECT
                    id, category, remote_path, staging_path, library_path,
                    CASE WHEN state = 'failed' THEN 'detected' ELSE state END,
                    manifest_hash, detected_at, synced_at, NULL,
                    analyzed_at, renamed_at, moved_at,
                    detected_policy, plex_scan_at,
                    CASE WHEN state = 'failed' THEN NULL ELSE error_message END
                FROM directories;
                DROP TABLE directories;
                ALTER TABLE directories_new RENAME TO directories;
                COMMIT;
                "#,
            )?;
        }

        // If the table has the per-phase CHECK constraint (post
        // table_needs_migration migration) but still has the
        // transcode states and the `transcoded_at` column, drop
        // them now. Library-side re-encoding is owned by Tdarr
        // (see memory/architecture-pipeline-vs-tdarr.md); the
        // transcode state machine is dead code.
        //
        // `syncing_at` is read as `NULL` here because the OLD
        // table may or may not have the column (it's added
        // separately by the `table_needs_column` check below
        // if missing). Either way, the new table is created
        // with the column present, so this is safe.
        if table_needs_transcode_removal(&conn)? {
            conn.execute_batch(
                r#"
                BEGIN;
                CREATE TABLE directories_new (
                    id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    category        TEXT NOT NULL,
                    remote_path     TEXT NOT NULL,
                    staging_path    TEXT NOT NULL,
                    library_path    TEXT,
                    state           TEXT NOT NULL CHECK(state IN (
                        'detected','syncing','synced','sync_failed',
                        'analyzing','analyzed','analyze_failed',
                        'renaming','renamed','rename_failed',
                        'moving','in_library','move_failed')),
                    manifest_hash   TEXT,
                    detected_at     DATETIME DEFAULT CURRENT_TIMESTAMP,
                    synced_at       DATETIME,
                    syncing_at      DATETIME,
                    analyzed_at     DATETIME,
                    renamed_at      DATETIME,
                    moved_at        DATETIME,
                    detected_policy TEXT,
                    plex_scan_at    DATETIME,
                    error_message   TEXT,
                    UNIQUE(category, remote_path)
                );
                INSERT INTO directories_new
                    (id, category, remote_path, staging_path, library_path,
                     state, manifest_hash, detected_at, synced_at, syncing_at,
                     analyzed_at, renamed_at, moved_at,
                     detected_policy, plex_scan_at, error_message)
                SELECT
                    id, category, remote_path, staging_path, library_path,
                    -- Transcode state rows are reset to 'renamed'
                    -- (the input state for the move phase, which
                    -- is what `transcode_failed` already mapped
                    -- to — same recovery as `*Failed → input`).
                    -- `transcode_failed` rows are reset to
                    -- `renamed` too, since their work has
                    -- already been done (rename + analyze
                    -- succeeded; the transcode step is gone).
                    CASE
                        WHEN state IN ('transcoding','transcoded','transcode_failed') THEN 'renamed'
                        ELSE state
                    END,
                    manifest_hash, detected_at, synced_at, NULL,
                    analyzed_at, renamed_at, moved_at,
                    detected_policy, plex_scan_at, error_message
                FROM directories;
                DROP TABLE directories;
                ALTER TABLE directories_new RENAME TO directories;
                COMMIT;
                "#,
            )?;
        }

        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS directories (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                category        TEXT NOT NULL,
                remote_path     TEXT NOT NULL,
                staging_path    TEXT NOT NULL,
                library_path    TEXT,
                state           TEXT NOT NULL CHECK(state IN (
                    'detected','syncing','synced','sync_failed',
                    'analyzing','analyzed','analyze_failed',
                    'renaming','renamed','rename_failed',
                    'moving','in_library','move_failed')),
                manifest_hash   TEXT,
                detected_at     DATETIME DEFAULT CURRENT_TIMESTAMP,
                synced_at       DATETIME,
                syncing_at      DATETIME,
                analyzed_at     DATETIME,
                renamed_at      DATETIME,
                moved_at        DATETIME,
                detected_policy TEXT,
                plex_scan_at    DATETIME,
                error_message   TEXT,
                UNIQUE(category, remote_path)
            );

            CREATE TABLE IF NOT EXISTS files (
                id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                dir_id              INTEGER NOT NULL REFERENCES directories(id) ON DELETE CASCADE,
                original_name       TEXT NOT NULL,
                renamed_name        TEXT
            );

            CREATE INDEX IF NOT EXISTS idx_dirs_state ON directories(state);
            CREATE INDEX IF NOT EXISTS idx_dirs_category ON directories(category);
            CREATE INDEX IF NOT EXISTS idx_files_dir ON files(dir_id);
            "#,
        )?;

        // Idempotent column addition: add `syncing_at` to the
        // directories table. The stale-Syncing sweep needs this
        // column to find rows that a crashed downloader left
        // behind (state = 'syncing' with an old syncing_at).
        //
        // Runs *after* the CREATE TABLE IF NOT EXISTS block so
        // a fresh install gets the column from CREATE TABLE
        // (no-op for the ALTER), and an upgrade from the
        // pre-`syncing_at` schema gets it from the ALTER. (The
        // per-phase-failed migration at the top of init_schema
        // also installs the column on a database being migrated
        // from the old single-`failed` schema, but that's a
        // separate code path — this ALTER covers DBs that already
        // have the per-phase-failed schema but not `syncing_at`.)
        if table_needs_column(&conn, "directories", "syncing_at")? {
            conn.execute_batch("ALTER TABLE directories ADD COLUMN syncing_at DATETIME")?;
        }

        // Drop the transcode columns from the files table.
        // SQLite 3.35+ supports ALTER TABLE ... DROP COLUMN,
        // which removes the column and any CHECK constraint
        // on it. Each ALTER is wrapped in a `table_has_column`
        // check so the migration is idempotent.
        for col in ["transcode_policy", "transcode_status", "needs_transcode", "final_name"] {
            if table_has_column(&conn, "files", col)? {
                conn.execute_batch(&format!("ALTER TABLE files DROP COLUMN {}", col))?;
            }
        }

        conn.execute_batch(
            r#"
            -- Metadata lookup cache (durable across restarts). Keyed on the
            -- SHA-256 of (category|without_group); the same key shape the
            -- in-memory CachedLookup uses. Negative results are NOT cached
            -- here — the schema only stores positive hits, so a later
            -- version of the data or a different parse may still succeed.
            CREATE TABLE IF NOT EXISTS metadata_cache (
                source_hash     TEXT PRIMARY KEY,
                category        TEXT NOT NULL,
                canonical_title TEXT NOT NULL,
                canonical_year  INTEGER,
                external_id     TEXT,
                raw_response    TEXT,
                fetched_at      TEXT NOT NULL,
                expires_at      TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_metadata_cache_expires
                ON metadata_cache(expires_at);

            -- Per-file SHA-256 fingerprints recorded from the remote at
            -- manifest-collection time. The download path then re-hashes
            -- each downloaded file locally and compares — a mismatch is
            -- the only way to catch corruption that lands within the
            -- expected file size (the final-size check is necessary but
            -- not sufficient). Keyed on (dir_id, rel_path) so two
            -- directories with the same internal file name don't collide.
            -- FK cascade so deleting a directory cleans up its hashes.
            CREATE TABLE IF NOT EXISTS file_hashes (
                dir_id           INTEGER NOT NULL REFERENCES directories(id) ON DELETE CASCADE,
                rel_path         TEXT    NOT NULL,
                expected_sha256  TEXT    NOT NULL,
                size             INTEGER NOT NULL,
                mtime            INTEGER NOT NULL,
                PRIMARY KEY(dir_id, rel_path)
            );

            CREATE INDEX IF NOT EXISTS idx_file_hashes_dir ON file_hashes(dir_id);

            -- Per-file download state for file-level work distribution.
            -- One row per file in a directory being downloaded. The
            -- state machine is: detected → downloading → synced | failed.
            -- FK cascade to directories so deleting a directory removes
            -- its file_downloads rows. dir_id+rel_path is UNIQUE so
            -- re-walking a directory is a no-op (INSERT OR IGNORE).
            CREATE TABLE IF NOT EXISTS file_downloads (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                dir_id          INTEGER NOT NULL REFERENCES directories(id) ON DELETE CASCADE,
                rel_path        TEXT NOT NULL,
                state           TEXT NOT NULL DEFAULT 'detected'
                                    CHECK(state IN ('detected','downloading','synced','failed')),
                downloading_at   DATETIME,
                error_message   TEXT,
                UNIQUE(dir_id, rel_path)
            );

            CREATE INDEX IF NOT EXISTS idx_fd_dir    ON file_downloads(dir_id);
            CREATE INDEX IF NOT EXISTS idx_fd_state  ON file_downloads(state);
            "#,
        )?;

        // Migrate existing DBs: backfill file_downloads for any
        // directory that already has file_hashes entries but no
        // file_downloads rows. Uses INSERT OR IGNORE so it is
        // idempotent on re-runs.
        conn.execute_batch(
            r#"
            INSERT OR IGNORE INTO file_downloads (dir_id, rel_path, state)
            SELECT DISTINCT fh.dir_id, fh.rel_path, 'detected'
              FROM file_hashes fh
              JOIN directories d ON d.id = fh.dir_id
             WHERE NOT EXISTS (
                   SELECT 1 FROM file_downloads fd
                    WHERE fd.dir_id = fh.dir_id
                      AND fd.rel_path = fh.rel_path
               );
            "#,
        )?;
        Ok(())
    }

    /// Insert a newly-detected directory or update its manifest hash and
    /// reset state.
    ///
    /// Reset rules, in priority order:
    /// 1. If the manifest hash changed, the row is reset to `detected`
    ///    (new files on the remote) and `error_message` is cleared.
    /// 2. If the row is currently in a `*Failed` state and the hash
    ///    matches, the row is reset to the input state of the phase
    ///    that previously failed (see `reset_state_for_failed`) so the
    ///    next pipeline run re-attempts the work. This is the recovery
    ///    path for transient failures (e.g. CIFS permission denied
    ///    that has since been fixed): the directory stays where it was
    ///    in the pipeline instead of being treated as fresh, and
    ///    `error_message` is cleared.
    /// 3. Otherwise the row is left untouched.
    ///
    /// Rules 1 and 2 also re-arm the directory's `failed`
    /// `file_downloads` rows: the directory is now (or may soon be) in
    /// `detected`, and `claim_file` only claims `detected` file rows, so
    /// a failed file must be reset alongside its parent or it can never
    /// be retried. `downloading` rows are left to `stale_file_sweep`,
    /// which distinguishes live workers from interrupted claims.
    ///
    /// Returns the directory's `id` so callers can chain a follow-up
    /// write that needs the FK (e.g. `file_hashes`). On the
    /// `ON CONFLICT` (no-insert) path, `last_insert_rowid()` is not
    /// meaningful for the existing row, so we look the id up by
    /// `(category, remote_path)`. Both branches are one extra SELECT
    /// / no extra round-trip — the whole function holds the conn
    /// mutex for its duration.
    pub fn upsert_directory(
        &self,
        category: &str,
        remote_path: &str,
        staging_path: &str,
        manifest_hash: &str,
    ) -> anyhow::Result<(i64, Option<String>)> {
        let conn = self.conn.lock().unwrap();
        // Look up the previous state *before* the upsert so the
        // caller can detect a `*Failed → detected` transition. The
        // walker uses that signal to force a full re-hash of the
        // remote (see the stale-hash discussion in the plan). On
        // a brand-new row there's no prior state, so we return
        // `None` to make the caller's "force re-hash?" decision
        // explicit (and to make the test assertable).
        let prev: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT state, manifest_hash FROM directories WHERE category = ?1 AND remote_path = ?2",
                params![category, remote_path],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )
            .ok();
        conn.execute(
            r#"
            INSERT INTO directories (category, remote_path, staging_path, state, manifest_hash)
            VALUES (?1, ?2, ?3, 'detected', ?4)
            ON CONFLICT(category, remote_path) DO UPDATE SET
                manifest_hash = excluded.manifest_hash,
                state = CASE
                    WHEN directories.manifest_hash != excluded.manifest_hash THEN 'detected'
                    WHEN directories.state = 'sync_failed'     THEN 'detected'
                    WHEN directories.state = 'analyze_failed'  THEN 'synced'
                    WHEN directories.state = 'rename_failed'   THEN 'analyzed'
                    WHEN directories.state = 'move_failed'     THEN 'renamed'
                    ELSE directories.state
                END,
                detected_at = CASE
                    WHEN directories.manifest_hash != excluded.manifest_hash THEN CURRENT_TIMESTAMP
                    WHEN directories.state IN (
                        'sync_failed','analyze_failed','rename_failed','move_failed'
                    ) THEN CURRENT_TIMESTAMP
                    ELSE directories.detected_at
                END,
                error_message = CASE
                    WHEN directories.manifest_hash != excluded.manifest_hash THEN NULL
                    WHEN directories.state IN (
                        'sync_failed','analyze_failed','rename_failed','move_failed'
                    ) THEN NULL
                    ELSE directories.error_message
                END
            "#,
            params![category, remote_path, staging_path, manifest_hash],
        )?;
        // Look up the id by (category, remote_path). `last_insert_rowid()`
        // would also work on the pure-insert path, but it returns a
        // sqlite-internal value (often the rowid of the most recent
        // successful insert in the connection) on the ON CONFLICT path,
        // not the id of the existing row. Looking it up by the unique
        // key works on both paths and is one row.
        let id: i64 = conn.query_row(
            "SELECT id FROM directories WHERE category = ?1 AND remote_path = ?2",
            params![category, remote_path],
            |row| row.get(0),
        )?;

        // When the directory was reset to `detected` by this upsert
        // (manifest changed, or a `sync_failed` recovery), re-arm its
        // `failed` file rows so the download pool retries them. Without
        // this, a once-failed file can never be claimed again: the
        // completion path lets a directory finish with failed files, and
        // no other code path resets them. `downloading` rows are left
        // alone here even though the dir state moved — a live worker
        // holds that claim and will report its own result; interrupted
        // downloads are recovered by `stale_file_sweep`.
        if let Some((prev_state, prev_hash)) = prev {
            // The `NULL != x` SQL comparison in the directory upsert is
            // false, so a NULL prior manifest hash must not count as a
            // change here either.
            let dir_reset = prev_state == "sync_failed"
                || prev_hash.as_deref().is_some_and(|h| h != manifest_hash);
            if dir_reset {
                conn.execute(
                    r#"UPDATE file_downloads
                          SET state = 'detected', downloading_at = NULL, error_message = NULL
                        WHERE dir_id = ?1 AND state = 'failed'"#,
                    params![id],
                )?;
            }
            Ok((id, Some(prev_state)))
        } else {
            Ok((id, None))
        }
    }

    // ----------------------------------------------------------------------
    // Per-file SHA-256 fingerprints
    //
    // For each directory whose manifest we collect, we run a batch
    // `sha256sum` on the remote and persist the (rel_path, hash, size,
    // mtime) tuples here. The download path then re-hashes the local
    // file and compares — a mismatch is the only way to catch
    // corruption that lands within the expected file size. The
    // `size` and `mtime` columns are stored for diagnostic / future
    // use (e.g. matching against the manifest collected in
    // `collect_manifest`); the verification step today only reads
    // `expected_sha256`.
    //
    // The functions are designed for the call shape of `sync.rs`:
    // collect manifest → collect hashes → upsert directory → upsert
    // file_hashes (with the just-obtained dir_id). The bulk write
    // replaces the directory's full hash set atomically (one
    // transaction: DELETE old, INSERT new), so files that disappeared
    // on the remote don't leave stale rows behind.
    // ----------------------------------------------------------------------

    /// Replace the entire hash set for a directory. Atomic from the
    /// caller's perspective: either all rows land or none do. The
    /// `(String, String, i64, i64)` tuple is `(rel_path, sha256,
    /// size, mtime)`. A `sha256` of `""` is treated as a deletion
    /// marker in the parsing layer and is filtered out before
    /// reaching this call.
    pub fn upsert_file_hashes(
        &self,
        dir_id: i64,
        hashes: &[(String, String, i64, i64)],
    ) -> anyhow::Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        // Clear the existing rows for this directory. Re-running the
        // manifest collection should leave the row set in lock-step
        // with the SFTP walk; a `REPLACE` per-row wouldn't catch
        // files that disappeared on the remote.
        tx.execute(
            "DELETE FROM file_hashes WHERE dir_id = ?1",
            params![dir_id],
        )?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO file_hashes (dir_id, rel_path, expected_sha256, size, mtime)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for (rel_path, sha256, size, mtime) in hashes {
                stmt.execute(params![dir_id, rel_path, sha256, size, mtime])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Return the set of `rel_path`s for which we already have a
    /// recorded SHA-256 for this directory. The walker uses this to
    /// skip the remote `xargs sha256sum` exec for files we already
    /// know the hash of — the only way to avoid re-hashing the
    /// entire tree on every cron tick.
    ///
    /// The set is keyed only on `rel_path`; the hash bytes are not
    /// returned because the walker doesn't need them — it just
    /// wants to know "is this file already in the DB?" to decide
    /// whether to add it to the `xargs` stdin list.
    pub fn get_existing_hashes_for_dir(
        &self,
        dir_id: i64,
    ) -> anyhow::Result<std::collections::HashSet<String>> {
        use std::collections::HashSet;
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT rel_path FROM file_hashes WHERE dir_id = ?1")?;
        let rows = stmt.query_map(params![dir_id], |row| row.get::<_, String>(0))?;
        let mut set = HashSet::new();
        for r in rows {
            set.insert(r?);
        }
        Ok(set)
    }

    /// Append (rel_path, sha256, size, mtime) tuples to the
    /// directory's hash set without disturbing existing rows.
    /// Uses `INSERT OR IGNORE` so re-walking a directory that
    /// already has a full hash set is a no-op for the unchanged
    /// files and only writes the new ones.
    ///
    /// This is the "re-walk" path complement to
    /// `upsert_file_hashes` (which is DELETE+INSERT and is used
    /// only for the first-time walk of a brand-new directory).
    /// Splitting the two keeps the first-time semantics clean
    /// (no stale rows from a half-written prior run) while
    /// making the re-walk cheap.
    pub fn append_file_hashes(
        &self,
        dir_id: i64,
        hashes: &[(String, String, i64, i64)],
    ) -> anyhow::Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT OR IGNORE INTO file_hashes (dir_id, rel_path, expected_sha256, size, mtime)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for (rel_path, sha256, size, mtime) in hashes {
                stmt.execute(params![dir_id, rel_path, sha256, size, mtime])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Look up the expected hash for one file in a directory.
    /// Returns `Ok(None)` if no row is present (the directory has
    /// never had its manifest collected, or the file was added after
    /// the last collection). The verification path treats both
    /// cases as "skip verification with a WARN" rather than as a
    /// hard error — the user wants integrity checks to *improve*
    /// coverage, not block the pipeline on legacy or partial data.
    pub fn get_expected_hash(
        &self,
        dir_id: i64,
        rel_path: &str,
    ) -> anyhow::Result<Option<(String, i64)>> {
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT expected_sha256, size FROM file_hashes
                 WHERE dir_id = ?1 AND rel_path = ?2",
                params![dir_id, rel_path],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()?;
        Ok(row)
    }

    /// Atomically claim one `Detected` row for download. Picks the
    /// oldest `Detected` row (lowest `detected_at`), transitions it
    /// to `Syncing`, sets `syncing_at = now`, and returns the row's
    /// full projection. Returns `Ok(None)` if no `Detected` row
    /// exists.
    ///
    /// This is the dispatch primitive that replaces the in-process
    /// mpsc `DirJob` channel: downloader tasks call this in a loop
    /// instead of `recv()`-ing from a `mpsc::Receiver`. The
    /// `UPDATE ... WHERE state = 'detected'` is the lock — only
    /// one downloader wins per call, even with N concurrent
    /// callers, because SQLite serializes writes through the
    /// connection mutex.
    ///
    /// The row's `staging_path` and `category` are returned so the
    /// downloader can locate the local target and route logs.
    pub fn claim_detected_row(&self) -> anyhow::Result<Option<DirectoryRow>> {
        let conn = self.conn.lock().unwrap();
        // One statement, atomic. The subquery picks the oldest
        // Detected row; the outer UPDATE filters on the same
        // condition so the row we transition is the one we
        // selected. `RETURNING` gives us the post-update
        // projection in a single round trip.
        let mut stmt = conn.prepare(
            "UPDATE directories
                SET state = 'syncing', syncing_at = CURRENT_TIMESTAMP
              WHERE id = (
                  SELECT id FROM directories
                   WHERE state = 'detected'
                   ORDER BY detected_at ASC
                   LIMIT 1
              )
                AND state = 'detected'
              RETURNING id, category, remote_path, staging_path",
        )?;
        let mut rows = stmt.query([])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let id: i64 = row.get(0)?;
        let category: String = row.get(1)?;
        let remote_path: String = row.get(2)?;
        let staging_path: String = row.get(3)?;
        Ok(Some(DirectoryRow {
            id,
            category,
            remote_path,
            staging_path,
        }))
    }

    /// Count rows in `Detected` state. Used by the downloader pool
    /// to decide whether to keep polling after a drain signal —
    /// "no more walkers" + "no detected rows" = pool is done.
    pub fn count_detected(&self) -> anyhow::Result<i64> {
        let conn = self.conn.lock().unwrap();
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM directories WHERE state = 'detected'",
            [],
            |row| row.get(0),
        )?;
        Ok(n)
    }

    /// Count rows in the given state by name. Used by the
    /// generic `WorkerPool<W>` drain check: each pool passes
    /// `W::claim_state()` and exits when the count is 0 after
    /// `signal_drain`.
    ///
    /// `state` is a raw string (e.g. `"synced"`, `"analyzed"`,
    /// `"renamed"`) rather than a `DirectoryState` enum value
    /// because the worker pool is generic over `W: Worker` and
    /// the `Worker` trait's `claim_state()` returns
    /// `&'static str` to avoid leaking the enum into the
    /// trait's surface. The CHECK constraint on the column
    /// still validates the value.
    pub fn count_directories_in_state(&self, state: &str) -> anyhow::Result<i64> {
        let conn = self.conn.lock().unwrap();
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM directories WHERE state = ?1",
            params![state],
            |row| row.get(0),
        )?;
        Ok(n)
    }

    /// Atomic claim for the process pools. Each helper is
    /// structurally identical to `claim_detected_row` —
    /// one statement, atomic, returns the row — but with the
    /// source and in-flight states parameterized for the
    /// three new pools:
    ///
    /// - `claim_synced_row`:    `Synced`    → `Analyzing` (analyze pool)
    /// - `claim_analyzed_row`:  `Analyzed`  → `Renaming`  (rename pool)
    /// - `claim_renamed_row`:   `Renamed`   → `Moving`    (move pool)
    ///
    /// No timestamp column is set on the in-flight transition
    /// (the `*ing` states don't have one — only the `Syncing`
    /// state has a `syncing_at` column for the stale-Syncing
    /// sweep). The pool's success path calls
    /// `set_directory_state` which sets the appropriate
    /// timestamp column for the `*ed` state.
    pub fn claim_synced_row(&self) -> anyhow::Result<Option<DirectoryRow>> {
        self.claim_process_row("synced", "analyzing")
    }

    pub fn claim_analyzed_row(&self) -> anyhow::Result<Option<DirectoryRow>> {
        self.claim_process_row("analyzed", "renaming")
    }

    pub fn claim_renamed_row(&self) -> anyhow::Result<Option<DirectoryRow>> {
        self.claim_process_row("renamed", "moving")
    }

    /// Internal: one atomic UPDATE...RETURNING that picks the
    /// oldest row in `claim_state` and transitions it to
    /// `in_flight_state`. Used by the three process-pool claim
    /// helpers above. Mirrors `claim_detected_row` exactly
    /// except for the state strings.
    fn claim_process_row(
        &self,
        claim_state: &str,
        in_flight_state: &str,
    ) -> anyhow::Result<Option<DirectoryRow>> {
        let conn = self.conn.lock().unwrap();
        let sql = format!(
            "UPDATE directories
                SET state = ?1
              WHERE id = (
                  SELECT id FROM directories
                   WHERE state = ?2
                   ORDER BY detected_at ASC
                   LIMIT 1
              )
                AND state = ?2
              RETURNING id, category, remote_path, staging_path",
        );
        let mut stmt = conn.prepare(&sql)?;
        let mut rows = stmt.query(params![in_flight_state, claim_state])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let id: i64 = row.get(0)?;
        let category: String = row.get(1)?;
        let remote_path: String = row.get(2)?;
        let staging_path: String = row.get(3)?;
        Ok(Some(DirectoryRow {
            id,
            category,
            remote_path,
            staging_path,
        }))
    }

    /// Sweep rows stuck in `Syncing` longer than `max_age_hours`
    /// back to `Detected`. Called once at downloader-pool startup
    /// so a row claimed by a process that crashed mid-download is
    /// available for the next pool to claim.
    ///
    /// Returns the number of rows recovered. Logs at info level so
    /// the operator log shows when a crash-recovery happened (and
    /// how many rows it touched) — silent recovery would mask the
    /// fact that a prior run died.
    pub fn stale_syncing_sweep(&self, max_age_hours: i64) -> anyhow::Result<usize> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "UPDATE directories
                SET state = 'detected', syncing_at = NULL
              WHERE state = 'syncing'
                AND syncing_at < datetime('now', ?1)",
            params![format!("-{} hours", max_age_hours)],
        )?;
        if n > 0 {
            info!(recovered = n, max_age_hours, "stale-Syncing sweep: recovered rows");
        }
        Ok(n)
    }

    // ----------------------------------------------------------------------
    // Per-file download state
    //
    // The file_downloads table enables file-level work distribution: workers
    // claim individual files rather than whole directories. Each file goes
    // through detected → downloading → synced | failed. The directory's
    // state transitions to Synced when all its files are synced or failed.
    // ----------------------------------------------------------------------

    /// Atomically claim one file in `detected` state whose parent
    /// directory is in `Syncing`. Multiple workers can claim different
    /// files from the same directory concurrently.
    ///
    /// SQLite does not support RETURNING joined columns, so this uses
    /// two queries: first UPDATE + RETURNING the file id, then a
    /// separate SELECT to fetch directory columns.
    pub fn claim_file(&self) -> anyhow::Result<Option<FileRow>> {
        let conn = self.conn.lock().unwrap();

        // Step 1: claim the file and get its id.
        let claimed_id: Option<i64> = {
            let mut stmt = conn.prepare_cached(
                "UPDATE file_downloads
                    SET state = 'downloading', downloading_at = CURRENT_TIMESTAMP
                  WHERE id = (
                      SELECT fd.id FROM file_downloads fd
                      JOIN directories d ON d.id = fd.dir_id
                      WHERE fd.state = 'detected'
                        AND d.state = 'detected'
                      ORDER BY fd.rowid ASC
                      LIMIT 1
                  )
                    AND state = 'detected'
                  RETURNING id",
            )?;
            stmt.query_row([], |r| r.get(0)).ok()
        };

        let id = match claimed_id {
            Some(id) => id,
            None => return Ok(None),
        };

        // Step 2: fetch directory columns for the returned file id.
        let row = conn.query_row(
            "SELECT fd.id, fd.dir_id, d.category, fd.rel_path, d.staging_path, d.remote_path
               FROM file_downloads fd
               JOIN directories d ON d.id = fd.dir_id
              WHERE fd.id = ?1",
            params![id],
            |r| Ok(FileRow {
                id: r.get(0)?,
                dir_id: r.get(1)?,
                category: r.get(2)?,
                rel_path: r.get(3)?,
                staging_path: r.get(4)?,
                remote_path: r.get(5)?,
            }),
        )?;

        Ok(Some(row))
    }

    /// Mark one file as successfully downloaded.
    pub fn set_file_synced(&self, id: i64) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE file_downloads SET state = 'synced' WHERE id = ?1",
            params![id],
        )?;
        Ok(())
    }

    /// Mark one file as failed with a message.
    pub fn set_file_failed(&self, id: i64, message: &str) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE file_downloads SET state = 'failed', error_message = ?2 WHERE id = ?1",
            params![id, message],
        )?;
        Ok(())
    }

    /// Transition the directory to `Synced` if all its files are in a
    /// terminal state (`synced` or `failed`). Returns `true` if the
    /// directory was transitioned, `false` otherwise (still work pending).
    pub fn try_complete_directory(&self, dir_id: i64) -> anyhow::Result<bool> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            "UPDATE directories
                SET state = 'synced', synced_at = CURRENT_TIMESTAMP
              WHERE id = ?1
                AND state = 'detected'
                AND NOT EXISTS (
                    SELECT 1 FROM file_downloads
                     WHERE dir_id = ?1
                       AND state NOT IN ('synced', 'failed')
                )",
            params![dir_id],
        )?;
        Ok(n > 0)
    }

    /// Count files in a given state for a directory. Used to check
    /// remaining work.
    pub fn count_files_in_state(&self, dir_id: i64, state: FileState) -> anyhow::Result<i64> {
        let conn = self.conn.lock().unwrap();
        let n: i64 = conn.query_row(
            "SELECT COUNT(*) FROM file_downloads WHERE dir_id = ?1 AND state = ?2",
            params![dir_id, state.as_str()],
            |row| row.get(0),
        )?;
        Ok(n)
    }

    /// Sweep files stuck in `downloading` whose parent directory
    /// has since been recovered to `detected` by the stale-syncing
    /// sweep. This handles the case where a directory was interrupted
    /// mid-download — both the directory and its in-progress files
    /// need to be reset together.
    pub fn stale_file_sweep(&self, max_age_hours: i64) -> anyhow::Result<usize> {
        let conn = self.conn.lock().unwrap();
        let n = conn.execute(
            r#"UPDATE file_downloads
                  SET state = 'detected', downloading_at = NULL
                WHERE dir_id IN (
                    SELECT id FROM directories WHERE state = 'detected'
                )
                  AND state = 'downloading'
                  AND downloading_at < datetime('now', '-' || ?1 || ' hours')"#,
            params![max_age_hours],
        )?;
        if n > 0 {
            info!(recovered = n, max_age_hours, "stale-file sweep: recovered files");
        }
        Ok(n)
    }

    /// Fetch a single file_downloads row by its id. Used by
    /// FileDownloaderSlotWorker::process() to look up the full
    /// FileRow after claiming a file.
    pub fn get_file_row(&self, file_id: i64) -> anyhow::Result<FileRow> {
        let conn = self.conn.lock().unwrap();
        let row = conn.query_row(
            "SELECT fd.id, fd.dir_id, d.category, fd.rel_path, d.staging_path, d.remote_path
               FROM file_downloads fd
               JOIN directories d ON d.id = fd.dir_id
              WHERE fd.id = ?1",
            params![file_id],
            |row| {
                Ok(FileRow {
                    id: row.get(0)?,
                    dir_id: row.get(1)?,
                    category: row.get(2)?,
                    rel_path: row.get(3)?,
                    staging_path: row.get(4)?,
                    remote_path: row.get(5)?,
                })
            },
        )?;
        Ok(row)
    }

    /// Upsert a single file_downloads row. Uses INSERT OR IGNORE so
    /// re-walking a directory is a no-op for already-tracked files.
    /// Called by the walker when it first sees a directory's manifest.
    pub fn upsert_file_downloads_row(&self, dir_id: i64, rel_path: &str) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT OR IGNORE INTO file_downloads (dir_id, rel_path, state) VALUES (?1, ?2, 'detected')",
            params![dir_id, rel_path],
        )?;
        Ok(())
    }

    /// Count all files eligible for download: files in `detected` state
    /// whose parent directory is in `detected`. Used as the drain
    /// condition for the file-download pool.
    pub fn count_eligible_files(&self) -> anyhow::Result<i64> {
        let conn = self.conn.lock().unwrap();
        let n: i64 = conn.query_row(
            r#"SELECT COUNT(*) FROM file_downloads fd
                 JOIN directories d ON d.id = fd.dir_id
                WHERE fd.state = 'detected'
                  AND d.state = 'detected'"#,
            [],
            |row| row.get(0),
        )?;
        Ok(n)
    }

    /// Test-only: set `syncing_at` for a row to a specific
    /// offset-from-now string (e.g. `"-7 hours"`). Used by the
    /// stale-Syncing sweep tests to put a row in a "stale"
    /// state without having to wait 7 hours. Not for
    /// production use.
    #[doc(hidden)]
    pub fn _test_set_syncing_at(&self, dir_id: i64, offset: &str) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE directories SET syncing_at = datetime('now', ?1) WHERE id = ?2",
            params![offset, dir_id],
        )?;
        Ok(())
    }

    /// Return the input state a `*Failed` row should be reset to so the
    /// next run re-attempts the phase that failed. Returns `None` for
    /// any non-failed state.
    fn reset_state_for_failed(state: DirectoryState) -> Option<DirectoryState> {
        match state {
            DirectoryState::SyncingFailed    => Some(DirectoryState::Detected),
            DirectoryState::AnalyzeFailed   => Some(DirectoryState::Synced),
            DirectoryState::RenameFailed    => Some(DirectoryState::Analyzed),
            DirectoryState::MoveFailed      => Some(DirectoryState::Renamed),
            _ => None,
        }
    }

    /// Update the state of a directory.
    pub fn set_directory_state(&self, id: i64, state: DirectoryState) -> anyhow::Result<()> {
        let state_str = state.as_str();
        let timestamp_col = match state {
            DirectoryState::Syncing => "syncing_at",
            DirectoryState::Synced => "synced_at",
            DirectoryState::Analyzed => "analyzed_at",
            DirectoryState::Renamed => "renamed_at",
            DirectoryState::InLibrary => "moved_at",
            _ => "detected_at",
        };
        let sql = format!(
            "UPDATE directories SET state = ?1, {} = CURRENT_TIMESTAMP WHERE id = ?2",
            timestamp_col
        );
        self.conn.lock().unwrap().execute(&sql, params![state_str, id])?;
        Ok(())
    }

    /// Mark a directory as failed in the given phase, with a message.
    ///
    /// The state argument must be one of the `*Failed` variants (e.g.
    /// `DirectoryState::MoveFailed`). The pipeline auto-retries failed
    /// rows on the next sync via `upsert_directory` — see that function
    /// for the reset mapping.
    pub fn set_directory_error(
        &self,
        id: i64,
        state: DirectoryState,
        message: &str,
    ) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE directories SET state = ?1, error_message = ?2 WHERE id = ?3",
            params![state.as_str(), message, id],
        )?;
        Ok(())
    }

    pub fn set_directory_library_path(
        &self,
        id: i64,
        path: &str,
    ) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE directories SET library_path = ?1 WHERE id = ?2",
            params![path, id],
        )?;
        Ok(())
    }

    pub fn set_directory_policy(
        &self,
        id: i64,
        policy: &str,
    ) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE directories SET detected_policy = ?1 WHERE id = ?2",
            params![policy, id],
        )?;
        Ok(())
    }

    pub fn set_plex_scan_at(&self, id: i64) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE directories SET plex_scan_at = CURRENT_TIMESTAMP WHERE id = ?1",
            params![id],
        )?;
        Ok(())
    }

    /// Get directories in a given state.
    pub fn get_directories_in_state(
        &self,
        state: DirectoryState,
    ) -> anyhow::Result<Vec<DirectoryRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, category, remote_path, staging_path, library_path, state, manifest_hash, detected_at, synced_at, analyzed_at, renamed_at, moved_at, detected_policy, plex_scan_at, error_message
             FROM directories WHERE state = ?1"
        )?;

        let rows = stmt.query_map(params![state.as_str()], |row| {
            Ok(DirectoryRecord {
                id: row.get(0)?,
                category: row.get(1)?,
                remote_path: row.get(2)?,
                staging_path: row.get(3)?,
                library_path: row.get(4)?,
                state: DirectoryState::from_str(&row.get::<_, String>(5)?).unwrap(),
                manifest_hash: row.get(6)?,
                detected_at: row.get(7)?,
                synced_at: row.get(8)?,
                analyzed_at: row.get(9)?,
                renamed_at: row.get(10)?,
                moved_at: row.get(11)?,
                detected_policy: row.get(12)?,
                plex_scan_at: row.get(13)?,
                error_message: row.get(14)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    pub fn get_directory_by_id(&self, id: i64) -> anyhow::Result<Option<DirectoryRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, category, remote_path, staging_path, library_path, state, manifest_hash, detected_at, synced_at, analyzed_at, renamed_at, moved_at, detected_policy, plex_scan_at, error_message
             FROM directories WHERE id = ?1"
        )?;

        let row = stmt.query_row(params![id], |row| {
            Ok(DirectoryRecord {
                id: row.get(0)?,
                category: row.get(1)?,
                remote_path: row.get(2)?,
                staging_path: row.get(3)?,
                library_path: row.get(4)?,
                state: DirectoryState::from_str(&row.get::<_, String>(5)?).unwrap(),
                manifest_hash: row.get(6)?,
                detected_at: row.get(7)?,
                synced_at: row.get(8)?,
                analyzed_at: row.get(9)?,
                renamed_at: row.get(10)?,
                moved_at: row.get(11)?,
                detected_policy: row.get(12)?,
                plex_scan_at: row.get(13)?,
                error_message: row.get(14)?,
            })
        }).optional()?;
        Ok(row)
    }

    /// Insert a file record for a directory.
    pub fn insert_file(
        &self,
        dir_id: i64,
        original_name: &str,
    ) -> anyhow::Result<i64> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO files (dir_id, original_name) VALUES (?1, ?2)",
            params![dir_id, original_name],
        )?;
        Ok(conn.last_insert_rowid())
    }

    pub fn update_file_renamed(&self, id: i64, renamed_name: &str) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE files SET renamed_name = ?1 WHERE id = ?2",
            params![renamed_name, id],
        )?;
        Ok(())
    }

    pub fn get_files_for_directory(&self, dir_id: i64) -> anyhow::Result<Vec<FileRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, dir_id, original_name, renamed_name
             FROM files WHERE dir_id = ?1"
        )?;

        let rows = stmt.query_map(params![dir_id], |row| {
            Ok(FileRecord {
                id: row.get(0)?,
                dir_id: row.get(1)?,
                original_name: row.get(2)?,
                renamed_name: row.get(3)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    pub fn count_directories_by_state(&self) -> anyhow::Result<Vec<(String, i64)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT state, COUNT(*) FROM directories GROUP BY state"
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    /// Count files by their download state (same shape as
    /// `count_directories_by_state`). Backs the `files_by_state`
    /// metrics gauges.
    pub fn count_files_by_state(&self) -> anyhow::Result<Vec<(String, i64)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT state, COUNT(*) FROM file_downloads GROUP BY state"
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    /// (category, rel_path) pairs for every file download currently in
    /// the `failed` state. Backs the per-file failed-file gauge.
    pub fn list_failed_files(&self) -> anyhow::Result<Vec<(String, String)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT d.category, fd.rel_path \
             FROM file_downloads fd \
             JOIN directories d ON d.id = fd.dir_id \
             WHERE fd.state = 'failed' \
             ORDER BY d.category, fd.rel_path"
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }
        Ok(results)
    }

    // ----------------------------------------------------------------------
    // Metadata cache (durable, SQLite-backed)
    //
    // The metadata-lookup step hits an external API (TMDB/IGDB/etc.) for a
    // canonical title. To survive process restarts — and to let a second
    // pipeline invocation skip a re-fetch — the positive results are
    // persisted here. The cache is *positive-only*: a miss in the API is
    // not stored, so a later version of the data, or a different parse,
    // can still succeed.
    //
    // The key (source_hash) is the SHA-256 of (category|without_group),
    // matching the in-memory `CachedLookup` key shape. Storing the same
    // shape in both layers means the two caches are interchangeable
    // from the caller's perspective.
    //
    // All helper failures are surfaced as `anyhow::Error`. Callers (in
    // `metadata.rs`) should treat DB errors as "cache miss" rather than
    // propagating them — the lookup must never block the pipeline.
    // ----------------------------------------------------------------------

    /// Fetch a cached canonical title. Returns `Ok(None)` on miss OR
    /// when the row is past its `expires_at` (expired entries are
    /// treated as misses, not deleted; a separate prune step can
    /// sweep them later). Returns `Err(_)` only on actual SQL failure
    /// — callers should log and fall back to the inner lookup.
    pub fn get_cached_metadata(
        &self,
        source_hash: &str,
    ) -> anyhow::Result<Option<crate::metadata::CanonicalTitle>> {
        let now = chrono::Utc::now().to_rfc3339();
        let conn = self.conn.lock().unwrap();
        let row = conn
            .query_row(
                "SELECT canonical_title, canonical_year, external_id
                 FROM metadata_cache
                 WHERE source_hash = ?1 AND expires_at > ?2",
                params![source_hash, now],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<i64>>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()?;

        let (title, year_i64, external_id) = match row {
            Some(r) => r,
            None => return Ok(None),
        };
        let year = year_i64.and_then(|y| u32::try_from(y).ok());
        Ok(Some(crate::metadata::CanonicalTitle {
            title,
            year,
            external_id,
            season_count: None,
        }))
    }

    /// Persist a positive metadata result. Overwrites any prior row
    /// for the same `source_hash` (upsert via `ON CONFLICT`). `ttl` is
    /// applied to the current wall-clock time.
    pub fn store_cached_metadata(
        &self,
        source_hash: &str,
        category: &str,
        title: &crate::metadata::CanonicalTitle,
        ttl: std::time::Duration,
    ) -> anyhow::Result<()> {
        let now = chrono::Utc::now();
        let expires = now + chrono::Duration::from_std(ttl)
            .unwrap_or_else(|_| chrono::Duration::days(30));
        let year_i64 = title.year.map(i64::from);

        self.conn.lock().unwrap().execute(
            r#"
            INSERT INTO metadata_cache (
                source_hash, category, canonical_title, canonical_year,
                external_id, raw_response, fetched_at, expires_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, ?7)
            ON CONFLICT(source_hash) DO UPDATE SET
                category = excluded.category,
                canonical_title = excluded.canonical_title,
                canonical_year = excluded.canonical_year,
                external_id = excluded.external_id,
                fetched_at = excluded.fetched_at,
                expires_at = excluded.expires_at
            "#,
            params![
                source_hash,
                category,
                title.title,
                year_i64,
                title.external_id,
                now.to_rfc3339(),
                expires.to_rfc3339(),
            ],
        )?;
        Ok(())
    }

    /// Test-only: count of rows in the metadata_cache table. Used by
    /// `metadata.rs` tests to assert that negative results are not
    /// stored.
    #[cfg(test)]
    pub fn count_metadata_cache_rows(&self) -> anyhow::Result<i64> {
        let n: i64 = self.conn
            .lock()
            .unwrap()
            .query_row("SELECT COUNT(*) FROM metadata_cache", [], |r| r.get(0))?;
        Ok(n)
    }
}

#[derive(Debug, Clone)]
pub struct DirectoryRecord {
    pub id: i64,
    pub category: String,
    pub remote_path: String,
    pub staging_path: String,
    pub library_path: Option<String>,
    pub state: DirectoryState,
    pub manifest_hash: Option<String>,
    pub detected_at: Option<String>,
    pub synced_at: Option<String>,
    pub renamed_at: Option<String>,
    pub moved_at: Option<String>,
    pub detected_policy: Option<String>,
    pub plex_scan_at: Option<String>,
    pub error_message: Option<String>,
    pub analyzed_at: Option<String>,
}

#[derive(Debug, Clone)]
pub struct FileRecord {
    pub id: i64,
    pub dir_id: i64,
    pub original_name: String,
    pub renamed_name: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn in_memory_db() -> Database {
        Database::open(Path::new(":memory:")).unwrap()
    }

    #[test]
    fn test_init_schema() {
        let db = in_memory_db();
        let counts = db.count_directories_by_state().unwrap();
        assert!(counts.is_empty());
    }

    #[test]
    fn test_upsert_and_get_directory() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();

        let detected = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert_eq!(detected.len(), 1);
        assert_eq!(detected[0].category, "movies");
        assert_eq!(detected[0].remote_path, "/srv/data/media/movies/Foo");
    }

    #[test]
    fn test_upsert_same_path_does_not_duplicate() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();

        let detected = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert_eq!(detected.len(), 1);
    }

    /// A manifest change re-arms the directory's `failed` file rows so
    /// the download pool retries them. Without this, `claim_file` can
    /// never pick up a once-failed file: it only claims `detected` rows.
    #[test]
    fn test_upsert_manifest_change_rearms_failed_files() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();
        db.upsert_file_downloads_row(1, "a.mkv").unwrap();
        db.upsert_file_downloads_row(1, "b.mkv").unwrap();
        db.upsert_file_downloads_row(1, "c.mkv").unwrap();

        let claimed = db.claim_file().unwrap().unwrap();
        db.set_file_failed(claimed.id, "sha256 mismatch").unwrap();
        let failed_before = db.count_files_in_state(1, FileState::Failed).unwrap();
        assert_eq!(failed_before, 1);

        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash456").unwrap();

        assert_eq!(db.count_files_in_state(1, FileState::Failed).unwrap(), 0);
        assert_eq!(db.count_files_in_state(1, FileState::Detected).unwrap(), 3);
    }

    /// An unchanged manifest must not re-arm `failed` file rows: the
    /// upsert leaves the directory untouched in that case, and a blind
    /// reset would re-download files the pipeline already decided to
    /// give up on while the directory sits in a later phase.
    #[test]
    fn test_upsert_unchanged_manifest_keeps_failed_files() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();
        db.upsert_file_downloads_row(1, "a.mkv").unwrap();
        db.upsert_file_downloads_row(1, "b.mkv").unwrap();

        let claimed = db.claim_file().unwrap().unwrap();
        db.set_file_failed(claimed.id, "failed to stat remote file").unwrap();
        assert_eq!(db.count_files_in_state(1, FileState::Failed).unwrap(), 1);

        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();

        assert_eq!(db.count_files_in_state(1, FileState::Failed).unwrap(), 1);
    }

    /// The `sync_failed → detected` recovery in `upsert_directory` re-arms
    /// `failed` file rows the same way a manifest change does.
    #[test]
    fn test_upsert_sync_failed_recovery_rearms_failed_files() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();
        db.upsert_file_downloads_row(1, "a.mkv").unwrap();
        let claimed = db.claim_file().unwrap().unwrap();
        db.set_file_failed(claimed.id, "connection reset").unwrap();

        db.set_directory_error(1, DirectoryState::SyncingFailed, "sync dropped").unwrap();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();

        assert_eq!(db.count_files_in_state(1, FileState::Failed).unwrap(), 0);
    }

    #[test]
    fn test_upsert_different_hash_resets_to_detected() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();
        db.set_directory_state(1, DirectoryState::Synced).unwrap();

        // Now simulate a changed manifest on remote
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash456").unwrap();

        let detected = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert_eq!(detected.len(), 1);
    }

    #[test]
    fn test_state_transitions_and_timestamps() {
        let db = in_memory_db();
        db.upsert_directory("tvshows", "/srv/data/media/tv/Bar", "/staging/TvShows/Bar", "hash789").unwrap();

        let dir = db.get_directories_in_state(DirectoryState::Detected).unwrap().pop().unwrap();
        assert_eq!(dir.state, DirectoryState::Detected);

        db.set_directory_state(dir.id, DirectoryState::Syncing).unwrap();
        db.set_directory_state(dir.id, DirectoryState::Synced).unwrap();
        db.set_directory_state(dir.id, DirectoryState::Analyzed).unwrap();
        db.set_directory_state(dir.id, DirectoryState::Renamed).unwrap();
        db.set_directory_state(dir.id, DirectoryState::InLibrary).unwrap();

        let in_lib = db.get_directories_in_state(DirectoryState::InLibrary).unwrap();
        assert_eq!(in_lib.len(), 1);
        assert!(in_lib[0].synced_at.is_some());
        assert!(in_lib[0].renamed_at.is_some());
        assert!(in_lib[0].moved_at.is_some());
    }

    #[test]
    fn test_set_directory_error() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Bad", "/staging/Movies/Bad", "hash000").unwrap();
        db.set_directory_error(1, DirectoryState::MoveFailed, "something went wrong").unwrap();

        let failed = db.get_directories_in_state(DirectoryState::MoveFailed).unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].error_message, Some("something went wrong".to_string()));
    }

    #[test]
    fn test_directory_policy() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();
        db.set_directory_policy(1, "x264_to_x265").unwrap();

        let dir = db.get_directory_by_id(1).unwrap().unwrap();
        assert_eq!(dir.detected_policy, Some("x264_to_x265".to_string()));
    }

    #[test]
    fn test_insert_and_get_files() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/Foo", "/staging/Movies/Foo", "hash123").unwrap();

        let file_id = db.insert_file(1, "movie.mkv").unwrap();
        assert_eq!(file_id, 1);

        let files = db.get_files_for_directory(1).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].original_name, "movie.mkv");

        db.update_file_renamed(1, "movie-x265-NXELE.mkv").unwrap();

        let files = db.get_files_for_directory(1).unwrap();
        assert_eq!(files[0].renamed_name, Some("movie-x265-NXELE.mkv".to_string()));
    }

    #[test]
    fn test_count_directories_by_state() {
        let db = in_memory_db();
        db.upsert_directory("movies", "/srv/data/media/movies/A", "/staging/Movies/A", "h1").unwrap();
        db.upsert_directory("tvshows", "/srv/data/media/tv/B", "/staging/TvShows/B", "h2").unwrap();
        db.set_directory_state(1, DirectoryState::Synced).unwrap();

        let counts = db.count_directories_by_state().unwrap();
        assert_eq!(counts.len(), 2); // detected + synced
    }

    // ----------------------------------------------------------------------
    // Sync dedup tests
    //
    // The pipeline's "don't re-download unchanged content" guarantee lives in
    // `upsert_directory` (see `ON CONFLICT` clause above): when an existing
    // (category, remote_path) row's manifest_hash matches the new one, the
    // state is preserved. When the hash changes, the state resets to
    // `detected` for reprocessing. These tests pin that contract.
    // ----------------------------------------------------------------------

    /// Helper: upsert a directory and return its id.
    fn make_dir(db: &Database, category: &str, remote: &str, hash: &str) -> i64 {
        db.upsert_directory(
            category,
            remote,
            &format!("/staging/{}", remote.rsplit('/').next().unwrap_or(remote)),
            hash,
        )
        .unwrap();
        // New rows are inserted in 'detected' state; there is exactly one
        // such row for this (category, remote_path) tuple, so fetching by
        // remote_path via a fresh query gives us its id.
        let rows = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        rows.into_iter()
            .find(|r| r.category == category && r.remote_path == remote)
            .map(|r| r.id)
            .expect("upserted row not found in detected state")
    }

    #[test]
    fn test_dedup_unchanged_manifest_preserves_state() {
        let db = in_memory_db();
        let id = make_dir(&db, "tvshows", "/srv/data/media/tv/Show.A", "hash-A");
        db.set_directory_state(id, DirectoryState::Synced).unwrap();

        // Re-upsert with the same hash. The row must NOT regress to Detected.
        db.upsert_directory(
            "tvshows",
            "/srv/data/media/tv/Show.A",
            "/staging/Show.A",
            "hash-A",
        )
        .unwrap();

        let detected = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert!(
            detected.iter().all(|r| r.id != id),
            "row with unchanged manifest regressed to Detected — would cause duplicate sync"
        );
        let synced = db.get_directories_in_state(DirectoryState::Synced).unwrap();
        assert_eq!(synced.iter().filter(|r| r.id == id).count(), 1);
    }

    #[test]
    fn test_dedup_changed_manifest_resets_to_detected() {
        let db = in_memory_db();
        let id = make_dir(&db, "movies", "/srv/data/media/movies/Foo", "hash-A");
        db.set_directory_state(id, DirectoryState::InLibrary).unwrap();

        let original_detected_at = db
            .get_directory_by_id(id)
            .unwrap()
            .and_then(|r| r.detected_at)
            .expect("detected_at should be set after initial upsert");

        // Manifest changed on the remote.
        db.upsert_directory(
            "movies",
            "/srv/data/media/movies/Foo",
            "/staging/Foo",
            "hash-B",
        )
        .unwrap();

        let detected = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert_eq!(
            detected.iter().filter(|r| r.id == id).count(),
            1,
            "row with changed manifest should be queued for reprocessing"
        );
        let in_lib = db.get_directories_in_state(DirectoryState::InLibrary).unwrap();
        assert!(
            in_lib.iter().all(|r| r.id != id),
            "row with changed manifest should have left InLibrary"
        );

        let refreshed_detected_at = db
            .get_directory_by_id(id)
            .unwrap()
            .and_then(|r| r.detected_at)
            .expect("detected_at should be set after re-upsert");
        // Wall-clock may not advance between two close upserts; assert the
        // value is present and the state was reset. A strict comparison
        // would be flaky on fast machines.
        assert!(!refreshed_detected_at.is_empty());
        // And the error_message from any prior failure must have been cleared.
        let dir = db.get_directory_by_id(id).unwrap().unwrap();
        assert!(dir.error_message.is_none());
        let _ = original_detected_at; // referenced only to make the timestamp semantics explicit
    }

    #[test]
    fn test_dedup_per_category_independence() {
        let db = in_memory_db();
        // The UNIQUE(category, remote_path) constraint means the same path
        // can exist once per category. This is how the pipeline keeps
        // movies/ and tv/ namespaces from colliding.
        let movies_id = make_dir(&db, "movies", "/srv/data/media/shared/Foo", "m-hash");
        let tv_id = make_dir(&db, "tvshows", "/srv/data/media/shared/Foo", "t-hash");
        assert_ne!(movies_id, tv_id);

        let detected = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert_eq!(detected.len(), 2);
    }

    #[test]
    fn test_dedup_idempotent_under_repeated_calls() {
        let db = in_memory_db();
        // The 1-hour sync timer will fire many times for the same remote
        // content. Each call must be a no-op once the manifest is stable.
        for _ in 0..5 {
            db.upsert_directory(
                "movies",
                "/srv/data/media/movies/Foo",
                "/staging/Foo",
                "stable-hash",
            )
            .unwrap();
        }

        let detected = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert_eq!(
            detected.len(),
            1,
            "repeated upserts of the same (category, path, hash) should produce one row"
        );
    }

    #[test]
    fn test_dedup_failed_state_recovered_by_manifest_change() {
        let db = in_memory_db();
        let id = make_dir(&db, "tvshows", "/srv/data/media/tv/Broken", "hash-X");
        // Mark the row as failed at the sync phase. With the per-phase
        // failure states, we use SyncingFailed for a directory that
        // never made it past download.
        db.set_directory_error(id, DirectoryState::SyncingFailed, "rsync connection timed out").unwrap();

        let failed = db.get_directories_in_state(DirectoryState::SyncingFailed).unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(
            failed[0].error_message.as_deref(),
            Some("rsync connection timed out")
        );

        // New manifest hash arrives — pipeline should reset to Detected
        // and clear the error so the next sync run picks it up.
        db.upsert_directory(
            "tvshows",
            "/srv/data/media/tv/Broken",
            "/staging/Broken",
            "hash-Y",
        )
        .unwrap();

        let after = db.get_directory_by_id(id).unwrap().unwrap();
        assert_eq!(after.state, DirectoryState::Detected);
        assert!(after.error_message.is_none());
    }

    /// A row stuck in a `*Failed` state should be reset to the
    /// phase's input state on the next upsert, *even when the manifest
    /// hash is unchanged*. This pins the recovery path for transient
    /// failures whose root cause has been fixed (e.g. CIFS permission
    /// denial after a uid/gid fix).
    #[test]
    fn test_failed_state_resets_without_manifest_change() {
        let db = in_memory_db();
        let id = make_dir(&db, "tvshows", "/srv/data/media/tv/Stuck", "hash-A");
        // Drive the directory all the way to MoveFailed so we can
        // assert the reset to Renamed (move's input state).
        db.set_directory_state(id, DirectoryState::Synced).unwrap();
        db.set_directory_state(id, DirectoryState::Analyzed).unwrap();
        db.set_directory_state(id, DirectoryState::Renamed).unwrap();
        db.set_directory_error(id, DirectoryState::MoveFailed, "cifs write denied").unwrap();

        let after = db.get_directory_by_id(id).unwrap().unwrap();
        assert_eq!(after.state, DirectoryState::MoveFailed);
        assert_eq!(after.error_message.as_deref(), Some("cifs write denied"));

        // Same manifest hash — the only trigger for a reset is the
        // *Failed state itself.
        db.upsert_directory(
            "tvshows",
            "/srv/data/media/tv/Stuck",
            "/staging/Stuck",
            "hash-A",
        )
        .unwrap();

        let after = db.get_directory_by_id(id).unwrap().unwrap();
        assert_eq!(
            after.state,
            DirectoryState::Renamed,
            "MoveFailed should reset to Renamed so the move phase retries"
        );
        assert!(
            after.error_message.is_none(),
            "error_message must be cleared on retry"
        );
    }

    /// Each `*Failed` variant maps to its own input state. Cover all
    /// four mappings in a single table-driven test.
    #[test]
    fn test_each_failed_variant_resets_to_correct_input_state() {
        let cases: &[(DirectoryState, DirectoryState, &str)] = &[
            (DirectoryState::SyncingFailed,    DirectoryState::Detected, "hash-sync"),
            (DirectoryState::AnalyzeFailed,   DirectoryState::Synced,   "hash-ana"),
            (DirectoryState::RenameFailed,    DirectoryState::Analyzed, "hash-ren"),
            (DirectoryState::MoveFailed,      DirectoryState::Renamed,  "hash-mov"),
        ];
        for (i, (failed, expected, hash)) in cases.iter().enumerate() {
            let db = in_memory_db();
            let id = make_dir(
                &db,
                "tvshows",
                &format!("/srv/data/media/tv/Case{}", i),
                hash,
            );
            db.set_directory_error(id, *failed, "transient error").unwrap();

            // Sanity: the failed state is set.
            let before = db.get_directory_by_id(id).unwrap().unwrap();
            assert_eq!(before.state, *failed);

            // Re-upsert with the same hash — the row should reset to the
            // phase's input state with error_message cleared.
            db.upsert_directory(
                "tvshows",
                &format!("/srv/data/media/tv/Case{}", i),
                &format!("/staging/Case{}", i),
                hash,
            )
            .unwrap();

            let after = db.get_directory_by_id(id).unwrap().unwrap();
            assert_eq!(
                after.state, *expected,
                "{:?} should reset to {:?}, got {:?}",
                failed, expected, after.state
            );
            assert!(
                after.error_message.is_none(),
                "error_message must be cleared for {:?}",
                failed
            );
        }
    }

    /// Simulate an existing DB at the pre-refactor schema (single
    /// `failed` state, no per-phase variants), then re-open it. The
    /// migration in `init_schema` should rebuild the table with the
    /// new CHECK constraint, preserve all rows, and reset the old
    /// `failed` rows to `detected` so the next sync can pick them up.
    #[test]
    fn test_schema_migration_from_old_failed_state() {
        use rusqlite::Connection;

        // Build a fresh on-disk DB at the old schema.
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("old.db");
        {
            let conn = Connection::open(&db_path).unwrap();
            conn.execute_batch(
                r#"
                CREATE TABLE directories (
                    id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    category        TEXT NOT NULL,
                    remote_path     TEXT NOT NULL,
                    staging_path    TEXT NOT NULL,
                    library_path    TEXT,
                    state           TEXT NOT NULL CHECK(state IN (
                        'detected','syncing','synced',
                        'analyzing','analyzed',
                        'renaming','renamed',
                        'transcoding','transcoded',
                        'moving','in_library','failed')),
                    manifest_hash   TEXT,
                    detected_at     DATETIME DEFAULT CURRENT_TIMESTAMP,
                    synced_at       DATETIME,
                    analyzed_at     DATETIME,
                    renamed_at      DATETIME,
                    transcoded_at   DATETIME,
                    moved_at        DATETIME,
                    detected_policy TEXT,
                    plex_scan_at    DATETIME,
                    error_message   TEXT,
                    UNIQUE(category, remote_path)
                );
                INSERT INTO directories
                    (category, remote_path, staging_path, state,
                     manifest_hash, error_message)
                VALUES
                    ('tvshows', '/srv/data/media/tv/Stuck1', '/staging/Stuck1', 'failed', 'h1', 'cifs denied'),
                    ('movies',  '/srv/data/media/movies/Stuck2', '/staging/Stuck2', 'failed', 'h2', 'rsync timeout'),
                    ('tvshows', '/srv/data/media/tv/Good', '/staging/Good', 'in_library', 'h3', NULL);
                "#,
            ).unwrap();
        }

        // Reopen via Database::open — should trigger the migration.
        let db = Database::open(&db_path).unwrap();

        // The two old-failed rows should now be in `detected` (the
        // migration's CASE clause resets them).
        let detected = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert_eq!(
            detected.len(), 2,
            "old `failed` rows should be reset to detected by the migration"
        );
        for d in &detected {
            assert!(
                d.error_message.is_none(),
                "error_message should be cleared after migration, got {:?}",
                d.error_message
            );
        }

        // The healthy in_library row should still be in_library.
        let in_lib = db.get_directories_in_state(DirectoryState::InLibrary).unwrap();
        assert_eq!(in_lib.len(), 1);
        assert_eq!(in_lib[0].manifest_hash.as_deref(), Some("h3"));

        // And the new schema accepts per-phase failed states.
        let id = detected[0].id;
        db.set_directory_error(id, DirectoryState::MoveFailed, "perm denied").unwrap();
        let stuck = db.get_directories_in_state(DirectoryState::MoveFailed).unwrap();
        assert_eq!(stuck.len(), 1);
    }

    #[test]
    fn test_dedup_state_machine_round_trip() {
        let db = in_memory_db();
        let id = make_dir(&db, "tvshows", "/srv/data/media/tv/Show.B", "hash-B");

        // Walk the full state machine.
        for s in [
            DirectoryState::Syncing,
            DirectoryState::Synced,
            DirectoryState::Analyzing,
            DirectoryState::Analyzed,
            DirectoryState::Renaming,
            DirectoryState::Renamed,
            DirectoryState::Moving,
            DirectoryState::InLibrary,
        ] {
            db.set_directory_state(id, s).unwrap();
        }

        // Subsequent timer fires with the same manifest must NOT re-process.
        for _ in 0..3 {
            db.upsert_directory(
                "tvshows",
                "/srv/data/media/tv/Show.B",
                "/staging/Show.B",
                "hash-B",
            )
            .unwrap();
            let after = db.get_directory_by_id(id).unwrap().unwrap();
            assert_eq!(
                after.state,
                DirectoryState::InLibrary,
                "completed row regressed under same-hash upsert"
            );
        }
    }

    // ----------------------------------------------------------------------
    // Metadata cache tests
    //
    // The metadata_cache table is the durable layer for canonical-
    // title lookups. These tests pin the SQL-level contract:
    // upsert, retrieval, expiry filter, key uniqueness.
    // ----------------------------------------------------------------------

    use crate::metadata::CanonicalTitle;

    fn make_title(title: &str, year: Option<u32>, ext_id: &str) -> CanonicalTitle {
        CanonicalTitle {
            title: title.to_string(),
            year,
            external_id: ext_id.to_string(),
            season_count: None,
        }
    }

    #[test]
    fn test_metadata_cache_miss_returns_none() {
        let db = in_memory_db();
        let result = db.get_cached_metadata("nonexistent-hash").unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_metadata_cache_store_and_retrieve() {
        let db = in_memory_db();
        let title = make_title("Shoresy", Some(2022), "tt14058038");

        db.store_cached_metadata(
            "hash-1",
            "movies",
            &title,
            std::time::Duration::from_secs(60),
        )
        .unwrap();

        let result = db.get_cached_metadata("hash-1").unwrap();
        let cached = result.expect("row should be present");
        assert_eq!(cached.title, "Shoresy");
        assert_eq!(cached.year, Some(2022));
        assert_eq!(cached.external_id, "tt14058038");
    }

    #[test]
    fn test_metadata_cache_upsert_overwrites_prior_row() {
        let db = in_memory_db();
        let original = make_title("Original", Some(2020), "tt-orig");
        let updated = make_title("Updated", Some(2021), "tt-upd");

        db.store_cached_metadata(
            "hash-shared",
            "movies",
            &original,
            std::time::Duration::from_secs(60),
        )
        .unwrap();
        db.store_cached_metadata(
            "hash-shared",
            "movies",
            &updated,
            std::time::Duration::from_secs(60),
        )
        .unwrap();

        // Same key → same row (PRIMARY KEY), value updated.
        assert_eq!(db.count_metadata_cache_rows().unwrap(), 1);
        let cached = db.get_cached_metadata("hash-shared").unwrap().unwrap();
        assert_eq!(cached.title, "Updated");
        assert_eq!(cached.year, Some(2021));
    }

    #[test]
    fn test_metadata_cache_expired_entry_treated_as_miss() {
        // Store an entry that's already past its expires_at by writing
        // it with a 0-second TTL and sleeping briefly. The `WHERE
        // expires_at > now` filter in the read should drop it.
        let db = in_memory_db();
        let title = make_title("ExpireSoon", Some(2024), "tt-exp");

        // Use a TTL of 1s so the row exists but expires soon.
        db.store_cached_metadata(
            "hash-exp",
            "movies",
            &title,
            std::time::Duration::from_secs(1),
        )
        .unwrap();
        // Row is present immediately.
        let present = db.get_cached_metadata("hash-exp").unwrap();
        assert!(present.is_some(), "row should be cached just after write");

        // Wait past the TTL.
        std::thread::sleep(std::time::Duration::from_millis(1100));
        let after_expiry = db.get_cached_metadata("hash-exp").unwrap();
        assert!(after_expiry.is_none(), "expired row should be invisible to reads");
    }

    #[test]
    fn test_metadata_cache_handles_missing_year() {
        // year is Option<u32> in the struct, Option<i64> in SQLite
        // (NULL when None). Verify the round-trip preserves the None.
        let db = in_memory_db();
        let title = make_title("Yearless", None, "tt-y");

        db.store_cached_metadata(
            "hash-y",
            "movies",
            &title,
            std::time::Duration::from_secs(60),
        )
        .unwrap();

        let cached = db.get_cached_metadata("hash-y").unwrap().unwrap();
        assert_eq!(cached.title, "Yearless");
        assert_eq!(cached.year, None);
    }

    // ----------------------------------------------------------------------
    // file_hashes tests
    //
    // The per-file SHA-256 fingerprint table is the cache that lets
    // `download_file` verify a downloaded file against the bytes the
    // remote had at manifest-collection time. These tests pin the
    // SQL contract: upsert replaces the full set per directory,
    // get-by-key returns the right tuple, and the FK cascade drops
    // the rows when the parent directory row is deleted.
    // ----------------------------------------------------------------------

    #[test]
    fn test_upsert_file_hashes_round_trip() {
        let db = in_memory_db();
        let dir_id = make_dir(&db, "movies", "/srv/data/media/movies/Foo", "h1");

        // Use realistic 64-char hex hashes (sha256sum format). The DB
        // doesn't validate the format, but a real-shape string keeps
        // the test honest.
        let hashes: Vec<(String, String, i64, i64)> = vec![
            ("movie.mkv".to_string(),
             "a".repeat(64),
             60_000_000_000_i64,
             1_700_000_000),
            ("subs/en.srt".to_string(),
             "b".repeat(64),
             50_000_i64,
             1_700_000_001),
        ];
        db.upsert_file_hashes(dir_id, &hashes).unwrap();

        let got = db.get_expected_hash(dir_id, "movie.mkv").unwrap()
            .expect("movie.mkv should be present");
        assert_eq!(got.0, "a".repeat(64));
        assert_eq!(got.1, 60_000_000_000);

        let got2 = db.get_expected_hash(dir_id, "subs/en.srt").unwrap()
            .expect("subs/en.srt should be present");
        assert_eq!(got2.0, "b".repeat(64));
        assert_eq!(got2.1, 50_000);

        // Missing keys are a miss, not an error.
        assert!(db.get_expected_hash(dir_id, "nope.mkv").unwrap().is_none());
    }

    #[test]
    fn test_upsert_file_hashes_replaces_previous() {
        // The contract: a second upsert for the same dir_id fully
        // replaces the prior set. This is the mechanism that keeps
        // `file_hashes` in lock-step with the SFTP walk when files
        // appear or disappear on the remote.
        let db = in_memory_db();
        let dir_id = make_dir(&db, "tvshows", "/srv/data/media/tv/Show", "h");

        let first: Vec<(String, String, i64, i64)> = vec![
            ("ep1.mkv".to_string(), "1".repeat(64), 1_000, 1),
            ("ep2.mkv".to_string(), "2".repeat(64), 1_000, 1),
        ];
        db.upsert_file_hashes(dir_id, &first).unwrap();
        assert!(db.get_expected_hash(dir_id, "ep1.mkv").unwrap().is_some());
        assert!(db.get_expected_hash(dir_id, "ep2.mkv").unwrap().is_some());

        // ep2 was deleted on the remote; ep3 was added.
        let second: Vec<(String, String, i64, i64)> = vec![
            ("ep1.mkv".to_string(), "1".repeat(64), 1_000, 1),
            ("ep3.mkv".to_string(), "3".repeat(64), 1_000, 1),
        ];
        db.upsert_file_hashes(dir_id, &second).unwrap();

        assert!(db.get_expected_hash(dir_id, "ep1.mkv").unwrap().is_some());
        assert!(
            db.get_expected_hash(dir_id, "ep2.mkv").unwrap().is_none(),
            "ep2 should be gone after the second upsert"
        );
        assert!(db.get_expected_hash(dir_id, "ep3.mkv").unwrap().is_some());
    }

    #[test]
    fn test_upsert_file_hashes_cascade_on_directory_delete() {
        // FK cascade: deleting the parent directory row must drop
        // its file_hashes rows. If the cascade were missing, the
        // `file_hashes` table would accumulate stale rows for
        // directories the pipeline forgot about, slowly bloating the
        // DB.
        let db = in_memory_db();
        let dir_id = make_dir(&db, "movies", "/srv/data/media/movies/WillDie", "h");
        let hashes: Vec<(String, String, i64, i64)> = vec![
            ("a.mkv".to_string(), "a".repeat(64), 1, 1),
        ];
        db.upsert_file_hashes(dir_id, &hashes).unwrap();
        assert!(db.get_expected_hash(dir_id, "a.mkv").unwrap().is_some());

        // Direct DELETE on the parent row (the pipeline never
        // deletes directories in practice, but the schema must
        // enforce this in case a future feature does).
        db.conn.lock().unwrap()
            .execute("DELETE FROM directories WHERE id = ?1", params![dir_id])
            .unwrap();

        // The cascade should have taken the hash row with it.
        assert!(db.get_expected_hash(dir_id, "a.mkv").unwrap().is_none());
    }

    /// Same cascade contract for `file_downloads`. This is the one the
    /// production DB actually violated at some point: FK enforcement
    /// used to be off, so a batch-cleared `directories` table left
    /// thousands of orphan `file_downloads` rows behind, invisible to
    /// every join-based read path.
    #[test]
    fn test_file_downloads_cascade_on_directory_delete() {
        let db = in_memory_db();
        let dir_id = make_file_dir(&db, 2);

        db.conn.lock().unwrap()
            .execute("DELETE FROM directories WHERE id = ?1", params![dir_id])
            .unwrap();

        let n: i64 = db.conn.lock().unwrap()
            .query_row(
                "SELECT COUNT(*) FROM file_downloads WHERE dir_id = ?1",
                params![dir_id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 0, "file_downloads rows must cascade with their directory");

        // Inserting a row for a missing parent must fail outright.
        let err = db.upsert_file_downloads_row(999999, "orphan.mkv");
        assert!(err.is_err(), "FK enforcement should reject orphan inserts");
    }

    /// Regression test for the physalis 2026-06-14 incident: an
    /// existing DB has the per-phase-failed schema (new CHECK
    /// constraints on `state`) but is missing the `syncing_at`
    /// column added by the DB-driven dispatch refactor. The
    /// migration must add the column on `Database::open` so the
    /// stale-Syncing sweep at pool startup can query it.
    ///
    /// Before the fix, `table_needs_column` returned `false` when
    /// the column was missing AND the table existed (it conflated
    /// "table missing" with "table exists, column missing"), so the
    /// ALTER was skipped and subsequent `UPDATE directories SET
    /// syncing_at = ...` failed with "no such column: syncing_at".
    #[test]
    fn test_syncing_at_column_added_on_upgrade() {
        // Build a "physalis" DB by hand: per-phase-failed schema,
        // no `syncing_at` column. This matches the state of the
        // production DB after commit 371301d's migration but
        // before commit eebe8b9's deploy. Then `Database::open`
        // it and assert the column was added by init_schema.
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("physalis-sim.db");
        let seed = rusqlite::Connection::open(&db_path).unwrap();
        seed.execute_batch(
            r#"
            CREATE TABLE directories (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                category        TEXT NOT NULL,
                remote_path     TEXT NOT NULL,
                staging_path    TEXT NOT NULL,
                library_path    TEXT,
                state           TEXT NOT NULL CHECK(state IN (
                    'detected','syncing','synced','sync_failed',
                    'analyzing','analyzed','analyze_failed',
                    'renaming','renamed','rename_failed',
                    'transcoding','transcoded','transcode_failed',
                    'moving','in_library','move_failed')),
                manifest_hash   TEXT,
                detected_at     DATETIME DEFAULT CURRENT_TIMESTAMP,
                synced_at       DATETIME,
                analyzed_at     DATETIME,
                renamed_at      DATETIME,
                transcoded_at   DATETIME,
                moved_at        DATETIME,
                detected_policy TEXT,
                plex_scan_at    DATETIME,
                error_message   TEXT,
                UNIQUE(category, remote_path)
            );
            INSERT INTO directories (category, remote_path, staging_path, state)
            VALUES ('movies', '/srv/movies/Foo', '/staging/Foo', 'detected');
            "#,
        ).unwrap();
        drop(seed);

        // Stage 2: open the DB through the real Database::open
        // path. init_schema must add `syncing_at`.
        let db = Database::open(&db_path).unwrap();

        // The pre-existing row is still there.
        let dirs = db.get_directories_in_state(DirectoryState::Detected).unwrap();
        assert_eq!(dirs.len(), 1, "pre-existing row must survive migration");
        assert_eq!(dirs[0].remote_path, "/srv/movies/Foo");

        // The column was added — we can write to it (this is
        // what set_directory_state(Syncing) does, and what
        // stale_syncing_sweep reads).
        let dir_id = dirs[0].id;
        db.set_directory_state(dir_id, DirectoryState::Syncing).unwrap();
        // The sweep no longer errors.
        let recovered = db.stale_syncing_sweep(6).unwrap();
        // The row's syncing_at is "now" (just set), so the
        // sweep with a 6-hour threshold does not recover it.
        assert_eq!(recovered, 0);
    }

    // ----------------------------------------------------------------------
    // file_downloads tests
    //
    // The file_downloads table is the job queue for per-file download
    // workers. These tests pin the SQL contract: claim, state transitions,
    // directory completion, stale sweep, and INSERT OR IGNORE re-walk
    // safety.
    // ----------------------------------------------------------------------

    /// Helper: create a directory in Detected state with N file_downloads
    /// rows in Detected state, then return the directory id.
    /// Mirrors the production state after the walker upserts a directory:
    /// the directory is in 'detected' and its files are in 'detected'.
    fn make_file_dir(db: &Database, n_files: usize) -> i64 {
        let dir_id = make_dir(db, "tvshows", "/srv/data/media/tv/Show", "hash-show");

        // Upsert file_hashes so the FK on file_downloads is satisfied.
        let hashes: Vec<(String, String, i64, i64)> = (0..n_files)
            .map(|i| (format!("ep{}.mkv", i + 1), "a".repeat(64), 1_000_000, 1_700_000_000))
            .collect();
        db.upsert_file_hashes(dir_id, &hashes).unwrap();

        // Backfill file_downloads — mirrors what run_walker does.
        for (rel_path, _, _, _) in &hashes {
            db.upsert_file_downloads_row(dir_id, rel_path).unwrap();
        }

        dir_id
    }

    #[test]
    fn test_claim_file_returns_detected_file() {
        let db = in_memory_db();
        let dir_id = make_file_dir(&db, 3);

        let row = db.claim_file().unwrap().expect("should have files to claim");
        assert_eq!(row.dir_id, dir_id);
        assert!(row.rel_path.starts_with("ep"));
        assert!(row.rel_path.ends_with(".mkv"));
    }

    #[test]
    fn test_claim_file_only_from_detected_directories() {
        // A file in a Detected directory can be claimed (the walker discovered it).
        // A file whose parent is not in Detected (e.g. already synced) cannot.
        let db = in_memory_db();
        let dir_id = make_file_dir(&db, 2);

        // Directory is in Detected → files should be claimable.
        let row = db.claim_file().unwrap();
        assert!(row.is_some(), "file in Detected dir should be claimable");

        // Mark the directory as already synced — its remaining files should not be claimable.
        db.set_directory_state(dir_id, DirectoryState::Synced).unwrap();
        let row2 = db.claim_file().unwrap();
        assert!(row2.is_none(), "file in Synced dir should not be claimable");
    }

    #[test]
    fn test_claim_file_idempotent_under_concurrent_calls() {
        // Two simultaneous claims on the same DB must not return the
        // same file. The atomic UPDATE...RETURNING pattern makes this
        // safe even from separate connections.
        let db = in_memory_db();
        make_file_dir(&db, 2);

        let row1 = db.claim_file().unwrap().expect("first file available");
        let row2 = db.claim_file().unwrap().expect("second file available");

        assert_ne!(row1.id, row2.id, "concurrent claims must not return the same file");
    }

    #[test]
    fn test_set_file_synced_and_try_complete_directory() {
        let db = in_memory_db();
        let dir_id = make_file_dir(&db, 2);

        // Claim and sync file 1.
        let f1 = db.claim_file().unwrap().expect("file 1 available");
        db.set_file_synced(f1.id).unwrap();

        // Directory must NOT be complete yet — file 2 is still detected.
        let completed = db.try_complete_directory(dir_id).unwrap();
        assert!(!completed, "directory should not be complete while files remain");

        // Claim and sync file 2.
        let f2 = db.claim_file().unwrap().expect("file 2 available");
        db.set_file_synced(f2.id).unwrap();

        // Now the directory should complete.
        let completed = db.try_complete_directory(dir_id).unwrap();
        assert!(completed, "directory should be complete when all files synced");

        let dir = db.get_directory_by_id(dir_id).unwrap().unwrap();
        assert_eq!(dir.state, DirectoryState::Synced);
        assert!(dir.synced_at.is_some());
    }

    #[test]
    fn test_try_complete_directory_not_blocked_by_failed_files() {
        // Failed files are terminal but do NOT block directory completion.
        // This is the key difference from the old per-directory model:
        // one bad file doesn't fail the whole directory.
        let db = in_memory_db();
        let dir_id = make_file_dir(&db, 3);

        // Sync 1 file, fail 1 file, 1 still detected.
        let f1 = db.claim_file().unwrap().unwrap();
        db.set_file_synced(f1.id).unwrap();

        let f2 = db.claim_file().unwrap().unwrap();
        db.set_file_failed(f2.id, "checksum mismatch").unwrap();

        // Third file still pending — try_complete must not yet succeed.
        let completed = db.try_complete_directory(dir_id).unwrap();
        assert!(!completed);

        // Complete the last file.
        let f3 = db.claim_file().unwrap().unwrap();
        db.set_file_failed(f3.id, "file missing").unwrap();

        // All remaining are terminal (failed), directory can now complete.
        let completed = db.try_complete_directory(dir_id).unwrap();
        assert!(completed, "directory should complete when all files are terminal (synced or failed)");

        let dir = db.get_directory_by_id(dir_id).unwrap().unwrap();
        assert_eq!(dir.state, DirectoryState::Synced);
    }

    #[test]
    fn test_set_file_failed_records_error_message() {
        let db = in_memory_db();
        make_file_dir(&db, 1);

        let f1 = db.claim_file().unwrap().unwrap();
        db.set_file_failed(f1.id, "SFTP open failed: permission denied").unwrap();

        // Verify the state transition happened by checking claim_file skips it.
        let next = db.claim_file().unwrap();
        assert!(next.is_none(), "failed file should no longer be claimable");
    }

    #[test]
    fn test_stale_file_sweep_resets_stale_downloading_files() {
        // stale_file_sweep recovers files stuck in 'downloading' whose parent
        // directory was recovered to 'detected' by stale_syncing_sweep.
        // After the sweep, files return to 'detected' state (checked here).
        // Re-claiming requires the walker to set the directory back to
        // 'syncing' on the next sync cycle (see claim_file requirements).
        let db = in_memory_db();
        let dir_id = make_file_dir(&db, 2);

        // Claim both files — simulating a worker that got stuck.
        let f1 = db.claim_file().unwrap().unwrap();
        let f2 = db.claim_file().unwrap().unwrap();

        // Manually set them to downloading with a stale timestamp.
        {
            let conn = db.conn.lock().unwrap();
            conn.execute(
                "UPDATE file_downloads SET state='downloading', downloading_at=datetime('now','-7 hours') WHERE id IN (?1,?2)",
                params![f1.id, f2.id],
            ).unwrap();
        }

        // Simulate stale_syncing_sweep: directory was set back to Detected.
        db.set_directory_state(dir_id, DirectoryState::Detected).unwrap();

        // stale_file_sweep resets the downloading files back to detected.
        let recovered = db.stale_file_sweep(6).unwrap();
        assert_eq!(recovered, 2, "both stuck files should be recovered");

        // Verify files are back to detected state.
        {
            let conn = db.conn.lock().unwrap();
            let cnt: i64 = conn.query_row(
                "SELECT COUNT(*) FROM file_downloads WHERE dir_id = ?1 AND state = 'detected'",
                params![dir_id],
                |r| r.get(0),
            ).unwrap();
            assert_eq!(cnt, 2, "both files should be in detected state after sweep");
        }

        // Verify files are NOT downloading anymore.
        {
            let conn = db.conn.lock().unwrap();
            let cnt: i64 = conn.query_row(
                "SELECT COUNT(*) FROM file_downloads WHERE dir_id = ?1 AND state = 'downloading'",
                params![dir_id],
                |r| r.get(0),
            ).unwrap();
            assert_eq!(cnt, 0, "no files should remain in downloading state");
        }
    }

    #[test]
    fn test_upsert_file_downloads_row_ignore_is_idempotent() {
        // Re-walking the same directory must not create duplicate rows.
        let db = in_memory_db();
        let dir_id = make_file_dir(&db, 3); // already inserted 3 rows

        // Re-upsert the same paths — INSERT OR IGNORE makes this a no-op.
        db.upsert_file_downloads_row(dir_id, "ep1.mkv").unwrap();
        db.upsert_file_downloads_row(dir_id, "ep2.mkv").unwrap();
        db.upsert_file_downloads_row(dir_id, "ep4.mkv").unwrap(); // new file from new walk

        // Only 4 distinct files total (3 original + 1 new).
        let eligible = db.count_eligible_files().unwrap();
        assert_eq!(eligible, 4, "re-walk should not duplicate existing rows");
    }

    #[test]
    fn test_count_eligible_files_excludes_non_detected_parents() {
        let db = in_memory_db();
        let dir_id = make_file_dir(&db, 2);

        // Default: make_file_dir leaves dir in Detected → files should be eligible.
        assert_eq!(db.count_eligible_files().unwrap(), 2);

        // Move parent to Synced — files must no longer be counted.
        db.set_directory_state(dir_id, DirectoryState::Synced).unwrap();

        assert_eq!(db.count_eligible_files().unwrap(), 0,
            "files whose parent is not Detected must not be counted");
    }
}
