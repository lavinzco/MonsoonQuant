//! Output Path Isolation & Alias / Hardlink / Symlink / SQLite-Sidecar Guard.
//!
//! Prevents any writable output (`--shadow-db`, `--report-json`, `--report-md`, cutover lease DBs)
//! from aliasing, overwriting, or sidecar-mutating any protected read-only input (such as a legacy
//! SQLite database or its `-wal` / `-shm` / `-journal` sidecars) via:
//! - Lexical & canonical path normalization (case-insensitive on Windows),
//! - OS-level file identity comparison (`(volume_serial, file_index)` on Windows via
//!   `GetFileInformationByHandle`, `(dev, ino)` on Unix) + hardlink count (`nlink`) & reparse-point checks,
//! - Atomic kernel-level exclusive file creation (`OpenOptions::create_new(true)`) to eliminate
//!   TOCTOU replacement races and pre-planted hardlink poisoning.

use crate::model::CoreError;
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Component, Path, PathBuf};

/// Platform-specific unique file identity (volume/device + file index/inode).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileIdentity {
    pub device_id: u64,
    pub file_id: u64,
    pub link_count: u64,
    pub is_reparse_or_symlink: bool,
}

#[cfg(windows)]
mod os_id {
    use super::FileIdentity;
    use std::fs::File;
    use std::os::windows::io::AsRawHandle;
    use std::path::Path;

    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;

    #[repr(C)]
    struct ByHandleFileInformation {
        file_attributes: u32,
        creation_time: [u32; 2],
        last_access_time: [u32; 2],
        last_write_time: [u32; 2],
        volume_serial_number: u32,
        file_size_high: u32,
        file_size_low: u32,
        number_of_links: u32,
        file_index_high: u32,
        file_index_low: u32,
    }

    extern "system" {
        fn GetFileInformationByHandle(
            h_file: *mut std::ffi::c_void,
            lp_file_information: *mut ByHandleFileInformation,
        ) -> i32;
    }

    pub fn from_file(file: &File) -> std::io::Result<FileIdentity> {
        let mut info = ByHandleFileInformation {
            file_attributes: 0,
            creation_time: [0; 2],
            last_access_time: [0; 2],
            last_write_time: [0; 2],
            volume_serial_number: 0,
            file_size_high: 0,
            file_size_low: 0,
            number_of_links: 0,
            file_index_high: 0,
            file_index_low: 0,
        };
        let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        let file_id = ((info.file_index_high as u64) << 32) | (info.file_index_low as u64);
        Ok(FileIdentity {
            device_id: info.volume_serial_number as u64,
            file_id,
            link_count: info.number_of_links as u64,
            is_reparse_or_symlink: (info.file_attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0,
        })
    }

    pub fn is_symlink_or_reparse(path: &Path) -> bool {
        use std::os::windows::fs::MetadataExt;
        match std::fs::symlink_metadata(path) {
            Ok(meta) => {
                meta.file_type().is_symlink()
                    || (meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT) != 0
            }
            Err(_) => false,
        }
    }
}

#[cfg(unix)]
mod os_id {
    use super::FileIdentity;
    use std::fs::File;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;

    pub fn from_file(file: &File) -> std::io::Result<FileIdentity> {
        let meta = file.metadata()?;
        Ok(FileIdentity {
            device_id: meta.dev(),
            file_id: meta.ino(),
            link_count: meta.nlink(),
            is_reparse_or_symlink: meta.file_type().is_symlink(),
        })
    }

    pub fn is_symlink_or_reparse(path: &Path) -> bool {
        std::fs::symlink_metadata(path)
            .map(|m| m.file_type().is_symlink())
            .unwrap_or(false)
    }
}

pub fn file_identity_from_handle(file: &File) -> std::io::Result<FileIdentity> {
    os_id::from_file(file)
}

pub fn file_identity_if_exists(path: &Path) -> Option<FileIdentity> {
    let f = File::open(path).ok()?;
    os_id::from_file(&f).ok()
}

/// Normalize a path into a canonical comparison key (resolving existing ancestors + cleaning `.`/`..`
/// and lowercasing on Windows for case-insensitive NTFS equivalence).
pub fn normalize_path_key(path: &Path) -> Result<String, CoreError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| CoreError::Storage(format!("resolve cwd: {e}")))?
            .join(path)
    };

    // Clean lexical `.` / `..` components first.
    let mut cleaned = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                cleaned.pop();
            }
            other => cleaned.push(other.as_os_str()),
        }
    }

    // Resolve the deepest existing ancestor via `canonicalize` so symlinks/subst/8.3 aliases resolve.
    let resolved = if cleaned.exists() {
        std::fs::canonicalize(&cleaned).unwrap_or(cleaned)
    } else {
        let mut tail: Vec<std::ffi::OsString> = Vec::new();
        let mut cur = cleaned.as_path();
        loop {
            if cur.exists() {
                let mut base = std::fs::canonicalize(cur).unwrap_or_else(|_| cur.to_path_buf());
                for seg in tail.into_iter().rev() {
                    base.push(seg);
                }
                break base;
            }
            match (cur.file_name(), cur.parent()) {
                (Some(name), Some(parent)) => {
                    tail.push(name.to_os_string());
                    cur = parent;
                }
                _ => break cleaned,
            }
        }
    };

    #[allow(unused_mut)]
    let mut s = resolved.to_string_lossy().to_string();
    #[cfg(windows)]
    {
        if let Some(stripped) = s.strip_prefix(r"\\?\") {
            s = stripped.to_string();
        }
        s = s.replace('/', "\\").to_ascii_lowercase();
    }
    Ok(s)
}

/// Append SQLite sidecar suffixes (`-wal`, `-shm`, `-journal`) to a DB path.
pub fn sqlite_sidecar_paths(db_path: &Path) -> [PathBuf; 3] {
    let base = db_path.as_os_str();
    let mk = |suffix: &str| {
        let mut s = base.to_os_string();
        s.push(suffix);
        PathBuf::from(s)
    };
    [mk("-wal"), mk("-shm"), mk("-journal")]
}

/// Tracks all protected input files (and their SQLite sidecars) and claimed output paths so no
/// output can alias, overwrite, or poison any protected file.
#[derive(Debug, Default)]
pub struct OutputPathGuard {
    protected_keys: HashSet<String>,
    protected_file_ids: HashSet<(u64, u64)>,
    claimed_output_keys: HashSet<String>,
}

impl OutputPathGuard {
    pub fn new() -> Self {
        Self::default()
    }

    /// Protect an input file (e.g., `--config`, `--stream`, `--legacy-summary`).
    pub fn protect_input(&mut self, path: &Path) -> Result<(), CoreError> {
        let key = normalize_path_key(path)?;
        self.protected_keys.insert(key);
        if let Some(id) = file_identity_if_exists(path) {
            self.protected_file_ids.insert((id.device_id, id.file_id));
        }
        Ok(())
    }

    /// Protect a read-only SQLite database AND all of its SQLite sidecars (`-wal`, `-shm`, `-journal`).
    pub fn protect_readonly_sqlite(&mut self, db_path: &Path) -> Result<(), CoreError> {
        self.protect_input(db_path)?;
        for sidecar in sqlite_sidecar_paths(db_path) {
            self.protect_input(&sidecar)?;
        }
        Ok(())
    }

    fn check_not_protected(&self, path: &Path, label: &str) -> Result<String, CoreError> {
        let key = normalize_path_key(path)?;
        if self.protected_keys.contains(&key) {
            return Err(CoreError::InvariantViolation(format!(
                "PATH_ISOLATION_REJECTED: {label} '{}' aliases a protected read-only input or SQLite sidecar",
                path.display()
            )));
        }
        if self.claimed_output_keys.contains(&key) {
            return Err(CoreError::InvariantViolation(format!(
                "PATH_ISOLATION_REJECTED: {label} '{}' collides with another output path",
                path.display()
            )));
        }
        if os_id::is_symlink_or_reparse(path) {
            return Err(CoreError::InvariantViolation(format!(
                "PATH_ISOLATION_REJECTED: {label} '{}' is a symlink or reparse point",
                path.display()
            )));
        }
        if let Some(id) = file_identity_if_exists(path) {
            if self
                .protected_file_ids
                .contains(&(id.device_id, id.file_id))
            {
                return Err(CoreError::InvariantViolation(format!(
                    "PATH_ISOLATION_REJECTED: {label} '{}' shares OS file identity (hardlink/alias) with a protected input",
                    path.display()
                )));
            }
            if id.link_count > 1 {
                return Err(CoreError::InvariantViolation(format!(
                    "PATH_ISOLATION_REJECTED: {label} '{}' has link_count={} (hardlink refused)",
                    path.display(),
                    id.link_count
                )));
            }
        }
        Ok(key)
    }

    /// Pre-validate a planned output path before creating any sibling outputs (like `--shadow-db`).
    /// Does NOT claim the key yet (final exclusive write/create still enforces kernel `create_new`).
    pub fn prevalidate_output_path(&self, out_path: &Path, label: &str) -> Result<(), CoreError> {
        let _ = self.check_not_protected(out_path, label)?;
        if out_path.exists() || os_id::is_symlink_or_reparse(out_path) {
            return Err(CoreError::InvariantViolation(format!(
                "PATH_ISOLATION_REJECTED: {label} '{}' already exists or is a symlink/reparse point",
                out_path.display()
            )));
        }
        Ok(())
    }

    /// Exclusively create and write a report file (`create_new(true)`), verifying the opened handle
    /// is a brand-new single-link non-reparse file that does not share identity with any protected input.
    pub fn write_exclusive_file(
        &mut self,
        out_path: &Path,
        label: &str,
        bytes: &[u8],
    ) -> Result<(), CoreError> {
        let key = self.check_not_protected(out_path, label)?;
        if let Some(parent) = out_path.parent() {
            if !parent.as_os_str().is_empty() && !parent.exists() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    CoreError::Storage(format!("create parent dir for {label}: {e}"))
                })?;
            }
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(out_path)
            .map_err(|e| {
                CoreError::InvariantViolation(format!(
                    "PATH_ISOLATION_REJECTED: {label} '{}' failed exclusive create_new: {e}",
                    out_path.display()
                ))
            })?;

        let id = file_identity_from_handle(&file)
            .map_err(|e| CoreError::Storage(format!("inspect created handle for {label}: {e}")))?;
        if id.is_reparse_or_symlink
            || id.link_count != 1
            || self
                .protected_file_ids
                .contains(&(id.device_id, id.file_id))
        {
            drop(file);
            let _ = std::fs::remove_file(out_path);
            return Err(CoreError::InvariantViolation(format!(
                "PATH_ISOLATION_REJECTED: created handle for {label} '{}' violated single-link isolation (links={}, reparse={})",
                out_path.display(),
                id.link_count,
                id.is_reparse_or_symlink
            )));
        }

        file.write_all(bytes)
            .and_then(|_| file.sync_all())
            .map_err(|e| {
                CoreError::Storage(format!("write {label} '{}': {e}", out_path.display()))
            })?;
        self.claimed_output_keys.insert(key);
        Ok(())
    }

    /// Reserve and exclusively pre-create a brand-new isolated SQLite DB path (and verify none of
    /// its `-wal`/`-shm`/`-journal` sidecars exist or alias any protected input) BEFORE SQLite opens it!
    pub fn prepare_exclusive_sqlite_path(
        &mut self,
        db_path: &Path,
        label: &str,
    ) -> Result<(), CoreError> {
        let key = self.check_not_protected(db_path, label)?;
        let sidecars = sqlite_sidecar_paths(db_path);
        let mut sidecar_keys = Vec::with_capacity(3);
        for sc in &sidecars {
            let sc_key = self.check_not_protected(sc, &format!("{label}_sidecar"))?;
            if sc.exists() || os_id::is_symlink_or_reparse(sc) {
                return Err(CoreError::InvariantViolation(format!(
                    "PATH_ISOLATION_REJECTED: SQLite sidecar '{}' already exists before exclusive create",
                    sc.display()
                )));
            }
            sidecar_keys.push(sc_key);
        }

        if let Some(parent) = db_path.parent() {
            if !parent.as_os_str().is_empty() && !parent.exists() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    CoreError::Storage(format!("create parent dir for {label}: {e}"))
                })?;
            }
        }

        // Atomic kernel-level exclusive creation: fails immediately on existing files, hardlinks, or symlinks!
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(db_path)
            .map_err(|e| {
                CoreError::InvariantViolation(format!(
                    "PATH_ISOLATION_REJECTED: {label} '{}' failed exclusive create_new: {e}",
                    db_path.display()
                ))
            })?;
        let id = file_identity_from_handle(&file).map_err(|e| {
            CoreError::Storage(format!("inspect created sqlite handle for {label}: {e}"))
        })?;
        if id.is_reparse_or_symlink
            || id.link_count != 1
            || self
                .protected_file_ids
                .contains(&(id.device_id, id.file_id))
        {
            drop(file);
            let _ = std::fs::remove_file(db_path);
            return Err(CoreError::InvariantViolation(format!(
                "PATH_ISOLATION_REJECTED: created sqlite handle for {label} '{}' violated isolation",
                db_path.display()
            )));
        }
        drop(file);

        self.claimed_output_keys.insert(key);
        for sk in sidecar_keys {
            self.claimed_output_keys.insert(sk);
        }
        Ok(())
    }
}

/// How an `IsolatedSqliteSnapshot` guaranteed cross-file WAL/DB consistency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteSnapshotMode {
    /// Live WAL database with existing `-wal` + `-shm`: snapshotted atomically via SQLite
    /// Online Backup API (`sqlite3_backup`) under WAL MVCC read-mark isolation (immune to
    /// concurrent `PRAGMA wal_checkpoint(TRUNCATE)` and concurrent commits; zero new source sidecars).
    OnlineConsistentBackup,
    /// Offline/static database without live `-shm`: pure OS file copy bracketed by full pre/post
    /// SHA-256 + sidecar-set freeze verification (zero SQLite access to source dir -> zero `-wal`/`-shm`
    /// creation; any concurrent write/checkpoint mutation fails closed immediately).
    FreezeVerifiedStaticCopy,
}

/// Isolated temporary read-only consistent snapshot of a legacy SQLite database created without
/// ever polluting the source directory with new `-wal`/`-shm` sidecars and without ever suffering
/// torn reads from concurrent WAL writes or `PRAGMA wal_checkpoint(TRUNCATE)`!
/// Automatically cleaned up on `Drop`.
pub struct IsolatedSqliteSnapshot {
    _temp_dir: tempfile::TempDir,
    snapshot_db_path: PathBuf,
    source_sha256_hex: String,
    mode: SqliteSnapshotMode,
}

impl IsolatedSqliteSnapshot {
    fn read_optional_bytes_and_sha(path: &Path) -> Result<Option<(Vec<u8>, String)>, CoreError> {
        if !path.exists() {
            return Ok(None);
        }
        let bytes = std::fs::read(path)
            .map_err(|e| CoreError::Storage(format!("read sqlite file {}: {e}", path.display())))?;
        let digest = sha256_hex(&bytes);
        Ok(Some((bytes, digest)))
    }

    fn verify_sqlite_integrity(conn: &rusqlite::Connection, label: &Path) -> Result<(), CoreError> {
        let mut stmt = conn.prepare("PRAGMA integrity_check").map_err(|e| {
            CoreError::InvariantViolation(format!(
                "SQLITE_SNAPSHOT_INTEGRITY_FAILED: prepare integrity_check on {}: {e}",
                label.display()
            ))
        })?;
        let rows: Vec<String> = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .map_err(|e| {
                CoreError::InvariantViolation(format!(
                    "SQLITE_SNAPSHOT_INTEGRITY_FAILED: query integrity_check on {}: {e}",
                    label.display()
                ))
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| {
                CoreError::InvariantViolation(format!(
                    "SQLITE_SNAPSHOT_INTEGRITY_FAILED: read integrity_check on {}: {e}",
                    label.display()
                ))
            })?;
        if rows.len() != 1 || !rows[0].eq_ignore_ascii_case("ok") {
            return Err(CoreError::InvariantViolation(format!(
                "SQLITE_SNAPSHOT_INTEGRITY_FAILED: {} failed integrity_check: {:?}",
                label.display(),
                rows
            )));
        }
        Ok(())
    }

    fn take_online_consistent_backup(
        src_db: &Path,
        snapshot_db_path: &Path,
    ) -> Result<String, CoreError> {
        use rusqlite::{backup, Connection, ErrorCode, OpenFlags};
        use std::time::{Duration, Instant};

        let src_conn = Connection::open_with_flags(
            src_db,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|e| {
            CoreError::Storage(format!(
                "SQLITE_SNAPSHOT_CONSISTENCY_FAILED: open readonly live WAL {}: {e}",
                src_db.display()
            ))
        })?;
        src_conn
            .busy_timeout(Duration::from_millis(5_000))
            .map_err(|e| CoreError::Storage(format!("busy_timeout on source db: {e}")))?;
        src_conn
            .execute_batch("PRAGMA query_only = ON;")
            .map_err(|e| CoreError::Storage(format!("set query_only on source db: {e}")))?;

        let mut dst_conn = Connection::open(snapshot_db_path).map_err(|e| {
            CoreError::Storage(format!(
                "open isolated backup target {}: {e}",
                snapshot_db_path.display()
            ))
        })?;
        dst_conn
            .execute_batch("PRAGMA journal_mode = DELETE; PRAGMA synchronous = OFF;")
            .map_err(|e| CoreError::Storage(format!("configure backup target: {e}")))?;

        {
            let backup = backup::Backup::new(&src_conn, &mut dst_conn).map_err(|e| {
                CoreError::InvariantViolation(format!(
                    "SQLITE_SNAPSHOT_CONSISTENCY_FAILED: init sqlite3_backup for {}: {e}",
                    src_db.display()
                ))
            })?;
            const PAGES_PER_STEP: i32 = 256;
            const MAX_STEPS: usize = 20_000;
            const MAX_ELAPSED: Duration = Duration::from_secs(15);
            let started = Instant::now();
            let mut steps = 0usize;
            loop {
                match backup.step(PAGES_PER_STEP) {
                    Ok(backup::StepResult::Done) => break,
                    Ok(backup::StepResult::More) => {
                        steps += 1;
                        if steps >= MAX_STEPS || started.elapsed() >= MAX_ELAPSED {
                            return Err(CoreError::InvariantViolation(format!(
                                "SQLITE_SNAPSHOT_CONSISTENCY_FAILED: live WAL db '{}' remained unfrozen/busy past backup budget",
                                src_db.display()
                            )));
                        }
                    }
                    Ok(backup::StepResult::Busy) | Ok(backup::StepResult::Locked) => {
                        steps += 1;
                        if steps >= MAX_STEPS || started.elapsed() >= MAX_ELAPSED {
                            return Err(CoreError::InvariantViolation(format!(
                                "SQLITE_SNAPSHOT_CONSISTENCY_FAILED: live WAL db '{}' remained locked/contended during consistent backup",
                                src_db.display()
                            )));
                        }
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    Ok(_) => {
                        steps += 1;
                        if steps >= MAX_STEPS || started.elapsed() >= MAX_ELAPSED {
                            return Err(CoreError::InvariantViolation(format!(
                                "SQLITE_SNAPSHOT_CONSISTENCY_FAILED: backup step budget exceeded for '{}'",
                                src_db.display()
                            )));
                        }
                    }
                    Err(rusqlite::Error::SqliteFailure(err, _))
                        if err.code == ErrorCode::DatabaseBusy
                            || err.code == ErrorCode::DatabaseLocked =>
                    {
                        steps += 1;
                        if steps >= MAX_STEPS || started.elapsed() >= MAX_ELAPSED {
                            return Err(CoreError::InvariantViolation(format!(
                                "SQLITE_SNAPSHOT_CONSISTENCY_FAILED: live WAL db '{}' stayed busy during backup ({err})",
                                src_db.display()
                            )));
                        }
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    Err(e) => {
                        return Err(CoreError::InvariantViolation(format!(
                            "SQLITE_SNAPSHOT_CONSISTENCY_FAILED: sqlite3_backup failed for {}: {e}",
                            src_db.display()
                        )));
                    }
                }
            }
        }
        drop(src_conn);

        Self::verify_sqlite_integrity(&dst_conn, snapshot_db_path)?;
        drop(dst_conn);

        let consistent_bytes = std::fs::read(snapshot_db_path).map_err(|e| {
            CoreError::Storage(format!(
                "read verified backup snapshot {}: {e}",
                snapshot_db_path.display()
            ))
        })?;
        Ok(sha256_hex(&consistent_bytes))
    }

    pub fn from_readonly_source(src_db: &Path) -> Result<Self, CoreError> {
        if !src_db.exists() {
            return Err(CoreError::Storage(format!(
                "readonly source db {} does not exist",
                src_db.display()
            )));
        }

        let temp_dir = tempfile::Builder::new()
            .prefix("tc_ro_sqlite_snap_")
            .tempdir()
            .map_err(|e| CoreError::Storage(format!("create isolated snapshot dir: {e}")))?;
        let snapshot_db_path = temp_dir.path().join("snapshot.db");

        let [src_wal, src_shm, src_journal] = sqlite_sidecar_paths(src_db);

        // Path 1: Live WAL database where BOTH `-wal` and `-shm` already exist on disk.
        // SQLite Online Backup API takes an ACID MVCC snapshot without creating any new source sidecars!
        if src_wal.exists() && src_shm.exists() {
            let consistent_sha = Self::take_online_consistent_backup(src_db, &snapshot_db_path)?;
            return Ok(Self {
                _temp_dir: temp_dir,
                snapshot_db_path,
                source_sha256_hex: consistent_sha,
                mode: SqliteSnapshotMode::OnlineConsistentBackup,
            });
        }

        // Path 2: Static/frozen database without live `-shm`.
        // NEVER let SQLite open `src_db` directly (prevents creating `-wal`/`-shm` in source dir!).
        // Instead, copy via pure OS reads bracketed by strict pre/post SHA-256 & sidecar-set freeze verification.
        let pre_shm_exists = src_shm.exists();
        let pre_db_bytes = std::fs::read(src_db).map_err(|e| {
            CoreError::Storage(format!("read readonly source db {}: {e}", src_db.display()))
        })?;
        let pre_db_sha = sha256_hex(&pre_db_bytes);
        let pre_wal = Self::read_optional_bytes_and_sha(&src_wal)?;
        let pre_journal = Self::read_optional_bytes_and_sha(&src_journal)?;

        // If `-shm` appeared concurrently during Pass 0, refuse immediately!
        if pre_shm_exists || src_shm.exists() {
            return Err(CoreError::InvariantViolation(format!(
                "SQLITE_SNAPSHOT_CONCURRENT_MUTATION: live -shm sidecar appeared for '{}' during static copy; freeze source writer or retry",
                src_db.display()
            )));
        }

        std::fs::write(&snapshot_db_path, &pre_db_bytes).map_err(|e| {
            CoreError::Storage(format!(
                "write isolated snapshot {}: {e}",
                snapshot_db_path.display()
            ))
        })?;
        let [dst_wal, _dst_shm, dst_journal] = sqlite_sidecar_paths(&snapshot_db_path);
        let mut copied_sidecar = false;
        if let Some((ref wal_bytes, _)) = pre_wal {
            std::fs::write(&dst_wal, wal_bytes).map_err(|e| {
                CoreError::Storage(format!(
                    "write isolated sqlite wal {}: {e}",
                    dst_wal.display()
                ))
            })?;
            copied_sidecar = true;
        }
        if let Some((ref j_bytes, _)) = pre_journal {
            std::fs::write(&dst_journal, j_bytes).map_err(|e| {
                CoreError::Storage(format!(
                    "write isolated sqlite journal {}: {e}",
                    dst_journal.display()
                ))
            })?;
            copied_sidecar = true;
        }

        // Post-copy freeze verification: re-read source DB & ALL sidecars and verify exact byte-for-byte stability!
        let post_db_bytes = std::fs::read(src_db).map_err(|e| {
            CoreError::Storage(format!(
                "re-read source db {} for freeze verification: {e}",
                src_db.display()
            ))
        })?;
        let post_db_sha = sha256_hex(&post_db_bytes);
        let post_wal = Self::read_optional_bytes_and_sha(&src_wal)?;
        let post_journal = Self::read_optional_bytes_and_sha(&src_journal)?;
        let post_shm_exists = src_shm.exists();

        if post_db_sha != pre_db_sha
            || post_shm_exists
            || post_wal.as_ref().map(|(_, h)| h) != pre_wal.as_ref().map(|(_, h)| h)
            || post_journal.as_ref().map(|(_, h)| h) != pre_journal.as_ref().map(|(_, h)| h)
        {
            return Err(CoreError::InvariantViolation(format!(
                "SQLITE_SNAPSHOT_CONCURRENT_MUTATION: source database '{}' or its WAL/SHM/journal sidecar changed during read-only snapshot; refusing torn state",
                src_db.display()
            )));
        }

        // Materialize any copied static WAL/journal into the PRIVATE temp snapshot and verify integrity.
        let final_sha = if copied_sidecar {
            let conn = rusqlite::Connection::open(&snapshot_db_path).map_err(|e| {
                CoreError::InvariantViolation(format!(
                    "SQLITE_SNAPSHOT_INTEGRITY_FAILED: open isolated static copy {}: {e}",
                    snapshot_db_path.display()
                ))
            })?;
            conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE;")
                .map_err(|e| {
                    CoreError::InvariantViolation(format!(
                        "SQLITE_SNAPSHOT_INTEGRITY_FAILED: consolidate isolated WAL copy {}: {e}",
                        snapshot_db_path.display()
                    ))
                })?;
            Self::verify_sqlite_integrity(&conn, &snapshot_db_path)?;
            drop(conn);
            let materialized = std::fs::read(&snapshot_db_path).map_err(|e| {
                CoreError::Storage(format!(
                    "read materialized snapshot {}: {e}",
                    snapshot_db_path.display()
                ))
            })?;
            sha256_hex(&materialized)
        } else {
            let conn = rusqlite::Connection::open_with_flags(
                &snapshot_db_path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .map_err(|e| {
                CoreError::InvariantViolation(format!(
                    "SQLITE_SNAPSHOT_INTEGRITY_FAILED: open isolated copy {}: {e}",
                    snapshot_db_path.display()
                ))
            })?;
            conn.execute_batch("PRAGMA query_only = ON;")
                .map_err(|e| CoreError::Storage(e.to_string()))?;
            Self::verify_sqlite_integrity(&conn, &snapshot_db_path)?;
            pre_db_sha
        };

        Ok(Self {
            _temp_dir: temp_dir,
            snapshot_db_path,
            source_sha256_hex: final_sha,
            mode: SqliteSnapshotMode::FreezeVerifiedStaticCopy,
        })
    }

    pub fn path(&self) -> &Path {
        &self.snapshot_db_path
    }

    pub fn source_sha256_hex(&self) -> &str {
        &self.source_sha256_hex
    }

    pub fn mode(&self) -> SqliteSnapshotMode {
        self.mode
    }
}

/// Pure-Rust FIPS 180-4 SHA-256 hex digest (zero external crate dependencies; `--offline` safe).
pub fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(((data.len() + 9 + 63) / 64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(64);
    for word in h {
        use std::fmt::Write;
        let _ = write!(&mut out, "{word:08x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn guard_rejects_same_path_hardlink_and_sqlite_sidecar_aliases() {
        let dir = tempdir().unwrap();
        let legacy = dir.path().join("legacy.db");
        std::fs::write(&legacy, b"SQLite format 3\0protected").unwrap();
        let hardlink = dir.path().join("legacy_hardlink.db");
        std::fs::hard_link(&legacy, &hardlink).unwrap();

        let mut guard = OutputPathGuard::new();
        guard.protect_readonly_sqlite(&legacy).unwrap();

        // 1. Direct overwrite of legacy DB rejected:
        assert!(guard
            .write_exclusive_file(&legacy, "report", b"{}")
            .is_err());
        // 2. Hardlink overwrite of legacy DB rejected:
        assert!(guard
            .write_exclusive_file(&hardlink, "report", b"{}")
            .is_err());
        // 3. Hardlink as shadow SQLite DB rejected:
        assert!(guard
            .prepare_exclusive_sqlite_path(&hardlink, "shadow_db")
            .is_err());
        // 4. Non-existent SQLite sidecar (`legacy.db-wal`) rejected:
        let wal_alias = dir.path().join("legacy.db-wal");
        assert!(guard
            .write_exclusive_file(&wal_alias, "report", b"{}")
            .is_err());
        // 5. Relative `sub/../legacy.db` and case-variant `LEGACY.DB` aliases rejected:
        let rel_alias = dir.path().join("sub").join("..").join("legacy.db");
        assert!(guard
            .write_exclusive_file(&rel_alias, "report_rel", b"{}")
            .is_err());
        #[cfg(windows)]
        {
            let upper_alias = dir.path().join("LEGACY.DB");
            assert!(guard
                .write_exclusive_file(&upper_alias, "report_case", b"{}")
                .is_err());
        }
        // 6. Pre-planted sidecar hardlink (`poison.db-wal` -> `legacy.db`) rejected BEFORE SQLite opens `poison.db`!
        let poison_db = dir.path().join("poison.db");
        let poison_wal = dir.path().join("poison.db-wal");
        std::fs::hard_link(&legacy, &poison_wal).unwrap();
        assert!(guard
            .prepare_exclusive_sqlite_path(&poison_db, "shadow_db_poisoned_wal")
            .is_err());
        assert!(!poison_db.exists());
        // 7. Fresh isolated output succeeds, and a second write to the same target fails (create_new):
        let fresh = dir.path().join("isolated_report.json");
        guard
            .write_exclusive_file(&fresh, "report", b"{\"ok\":true}")
            .unwrap();
        assert!(guard
            .write_exclusive_file(&fresh, "report2", b"{}")
            .is_err());

        // Legacy file bytes strictly unchanged:
        assert_eq!(
            std::fs::read(&legacy).unwrap(),
            b"SQLite format 3\0protected"
        );
    }

    #[test]
    fn isolated_sqlite_snapshot_creates_zero_wal_or_shm_sidecars_in_source_dir() {
        let dir = tempdir().unwrap();
        let waldb = dir.path().join("waldb");
        {
            let conn = rusqlite::Connection::open(&waldb).unwrap();
            conn.execute_batch(
                "PRAGMA journal_mode = WAL; CREATE TABLE t(x INT); INSERT INTO t VALUES (42);",
            )
            .unwrap();
        }
        // Remove any leftover sidecars after clean close, mirroring probe.py's WAL DB without sidecars.
        for sc in sqlite_sidecar_paths(&waldb) {
            let _ = std::fs::remove_file(&sc);
        }
        let before_entries: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(before_entries, vec!["waldb".to_string()]);

        let snap = IsolatedSqliteSnapshot::from_readonly_source(&waldb).unwrap();
        let conn = rusqlite::Connection::open_with_flags(
            snap.path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .unwrap();
        let v: i64 = conn.query_row("SELECT x FROM t", [], |r| r.get(0)).unwrap();
        assert_eq!(v, 42);
        drop(conn);
        drop(snap);

        // Source directory MUST STILL contain ONLY `waldb` (ZERO `-wal` / `-shm` created!).
        let after_entries: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(after_entries, vec!["waldb".to_string()]);
    }
}
