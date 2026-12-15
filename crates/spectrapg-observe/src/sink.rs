use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
#[cfg(test)]
use std::time::{SystemTime, UNIX_EPOCH};

const DEFAULT_MAX_FILE_BYTES: u64 = 50 * 1024 * 1024; // 50 MiB
const MIN_MAX_FILE_BYTES: u64 = 64 * 1024; // 64 KiB
const DEFAULT_MAX_FILES: usize = 5;

/// Output destination for optional off-hot-path structured query logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogSinkMode {
    /// No external log sink (in-memory ring buffer only).
    #[default]
    None,
    /// Emit one compact JSON object per line to stdout (12-factor container-native).
    StdoutJsonl,
    /// Write compact JSONL to a size- and count-bounded rotating local file.
    RotatingFile,
}

impl LogSinkMode {
    pub fn from_str_lossy(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "none" | "off" | "disabled" => Some(Self::None),
            "stdout_jsonl" | "stdout" | "jsonl" => Some(Self::StdoutJsonl),
            "rotating_file" | "file" => Some(Self::RotatingFile),
            _ => None,
        }
    }
}

/// Which queries are forwarded to the optional external log sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogSinkFilter {
    /// Only emit slow queries and queries that returned a PostgreSQL error (default).
    #[default]
    SlowAndErrors,
    /// Emit every query admitted by `observability.capture_mode`.
    Captured,
}

impl LogSinkFilter {
    pub fn from_str_lossy(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "slow_and_errors" | "slow" | "errors" => Some(Self::SlowAndErrors),
            "captured" | "all" => Some(Self::Captured),
            _ => None,
        }
    }
}

fn default_max_file_bytes() -> u64 {
    DEFAULT_MAX_FILE_BYTES
}

fn default_max_files() -> usize {
    DEFAULT_MAX_FILES
}

/// Configuration for the optional off-hot-path structured query log sink.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogSinkConfig {
    #[serde(default)]
    pub mode: LogSinkMode,
    #[serde(default)]
    pub filter: LogSinkFilter,
    #[serde(default)]
    pub file_path: String,
    #[serde(default = "default_max_file_bytes")]
    pub max_file_bytes: u64,
    #[serde(default = "default_max_files")]
    pub max_files: usize,
}

impl Default for LogSinkConfig {
    fn default() -> Self {
        Self {
            mode: LogSinkMode::None,
            filter: LogSinkFilter::SlowAndErrors,
            file_path: String::new(),
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            max_files: DEFAULT_MAX_FILES,
        }
    }
}

/// Sanitizes a database name for safe inclusion in a filename (no path traversal or separators).
pub fn sanitize_db_filename_component(db_name: &str) -> String {
    let sanitized: String = db_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = sanitized.trim_matches('_');
    if trimmed.is_empty() {
        "default".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Resolves an isolated per-database log file path.
///
/// - If `template` contains `{db}`, substitutes the sanitized database name.
/// - Otherwise, if `multi_db` is true, inserts `.<db>` before the file extension so isolated
///   databases never collide on the same file or rotation state.
pub fn resolve_log_file_path(template: &str, db_name: &str, multi_db: bool) -> PathBuf {
    let safe_db = sanitize_db_filename_component(db_name);
    if template.contains("{db}") {
        return PathBuf::from(template.replace("{db}", &safe_db));
    }
    let path = PathBuf::from(template);
    if !multi_db {
        return path;
    }
    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("queries");
    let ext = path.extension().and_then(|e| e.to_str());
    let file_name = match ext {
        Some(ext) if !ext.is_empty() => format!("{}.{}.{}", stem, safe_db, ext),
        _ => format!("{}.{}", stem, safe_db),
    };
    parent.join(file_name)
}

/// Pure-Rust size- and file-count-bounded rotating file writer with `0600` Unix permissions.
pub struct RotatingFileWriter {
    base_path: PathBuf,
    max_file_bytes: u64,
    max_files: usize,
    file: Option<File>,
    current_bytes: u64,
}

impl RotatingFileWriter {
    pub fn new(base_path: PathBuf, max_file_bytes: u64, max_files: usize) -> Self {
        Self {
            base_path,
            max_file_bytes: max_file_bytes.max(MIN_MAX_FILE_BYTES),
            max_files: max_files.max(1),
            file: None,
            current_bytes: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(base_path: PathBuf, max_file_bytes: u64, max_files: usize) -> Self {
        Self {
            base_path,
            max_file_bytes: max_file_bytes.max(64),
            max_files: max_files.max(1),
            file: None,
            current_bytes: 0,
        }
    }

    pub fn base_path(&self) -> &Path {
        &self.base_path
    }

    fn open_active(&mut self) -> io::Result<()> {
        if let Some(parent) = self.base_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let file = open_restricted_append(&self.base_path)?;
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        self.current_bytes = len;
        self.file = Some(file);
        Ok(())
    }

    fn rotated_path(&self, index: usize) -> PathBuf {
        let mut os = self.base_path.as_os_str().to_os_string();
        os.push(format!(".{}", index));
        PathBuf::from(os)
    }

    fn rotate(&mut self) -> io::Result<()> {
        if let Some(mut f) = self.file.take() {
            let _ = f.flush();
        }
        if self.max_files <= 1 {
            // Single-file cap: truncate active file in place.
            let file = open_restricted_truncate(&self.base_path)?;
            self.file = Some(file);
            self.current_bytes = 0;
            return Ok(());
        }

        // Remove oldest backup if present (keep base + .1 .. .(max_files - 1))
        let oldest = self.rotated_path(self.max_files - 1);
        if oldest.exists() {
            let _ = fs::remove_file(&oldest);
        }

        // Shift .(i) -> .(i + 1) from oldest down to .1
        for i in (1..self.max_files - 1).rev() {
            let src = self.rotated_path(i);
            let dst = self.rotated_path(i + 1);
            if src.exists() {
                let _ = fs::rename(&src, &dst);
            }
        }

        // Rename active base file -> .1
        if self.base_path.exists() {
            let first_backup = self.rotated_path(1);
            fs::rename(&self.base_path, &first_backup)?;
        }

        let file = open_restricted_append(&self.base_path)?;
        self.file = Some(file);
        self.current_bytes = 0;
        Ok(())
    }

    pub fn write_line(&mut self, line: &[u8]) -> io::Result<()> {
        if self.file.is_none() {
            self.open_active()?;
        }
        let incoming = (line.len() + 1) as u64;
        if self.current_bytes > 0 && self.current_bytes.saturating_add(incoming) > self.max_file_bytes
        {
            self.rotate()?;
        }
        if let Some(ref mut f) = self.file {
            f.write_all(line)?;
            f.write_all(b"\n")?;
            f.flush()?;
            self.current_bytes = self.current_bytes.saturating_add(incoming);
        }
        Ok(())
    }
}

fn open_restricted_append(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

fn open_restricted_truncate(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create(true).write(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(path)
}

/// Active off-hot-path query log sink owned per database.
pub struct QueryLogSink {
    mode: LogSinkMode,
    filter: LogSinkFilter,
    file_writer: Option<RotatingFileWriter>,
    last_warn_at: Option<Instant>,
    error_count: AtomicU64,
}

impl QueryLogSink {
    pub fn from_config(cfg: &LogSinkConfig, db_name: Option<&str>, multi_db: bool) -> Option<Self> {
        match cfg.mode {
            LogSinkMode::None => None,
            LogSinkMode::StdoutJsonl => Some(Self {
                mode: LogSinkMode::StdoutJsonl,
                filter: cfg.filter,
                file_writer: None,
                last_warn_at: None,
                error_count: AtomicU64::new(0),
            }),
            LogSinkMode::RotatingFile => {
                let raw_path = cfg.file_path.trim();
                if raw_path.is_empty() {
                    log::warn!(
                        "observability.log_sink.mode is 'rotating_file' but file_path is empty; disabling disk sink"
                    );
                    return None;
                }
                let resolved = if let Some(db) = db_name {
                    resolve_log_file_path(raw_path, db, multi_db)
                } else {
                    PathBuf::from(raw_path)
                };
                Some(Self {
                    mode: LogSinkMode::RotatingFile,
                    filter: cfg.filter,
                    file_writer: Some(RotatingFileWriter::new(
                        resolved,
                        cfg.max_file_bytes,
                        cfg.max_files,
                    )),
                    last_warn_at: None,
                    error_count: AtomicU64::new(0),
                })
            }
        }
    }

    pub fn should_emit(&self, is_slow: bool, has_error: bool) -> bool {
        match self.filter {
            LogSinkFilter::SlowAndErrors => is_slow || has_error,
            LogSinkFilter::Captured => true,
        }
    }

    pub fn emit_json<T: Serialize>(&mut self, record: &T) {
        let Ok(line) = serde_json::to_vec(record) else {
            return;
        };
        let res = match self.mode {
            LogSinkMode::None => Ok(()),
            LogSinkMode::StdoutJsonl => {
                let stdout = io::stdout();
                let mut handle = stdout.lock();
                handle
                    .write_all(&line)
                    .and_then(|_| handle.write_all(b"\n"))
                    .and_then(|_| handle.flush())
            }
            LogSinkMode::RotatingFile => {
                if let Some(ref mut writer) = self.file_writer {
                    writer.write_line(&line)
                } else {
                    Ok(())
                }
            }
        };
        if let Err(e) = res {
            self.error_count.fetch_add(1, Ordering::Relaxed);
            let should_warn = self
                .last_warn_at
                .map(|t| t.elapsed().as_secs() >= 60)
                .unwrap_or(true);
            if should_warn {
                self.last_warn_at = Some(Instant::now());
                log::warn!("SpectraPG query log sink write failed (degrading gracefully): {}", e);
            }
        }
    }

    pub fn error_count(&self) -> u64 {
        self.error_count.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_log_file_path_isolation() {
        assert_eq!(
            resolve_log_file_path("/var/log/spectrapg/queries-{db}.jsonl", "app_primary", true),
            PathBuf::from("/var/log/spectrapg/queries-app_primary.jsonl")
        );
        assert_eq!(
            resolve_log_file_path("/var/log/spectrapg/queries.jsonl", "app_primary", true),
            PathBuf::from("/var/log/spectrapg/queries.app_primary.jsonl")
        );
        assert_eq!(
            resolve_log_file_path("/var/log/spectrapg/queries.jsonl", "app_primary", false),
            PathBuf::from("/var/log/spectrapg/queries.jsonl")
        );
        // Path traversal characters must be sanitized
        assert_eq!(
            resolve_log_file_path("/tmp/{db}.jsonl", "../../etc/passwd", true),
            PathBuf::from("/tmp/etc_passwd.jsonl")
        );
    }

    #[test]
    fn test_rotating_file_writer_bounds_and_permissions() {
        let dir = std::env::temp_dir().join(format!(
            "spectrapg_rot_test_{}_{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        let base = dir.join("queries.jsonl");

        // Max 120 bytes per file, keep at most 3 files (queries.jsonl, .1, .2)
        let mut writer = RotatingFileWriter::new_for_test(base.clone(), 120, 3);
        for i in 0..20 {
            let line = format!(r#"{{"id":{},"sql":"SELECT * FROM items WHERE id = $1"}}"#, i);
            writer.write_line(line.as_bytes()).unwrap();
        }

        assert!(base.exists());
        assert!(PathBuf::from(format!("{}.1", base.display())).exists());
        assert!(PathBuf::from(format!("{}.2", base.display())).exists());
        // .3 must NOT exist because max_files = 3
        assert!(!PathBuf::from(format!("{}.3", base.display())).exists());

        // Each file must be <= 120 bytes
        for path in [
            base.clone(),
            PathBuf::from(format!("{}.1", base.display())),
            PathBuf::from(format!("{}.2", base.display())),
        ] {
            let meta = fs::metadata(&path).unwrap();
            assert!(meta.len() <= 120, "file {:?} exceeded cap: {}", path, meta.len());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = meta.permissions().mode() & 0o777;
                assert_eq!(mode, 0o600, "log file must be 0600, got {:o}", mode);
            }
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
