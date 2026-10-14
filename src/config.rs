use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};

use anyhow::Context;
use serde::Deserialize;

/// Environment variable names that override specific config fields
/// at startup. The names are stable and documented; the TOML fields
/// stay in the file as fallbacks so the binary works on a host
/// without any env vars set.
///
/// Precedence, for every overridable field:
///   1. Environment variable (if set and non-empty)
///   2. TOML file value
///   3. In-code default (where applicable)
pub mod env {
    pub const SSH_HOST: &str = "MEDIA_PIPELINE_SSH_HOST";
    pub const SSH_PORT: &str = "MEDIA_PIPELINE_SSH_PORT";
    pub const SSH_USER: &str = "MEDIA_PIPELINE_SSH_USER";
    pub const SSH_KEY: &str = "MEDIA_PIPELINE_SSH_KEY";
    pub const SSH_REMOTE_BASE: &str = "MEDIA_PIPELINE_SSH_REMOTE_BASE";
    pub const DATABASE_PATH: &str = "MEDIA_PIPELINE_DATABASE_PATH";
    pub const STAGING: &str = "MEDIA_PIPELINE_STAGING";
    pub const LIBRARY: &str = "MEDIA_PIPELINE_LIBRARY";
    pub const PLEX_URL: &str = "MEDIA_PIPELINE_PLEX_URL";
    pub const PLEX_TOKEN: &str = "MEDIA_PIPELINE_PLEX_TOKEN";
    pub const TMDB_API_KEY: &str = "MEDIA_PIPELINE_TMDB_API_KEY";
    /// Override for the tracing-subscriber EnvFilter directive (e.g.
    /// "info", "debug", "media_pipeline=debug,reqwest=warn"). When
    /// unset, the binary defaults to "info" so the app is observably
    /// chatty out of the box — `tracing-subscriber`'s default is
    /// `error` only, which produces empty logs.
    pub const LOG_LEVEL: &str = "MEDIA_PIPELINE_LOG_LEVEL";
    /// Override for `[sync].max_download_retries`. Set to a non-
    /// negative integer; values that don't parse as `u32` are
    /// ignored. Default is 2 in-code (= 3 total attempts).
    pub const SYNC_MAX_DOWNLOAD_RETRIES: &str = "MEDIA_PIPELINE_SYNC_MAX_DOWNLOAD_RETRIES";
    /// Override for the top-level `group_name` field (the release
    /// group that the renamer splices into the file basename).
    /// Defaults to "REPACK" if unset (or empty). Useful in container
    /// deployments where the TOML is shared across instances and a
    /// per-instance group tag is needed.
    pub const GROUP_NAME: &str = "MEDIA_PIPELINE_GROUP_NAME";
    /// Enable the Prometheus `/metrics` endpoint. Accepts "true"/"1"
    /// or "false"/"0"; invalid values are ignored.
    pub const METRICS_ENABLED: &str = "MEDIA_PIPELINE_METRICS_ENABLED";
    /// Port for the `/metrics` endpoint (TOML `[metrics].port`).
    pub const METRICS_PORT: &str = "MEDIA_PIPELINE_METRICS_PORT";
}

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub ssh: SshConfig,
    pub database: DatabaseConfig,
    pub paths: PathsConfig,
    pub plex: PlexConfig,
    pub logging: Option<LoggingConfig>,
    /// Release group name to replace original uploaders in filenames.
    /// Defaults to "REPACK" if not specified.
    pub group_name: Option<String>,
    pub categories: HashMap<String, CategoryConfig>,
    /// Metadata-lookup configuration. Optional — when omitted, the
    /// pipeline uses `NoopLookup` (no API calls).
    #[serde(default)]
    pub metadata: MetadataConfig,
    /// Prometheus `/metrics` endpoint. Defaults to disabled; the
    /// daemon deployment opts in via TOML or the env vars named in
    /// the `env` module.
    #[serde(default)]
    pub metrics: MetricsConfig,
    /// Sync-phase tunables: retry budgets, concurrency, etc.
    /// Optional — every field has an in-code default so an
    /// omitted `[sync]` block is a no-op.
    #[serde(default)]
    pub sync: SyncConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SshConfig {
    pub host: String,
    /// TCP port for the SSH server. Optional — defaults to 22 when
    /// unset (i.e. omitted from the TOML or empty in the env var).
    #[serde(default)]
    pub port: Option<u16>,
    pub user: String,
    pub private_key_path: PathBuf,
    pub remote_base_path: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DatabaseConfig {
    pub path: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PathsConfig {
    pub staging: PathBuf,
    pub library: PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PlexConfig {
    pub url: String,
    #[serde(default)]
    pub sections: HashMap<String, i64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LoggingConfig {
    pub level: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CategoryConfig {
    pub remote_dir: String,
    pub library_folder: String,
    pub plex_section: Option<i64>,
}

/// Configuration for the metadata-lookup step. The TMDB API key
/// follows the same env-var-overrides-TOML pattern as every other
/// overridable field. The TOML field (`tmdb_api_key`) defaults to
/// the empty string; the `MEDIA_PIPELINE_TMDB_API_KEY` env var
/// overrides it at load time. Native deployments typically set the
/// TOML value; container deployments typically set the env var.
/// Either path is supported and the precedence is the same as for
/// paths, SSH, and Plex URL.
///
/// When the resolved value is empty (TOML empty AND env var unset
/// or empty), the pipeline selects `NoopLookup` and the lookup step
/// is a no-op.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct MetadataConfig {
    /// TMDB API key. Defaults to empty. Overridden at load time by
    /// the `MEDIA_PIPELINE_TMDB_API_KEY` env var. Set this in the
    /// TOML for native deployments, or leave empty and use the env
    /// var for container deployments.
    #[serde(default)]
    pub tmdb_api_key: String,
    /// Categories that should hit the API. Defaults to all of them.
    /// Names must match keys in `categories`.
    #[serde(default)]
    pub enabled_categories: Option<Vec<String>>,
    /// Per-request timeout in seconds. Defaults to 5s.
    #[serde(default)]
    pub request_timeout_secs: Option<u64>,
    /// In-memory cache TTL in days. Defaults to 30.
    #[serde(default)]
    pub cache_ttl_days: Option<u64>,
}

impl MetadataConfig {
    /// Returns true if a TMDB API key is set, considering both the
    /// TOML value (set at parse time) and the env var (read at
    /// `apply_env_overrides` time). The env var wins if both are
    /// set, because env-var resolution happens after TOML parse.
    pub fn has_tmdb_credentials(&self) -> bool {
        !self.tmdb_api_key.is_empty()
    }
}

/// Sync-phase tunables. The fields are optional because the
/// in-code defaults (computed via the `max_download_retries()`
/// accessor) are the right answer for most deployments. The
/// `[sync]` TOML block is omitted in the default config and
/// surfaces only when an operator needs to override.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct SyncConfig {
    /// Max retry attempts for a single file's download before
    /// the whole pipeline halts. The default is 2 (= 3 total
    /// attempts). Set to 0 to disable retries entirely. The
    /// halt behavior is `bail!` from `sync_category` so the
    /// cron's exit code is non-zero and the operator gets
    /// paged — the rationale is that a single file that
    /// consistently fails 3 attempts is a strong signal of a
    /// software fault in the downloader, not a transient
    /// network blip. The user explicitly asked for this
    /// halt-on-exhaustion policy.
    #[serde(default)]
    pub max_download_retries: Option<u32>,
}

/// Prometheus endpoint knobs. Disabled by default — the one-shot
/// cron invocation has no process for Prometheus to scrape — and
/// enabled per-deployment (the physalis daemon compose sets
/// `MEDIA_PIPELINE_METRICS_ENABLED=true`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct MetricsConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Port for the `/metrics` endpoint. Defaults to 9898.
    #[serde(default)]
    pub port: Option<u16>,
    /// Bind address for the `/metrics` endpoint. Defaults to
    /// "0.0.0.0" (the physalis daemon publishes the port on the
    /// host's LAN IP).
    #[serde(default)]
    pub bind: Option<String>,
}

impl Config {
    /// Resolved max-retry budget. The TOML value (when set)
    /// wins, else the in-code default of 2. The env-var
    /// override is applied earlier in `apply_env_overrides`
    /// and lands here as a direct field value.
    pub fn max_download_retries(&self) -> u32 {
        self.sync.max_download_retries.unwrap_or(2)
    }

    /// Resolved listen address for the `/metrics` endpoint, or None
    /// when the endpoint is disabled. Defaults: bind "0.0.0.0",
    /// port 9898.
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        if !self.metrics.enabled {
            return None;
        }
        let port = self.metrics.port.unwrap_or(9898);
        let bind = self
            .metrics
            .bind
            .as_deref()
            .and_then(|b| b.parse::<IpAddr>().ok())
            .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        Some(SocketAddr::new(bind, port))
    }
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read config file: {}", path.display()))?;

        let config: Self = toml::from_str(&contents)
            .with_context(|| format!("failed to parse config file: {}", path.display()))?;

        Ok(config)
    }

    /// Apply env-var overrides to a freshly-loaded config. Precedence
    /// is env > TOML > in-code default. The env-var names are stable
    /// and documented in the `env` module above. An empty env-var
    /// value is treated as unset (it never overrides the TOML value).
    ///
    /// This is a separate step from `load` so that callers (and tests)
    /// can load the file in isolation without env-var interference.
    /// In production, `run_process` calls `load` and then
    /// `apply_env_overrides`; native and container deployments get
    /// the same precedence either way.
    pub fn apply_env_overrides(&mut self) {
        apply_env_string(&mut self.ssh.host, env::SSH_HOST);
        apply_env_u16(&mut self.ssh.port, env::SSH_PORT);
        apply_env_string(&mut self.ssh.user, env::SSH_USER);
        apply_env_path(&mut self.ssh.private_key_path, env::SSH_KEY);
        apply_env_path(&mut self.ssh.remote_base_path, env::SSH_REMOTE_BASE);
        apply_env_path(&mut self.database.path, env::DATABASE_PATH);
        apply_env_path(&mut self.paths.staging, env::STAGING);
        apply_env_path(&mut self.paths.library, env::LIBRARY);
        apply_env_string(&mut self.plex.url, env::PLEX_URL);
        apply_env_string(&mut self.metadata.tmdb_api_key, env::TMDB_API_KEY);
        // Logging level: materialise a [logging] section if the env
        // var is set. Empty value falls through to TOML.
        if let Ok(value) = std::env::var(env::LOG_LEVEL) {
            if !value.is_empty() {
                self.logging = Some(LoggingConfig {
                    level: Some(value),
                });
            }
        }
        // Sync-phase tunables. Apply after TOML parse so env wins.
        apply_env_u32(&mut self.sync.max_download_retries, env::SYNC_MAX_DOWNLOAD_RETRIES);
        apply_env_bool(&mut self.metrics.enabled, env::METRICS_ENABLED);
        apply_env_u16(&mut self.metrics.port, env::METRICS_PORT);
        // Group name. Apply after TOML parse so env wins. An
        // unset env var leaves the TOML value (or the in-code
        // default of "REPACK") alone.
        apply_env_option_string(&mut self.group_name, env::GROUP_NAME);
    }

    /// Convenience: load the config file and apply env-var overrides
    /// in one call. Equivalent to `load(...).map(|mut c| { c.apply_env_overrides(); c })`.
    pub fn load_with_env(path: &Path) -> anyhow::Result<Self> {
        let mut config = Self::load(path)?;
        config.apply_env_overrides();
        Ok(config)
    }

    pub fn staging_path(&self, category: &str) -> PathBuf {
        self.paths.staging.join(&self.categories[category].library_folder)
    }

    pub fn library_path(&self, category: &str) -> PathBuf {
        self.paths.library.join(&self.categories[category].library_folder)
    }

    pub fn remote_path(&self, category: &str) -> PathBuf {
        self.ssh.remote_base_path.join(&self.categories[category].remote_dir)
    }

    pub fn group_name(&self) -> &str {
        self.group_name.as_deref().unwrap_or("REPACK")
    }

    /// Resolved tracing-subscriber directive. TOML `[logging].level`
    /// wins, falls back to `"info"` so the app logs out of the box
    /// — `tracing-subscriber`'s default is `error` only, which
    /// silently drops every `info!` call and produces empty logs.
    pub fn log_level(&self) -> &str {
        self.logging
            .as_ref()
            .and_then(|l| l.level.as_deref())
            .unwrap_or("info")
    }
}

/// If the named env var is set and non-empty, replace `target` with
/// its value. An empty value is treated as "not set" — empty env vars
/// are usually deployment mistakes (a shell that exports a blank, an
/// un-set Compose var) and the TOML value is a safer fallback.
fn apply_env_string(target: &mut String, var: &str) {
    if let Ok(value) = std::env::var(var) {
        if !value.is_empty() {
            *target = value;
        }
    }
}

/// Path-flavored version of `apply_env_string`. Same empty-string
/// guard.
fn apply_env_path(target: &mut PathBuf, var: &str) {
    if let Ok(value) = std::env::var(var) {
        if !value.is_empty() {
            *target = PathBuf::from(value);
        }
    }
}

/// u16-flavored version of `apply_env_string`. Same empty-string
/// guard; values that don't parse as `u16` are ignored (typo
/// guarding: a bad value shouldn't override a good TOML one).
fn apply_env_u16(target: &mut Option<u16>, var: &str) {
    if let Ok(value) = std::env::var(var) {
        if !value.is_empty() {
            if let Ok(parsed) = value.parse::<u16>() {
                *target = Some(parsed);
            }
        }
    }
}

/// u32-flavored version of `apply_env_u16`. Used for the
/// `[sync].max_download_retries` knob, where a `u16`'s 65 535
/// ceiling would be absurd but is technically sufficient — we
/// use `u32` for future-proofing and to match the field type
/// on `SyncConfig`. Same empty-string + parse-failure guards.
fn apply_env_u32(target: &mut Option<u32>, var: &str) {
    if let Ok(value) = std::env::var(var) {
        if !value.is_empty() {
            if let Ok(parsed) = value.parse::<u32>() {
                *target = Some(parsed);
            }
        }
    }
}

/// `Option<String>`-flavored version of `apply_env_string`. Sets
/// the target to `Some(value)` if the env var is set and
/// non-empty; leaves the target unchanged otherwise. We do NOT
/// clear an existing `Some` value on an empty/unset env var
/// because that would let a missing env var override a TOML
/// value — opposite of the intended precedence.
fn apply_env_option_string(target: &mut Option<String>, var: &str) {
    if let Ok(value) = std::env::var(var) {
        if !value.is_empty() {
            *target = Some(value);
        }
    }
}

/// bool-flavored version of the apply_env helpers. Accepts
/// "true"/"1" and "false"/"0"; any other value is ignored (typo
/// guard: a bad value shouldn't flip a deliberate TOML setting).
fn apply_env_bool(target: &mut bool, var: &str) {
    if let Ok(value) = std::env::var(var) {
        if !value.is_empty() {
            match value.to_ascii_lowercase().as_str() {
                "true" | "1" => *target = true,
                "false" | "0" => *target = false,
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// Env-var manipulation is process-global. Each test that reads
    /// or writes the `MEDIA_PIPELINE_*` env vars must hold this lock
    /// to keep parallel test runs from racing on the same names.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn create_temp_config(contents: &str) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(contents.as_bytes()).unwrap();
        file.flush().unwrap();
        file
    }

    #[test]
    fn test_load_valid_config() {
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

group_name = "REPACK"

[plex]
url = "http://plex:32400"

[plex.sections]
movies = 1

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();

        assert_eq!(config.ssh.host, "downloads.example.com");
        assert_eq!(config.paths.staging, Path::new("/staging"));
        assert_eq!(config.plex.sections.get("movies"), Some(&1));
        assert_eq!(config.categories.get("movies").unwrap().remote_dir, "movies");
        assert_eq!(config.group_name(), "REPACK");
    }

    #[test]
    fn test_load_missing_file() {
        let result = Config::load(Path::new("/nonexistent/path/config.toml"));
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("failed to read config file"));
    }

    #[test]
    fn test_load_invalid_toml() {
        let toml = "this is not valid toml {{";
        let temp = create_temp_config(toml);
        let result = Config::load(temp.path());
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("failed to parse config file"));
    }

    #[test]
    fn test_staging_path() {
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.tvshows]
remote_dir = "tv"
library_folder = "TvShows"
"#;
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();

        assert_eq!(
            config.staging_path("tvshows"),
            Path::new("/staging/TvShows")
        );
        assert_eq!(
            config.library_path("tvshows"),
            Path::new("/library/TvShows")
        );
        assert_eq!(
            config.remote_path("tvshows"),
            Path::new("/srv/data/media/tv")
        );
    }

    #[test]
    fn test_default_group_name() {
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();
        assert_eq!(config.group_name(), "REPACK");
    }

    #[test]
    fn test_group_name_env_override() {
        // The TOML field is the source of truth, but the
        // `MEDIA_PIPELINE_GROUP_NAME` env var overrides it at
        // load time. This is the same precedence as every
        // other env-tunable field (env wins over TOML).
        let _env = ENV_LOCK.lock().unwrap();

        // Case 1: TOML has a value, env unset → TOML wins.
        let toml_with_group = r#"
group_name = "FINFUNNEL"

[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml_with_group);
        std::env::remove_var(env::GROUP_NAME);
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.group_name(), "FINFUNNEL");

        // Case 2: TOML has a value, env set → env wins.
        std::env::set_var(env::GROUP_NAME, "N3IGHB0R");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.group_name(), "N3IGHB0R");
        std::env::remove_var(env::GROUP_NAME);

        // Case 3: TOML has no value, env set → env fills in.
        let toml_no_group = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml_no_group);
        std::env::set_var(env::GROUP_NAME, "BARLEY");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.group_name(), "BARLEY");
        std::env::remove_var(env::GROUP_NAME);

        // Case 4: env set to empty string → TOML is
        // untouched (empty env var is treated as unset,
        // not as "set to empty"). This is the typo guard
        // every other env-tunable field has.
        let temp4 = create_temp_config(toml_with_group);
        std::env::set_var(env::GROUP_NAME, "");
        let mut config = Config::load(temp4.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.group_name(), "FINFUNNEL");
        std::env::remove_var(env::GROUP_NAME);
    }

    #[test]
    fn test_ssh_port_defaults_to_none() {
        // No `port` field in [ssh] -> None; consumer falls back to 22.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();
        assert_eq!(config.ssh.port, None);
    }

    #[test]
    fn test_ssh_port_from_toml() {
        let toml = r#"
[ssh]
host = "downloads.example.com"
port = 2222
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();
        assert_eq!(config.ssh.port, Some(2222));
    }

    #[test]
    fn test_ssh_port_env_override() {
        let _env = ENV_LOCK.lock().unwrap();
        // Same precedence as every other overridable field: env var
        // wins when set, empty / unset / unparseable -> TOML value
        // (or None) stands.
        let var = env::SSH_PORT;

        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);

        // Env var unset -> None.
        std::env::remove_var(var);
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.ssh.port, None);

        // Env var set -> Some(N).
        std::env::set_var(var, "2222");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.ssh.port, Some(2222));

        // Empty env var -> None (empty-string guard).
        std::env::set_var(var, "");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.ssh.port, None);

        // Unparseable env var -> None (typo guard, doesn't override).
        std::env::set_var(var, "twenty-two");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.ssh.port, None);

        std::env::remove_var(var);
    }

    #[test]
    fn test_metadata_config_defaults_to_noop() {
        // No `[metadata]` section at all — should default to noop.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();
        assert!(!config.metadata.has_tmdb_credentials());
    }

    #[test]
    fn test_metadata_config_tmdb_key_env_var_present() {
        let _env = ENV_LOCK.lock().unwrap();
        // The TMDB key follows the same pattern as every other
        // overridable field: TOML has a `tmdb_api_key = ""` slot
        // (defaulting to empty), and the `MEDIA_PIPELINE_TMDB_API_KEY`
        // env var overrides it. `has_tmdb_credentials` checks the
        // resolved value, not the env var directly.
        let var = env::TMDB_API_KEY;
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[metadata]
tmdb_api_key = ""

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);

        // Env var unset -> TOML value (empty) wins -> no credentials.
        std::env::remove_var(var);
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.metadata.tmdb_api_key, "");
        assert!(!config.metadata.has_tmdb_credentials());

        // Env var set -> override wins -> credentials present.
        std::env::set_var(var, "fake-key");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.metadata.tmdb_api_key, "fake-key");
        assert!(config.metadata.has_tmdb_credentials());

        // Empty env var -> TOML value stands (empty-string guard).
        std::env::set_var(var, "");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.metadata.tmdb_api_key, "");
        assert!(!config.metadata.has_tmdb_credentials());

        std::env::remove_var(var);
    }

    #[test]
    fn test_metadata_config_tmdb_key_toml_value() {
        let _env = ENV_LOCK.lock().unwrap();
        // Native deployment use case: a single TOML file is the
        // entire config surface, with the TMDB key in the file.
        // No env var is set, but `has_tmdb_credentials` returns true
        // because the TOML value is non-empty.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[metadata]
tmdb_api_key = "baked-in-key"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        std::env::remove_var(env::TMDB_API_KEY);
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.metadata.tmdb_api_key, "baked-in-key");
        assert!(config.metadata.has_tmdb_credentials());
    }

    #[test]
    fn test_metadata_config_tmdb_env_overrides_toml() {
        let _env = ENV_LOCK.lock().unwrap();
        // The env var wins over a non-empty TOML value, matching
        // the precedence for every other overridable field.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[metadata]
tmdb_api_key = "toml-key"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        std::env::set_var(env::TMDB_API_KEY, "env-key");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.metadata.tmdb_api_key, "env-key");
        std::env::remove_var(env::TMDB_API_KEY);
    }

    #[test]
    fn test_log_level_defaults_to_info() {
        // No [logging] section -> "info" (not error). The error
        // default would silently drop every info! call, which is
        // exactly the bug this defaults to fixing.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();
        assert_eq!(config.log_level(), "info");
    }

    #[test]
    fn test_log_level_from_toml() {
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[logging]
level = "debug"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();
        assert_eq!(config.log_level(), "debug");
    }

    #[test]
    fn test_log_level_env_override() {
        let _env = ENV_LOCK.lock().unwrap();
        // MEDIA_PIPELINE_LOG_LEVEL wins over the TOML value, same
        // precedence as every other overridable field. Empty /
        // unset / unparseable values leave the TOML (or default)
        // in place — typo guard.
        let var = env::LOG_LEVEL;

        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[logging]
level = "warn"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);

        // Env var unset -> TOML value.
        std::env::remove_var(var);
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.log_level(), "warn");

        // Env var set -> override wins.
        std::env::set_var(var, "debug,reqwest=warn");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.log_level(), "debug,reqwest=warn");

        // Empty env var -> TOML value stands.
        std::env::set_var(var, "");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.log_level(), "warn");

        std::env::remove_var(var);
    }

    #[test]
    fn test_paths_env_override_staging() {
        let _env = ENV_LOCK.lock().unwrap();
        // The stable env var `MEDIA_PIPELINE_STAGING` wins over the
        // literal `paths.staging` from the config file.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);

        std::env::remove_var(env::STAGING);
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.paths.staging, Path::new("/staging"));

        std::env::set_var(env::STAGING, "/var/lib/pipeline/staging");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.paths.staging, Path::new("/var/lib/pipeline/staging"));
        std::env::remove_var(env::STAGING);
    }

    #[test]
    fn test_paths_env_override_library() {
        let _env = ENV_LOCK.lock().unwrap();
        // Same pattern for the library path.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);

        std::env::remove_var(env::LIBRARY);
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.paths.library, Path::new("/library"));

        std::env::set_var(env::LIBRARY, "/mnt/mediaserver");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.paths.library, Path::new("/mnt/mediaserver"));
        std::env::remove_var(env::LIBRARY);
    }

    #[test]
    fn test_env_override_empty_string_falls_back() {
        let _env = ENV_LOCK.lock().unwrap();
        // An env var that's set to the empty string should NOT
        // override - empty paths are a deployment mistake (un-set env
        // var in compose, a shell that exports a blank value, etc.)
        // and the config-file value is a safer fallback.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);
        std::env::set_var(env::STAGING, "");
        std::env::set_var(env::LIBRARY, "");
        std::env::set_var(env::SSH_HOST, "");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.paths.staging, Path::new("/staging"));
        assert_eq!(config.paths.library, Path::new("/library"));
        assert_eq!(config.ssh.host, "downloads.example.com");
        std::env::remove_var(env::STAGING);
        std::env::remove_var(env::LIBRARY);
        std::env::remove_var(env::SSH_HOST);
    }

    #[test]
    fn test_ssh_env_overrides() {
        let _env = ENV_LOCK.lock().unwrap();
        // All four SSH fields have env-var overrides.
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let temp = create_temp_config(toml);

        std::env::set_var(env::SSH_HOST, "seedbox.example.net");
        std::env::set_var(env::SSH_USER, "altuser");
        std::env::set_var(env::SSH_KEY, "/home/pipeline/.ssh/id_ed25519");
        std::env::set_var(env::SSH_REMOTE_BASE, "/data/incoming");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(config.ssh.host, "seedbox.example.net");
        assert_eq!(config.ssh.user, "altuser");
        assert_eq!(config.ssh.private_key_path, Path::new("/home/pipeline/.ssh/id_ed25519"));
        assert_eq!(config.ssh.remote_base_path, Path::new("/data/incoming"));
        std::env::remove_var(env::SSH_HOST);
        std::env::remove_var(env::SSH_USER);
        std::env::remove_var(env::SSH_KEY);
        std::env::remove_var(env::SSH_REMOTE_BASE);
    }

    #[test]
    fn test_metrics_defaults_off() {
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"
"#;
        let _guard = ENV_LOCK.lock().unwrap();
        std::env::remove_var(env::METRICS_ENABLED);
        std::env::remove_var(env::METRICS_PORT);
        let temp = create_temp_config(toml);
        let config = Config::load(temp.path()).unwrap();
        assert!(!config.metrics.enabled);
        assert!(config.metrics_addr().is_none());
    }

    #[test]
    fn test_metrics_toml_and_env_overrides() {
        let toml = r#"
[ssh]
host = "downloads.example.com"
user = "mediapipe"
private_key_path = "/root/.ssh/id_rsa"
remote_base_path = "/srv/data/media"

[database]
path = "/data/pipeline.db"

[paths]
staging = "/staging"
library = "/library"

[plex]
url = "http://plex:32400"

[categories.movies]
remote_dir = "movies"
library_folder = "Movies"

[metrics]
enabled = true
port = 1234
bind = "127.0.0.1"
"#;
        let _guard = ENV_LOCK.lock().unwrap();

        // Case 1: TOML only → address from TOML, defaults for unset fields.
        let temp = create_temp_config(toml);
        std::env::remove_var(env::METRICS_ENABLED);
        std::env::remove_var(env::METRICS_PORT);
        let config = Config::load(temp.path()).unwrap();
        assert_eq!(
            config.metrics_addr(),
            Some("127.0.0.1:1234".parse().unwrap())
        );

        // Case 2: env port wins over TOML.
        std::env::set_var(env::METRICS_PORT, "2233");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert_eq!(
            config.metrics_addr(),
            Some("127.0.0.1:2233".parse().unwrap())
        );

        // Case 3: env enabled=false wins over TOML enabled=true.
        std::env::set_var(env::METRICS_ENABLED, "false");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert!(config.metrics_addr().is_none());

        // Case 4: an unrecognized enabled value is ignored (typo guard)
        // and the TOML value stands.
        std::env::set_var(env::METRICS_ENABLED, "yes please");
        let mut config = Config::load(temp.path()).unwrap();
        config.apply_env_overrides();
        assert!(config.metrics.enabled);
        std::env::remove_var(env::METRICS_ENABLED);
        std::env::remove_var(env::METRICS_PORT);
    }
}
