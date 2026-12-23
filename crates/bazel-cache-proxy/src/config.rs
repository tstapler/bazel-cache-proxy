use bazel_cache_proxy_disk::EvictionPolicy;
use bytesize::ByteSize;
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Debug, Deserialize)]
pub struct Config {
    /// HTTP listen address (default: "127.0.0.1:9090", loopback only)
    #[serde(default = "default_http_addr")]
    pub http_addr: String,

    /// gRPC listen address (default: "127.0.0.1:9091", loopback only)
    #[serde(default = "default_grpc_addr")]
    pub grpc_addr: String,

    /// Prometheus metrics path (default: "/metrics")
    #[serde(default = "default_metrics_path")]
    pub metrics_path: String,

    /// Upper bound, in seconds, on the final cache flush at shutdown (default: 120).
    #[serde(default = "default_shutdown_flush_timeout_secs")]
    pub shutdown_flush_timeout_secs: u64,

    pub backend: BackendConfig,
}

fn default_http_addr() -> String {
    "127.0.0.1:9090".to_string()
}
fn default_grpc_addr() -> String {
    "127.0.0.1:9091".to_string()
}
fn default_shutdown_flush_timeout_secs() -> u64 {
    120
}
fn default_metrics_path() -> String {
    "/metrics".to_string()
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum BackendConfig {
    Disk(DiskConfig),
    S3(S3Config),
    Gcs(GcsConfig),
    Gha(GhaConfig),
    Sqlite(SqliteConfig),
    Layered(LayeredConfig),
}

#[derive(Debug, Deserialize)]
pub struct DiskConfig {
    pub root: PathBuf,
    #[serde(default = "default_max_size")]
    pub max_size_bytes: ByteSize,
    /// `"value"` (default) drops the entries cheapest to rebuild per byte first; `"lru"` the
    /// least recently used.
    #[serde(default)]
    pub eviction_policy: EvictionPolicy,
}

fn default_max_size() -> ByteSize {
    ByteSize::gib(10)
}

#[derive(Debug, Deserialize, Clone)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub prefix: Option<String>,
    pub endpoint: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct GcsConfig {
    pub bucket: String,
    pub prefix: Option<String>,
    pub credentials_path: Option<PathBuf>,
}

/// Disk cache persisted to the GitHub Actions cache. Credentials come from the
/// `ACTIONS_RESULTS_URL` / `ACTIONS_RUNTIME_TOKEN` environment variables.
#[derive(Debug, Deserialize)]
pub struct GhaConfig {
    /// Cache key prefix; include OS/arch/workflow so unrelated caches stay apart.
    #[serde(default = "default_gha_prefix")]
    pub prefix: String,
    /// Local working cache directory (default: `$RUNNER_TEMP/bazel-cache-proxy`).
    pub root: Option<PathBuf>,
    #[serde(default = "default_gha_local_max")]
    pub max_local_bytes: ByteSize,
    /// What to drop when the local store (or a restore into it) is over `max_local_bytes`:
    /// `"value"` (default) the entries cheapest to rebuild per byte, `"lru"` the oldest.
    #[serde(default)]
    pub eviction_policy: EvictionPolicy,
    /// Uncompressed bytes per pack.
    #[serde(default = "default_gha_pack_size")]
    pub max_pack_bytes: ByteSize,
    /// Largest single blob to persist (as a pack of its own when above `max_pack_bytes`).
    /// 0 means `max_pack_bytes`. Up to 2 GiB; the pack is streamed through a scratch file.
    #[serde(default)]
    pub max_blob_bytes: ByteSize,
    /// Rewrite the whole cache once the manifest would list more packs than this.
    #[serde(default = "default_gha_max_packs")]
    pub max_packs: usize,
    /// Publish new blobs on flush. `BAZEL_CACHE_PROXY_UPLOAD=false` overrides to false.
    #[serde(default = "default_true")]
    pub upload: bool,
    /// zstd level for newly written packs (1-22). Existing packs are read whatever their level.
    #[serde(default = "default_gha_compression_level")]
    pub compression_level: i32,
    /// log2 of the zstd window for newly written packs: 0 keeps the level's default, otherwise
    /// 10 to 27 with long-distance matching (a window within 27 stays readable by older releases).
    #[serde(default = "default_gha_compression_window_log")]
    pub compression_window_log: u32,
    /// On a rewrite, drop restored CAS blobs that no action result reaches.
    #[serde(default = "default_true")]
    pub sweep_unreachable: bool,
    /// Longest one flush spends uploading packs before publishing what it has. Unset means
    /// 240, lowered to fit `shutdown_flush_timeout_secs` (see [`GhaConfig::flush_deadline`]).
    /// An explicit value must leave `FLUSH_DEADLINE_MARGIN_SECS` of that timeout for the
    /// visibility probes and the manifest publish; `0` (no limit) is rejected.
    #[serde(default)]
    pub flush_deadline_secs: Option<u64>,
}

/// Time the shutdown flush keeps after the upload deadline for `wait_visible` and the manifest.
pub const FLUSH_DEADLINE_MARGIN_SECS: u64 = 30;
const DEFAULT_FLUSH_DEADLINE_SECS: u64 = 240;

impl GhaConfig {
    /// The upload deadline in seconds given the shutdown flush timeout.
    pub fn flush_deadline(&self, shutdown_timeout_secs: u64) -> u64 {
        let room = shutdown_timeout_secs
            .saturating_sub(FLUSH_DEADLINE_MARGIN_SECS)
            .max(1);
        self.flush_deadline_secs
            .unwrap_or(DEFAULT_FLUSH_DEADLINE_SECS.min(room))
    }

    fn validate(&self, shutdown_timeout_secs: u64) -> Result<(), String> {
        if self.max_packs < 2 {
            return Err(format!(
                "gha max_packs = {} must be at least 2 (one pack for blobs, one for action results)",
                self.max_packs
            ));
        }
        if !(1..=22).contains(&self.compression_level) {
            return Err(format!(
                "gha compression_level = {} must be between 1 and 22",
                self.compression_level
            ));
        }
        let w = self.compression_window_log;
        if w != 0 && !(10..=bazel_cache_proxy_gha::pack::MAX_WINDOW_LOG).contains(&w) {
            return Err(format!(
                "gha compression_window_log = {w} must be 0 or between 10 and {}",
                bazel_cache_proxy_gha::pack::MAX_WINDOW_LOG
            ));
        }
        if shutdown_timeout_secs <= FLUSH_DEADLINE_MARGIN_SECS {
            return Err(format!(
                "shutdown_flush_timeout_secs = {shutdown_timeout_secs} is too short for the gha backend: \
                 it must exceed {FLUSH_DEADLINE_MARGIN_SECS} (time kept for the final action-result pack \
                 and the manifest after uploads stop); raise it, the default is 120"
            ));
        }
        let Some(d) = self.flush_deadline_secs else {
            return Ok(());
        };
        let room = shutdown_timeout_secs.saturating_sub(FLUSH_DEADLINE_MARGIN_SECS);
        if d == 0 || d > room {
            return Err(format!(
                "gha flush_deadline_secs = {d} must be between 1 and {room} \
                 (shutdown_flush_timeout_secs {shutdown_timeout_secs} minus a \
                 {FLUSH_DEADLINE_MARGIN_SECS}s margin), or the shutdown flush is cut off \
                 mid-upload and orphans packs; raise shutdown_flush_timeout_secs or lower the deadline"
            ));
        }
        Ok(())
    }
}

impl BackendConfig {
    fn validate(&self, shutdown_timeout_secs: u64) -> Result<(), String> {
        match self {
            BackendConfig::Gha(g) => g.validate(shutdown_timeout_secs),
            BackendConfig::Layered(l) => {
                l.primary.validate(shutdown_timeout_secs)?;
                l.fallback.validate(shutdown_timeout_secs)
            }
            _ => Ok(()),
        }
    }
}

fn default_gha_prefix() -> String {
    "bazel".to_string()
}
fn default_gha_local_max() -> ByteSize {
    ByteSize::gib(4)
}
fn default_gha_pack_size() -> ByteSize {
    ByteSize::mib(200)
}
fn default_gha_compression_level() -> i32 {
    bazel_cache_proxy_gha::pack::DEFAULT_COMPRESSION_LEVEL
}
fn default_gha_compression_window_log() -> u32 {
    bazel_cache_proxy_gha::pack::DEFAULT_COMPRESSION_WINDOW_LOG
}
fn default_gha_max_packs() -> usize {
    24
}
fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub struct SqliteConfig {
    /// Path to the SQLite database file (created if it doesn't exist).
    pub path: PathBuf,
    /// Optional cap on total compressed bytes stored; LRU eviction removes oldest entries.
    /// Accepts integers or human-readable strings: "10 GB", "500 MiB".
    #[serde(default)]
    pub max_size_bytes: Option<ByteSize>,
}

#[derive(Debug, Deserialize)]
pub struct LayeredConfig {
    pub primary: Box<BackendConfig>,
    pub fallback: Box<BackendConfig>,
}

impl Config {
    pub fn from_file(path: &std::path::Path) -> Result<Self, Box<dyn std::error::Error>> {
        use figment::{
            providers::{Env, Format, Toml},
            Figment,
        };
        let config: Config = Figment::new()
            .merge(Toml::file(path))
            .merge(Env::prefixed("BAZEL_CACHE_"))
            .extract()?;
        config
            .backend
            .validate(config.shutdown_flush_timeout_secs)?;
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_flush_timeout_defaults_to_two_minutes_and_is_configurable() {
        let base = "[backend]\ntype = \"disk\"\nroot = \"/tmp/c\"\n";
        let d: Config = toml::from_str(base).unwrap();
        assert_eq!(d.shutdown_flush_timeout_secs, 120);
        let c: Config =
            toml::from_str(&format!("shutdown_flush_timeout_secs = 7\n{base}")).unwrap();
        assert_eq!(c.shutdown_flush_timeout_secs, 7);
    }

    #[test]
    fn config_toml_disk_backend_round_trips() {
        let toml = r#"
[backend]
type = "disk"
root = "/tmp/cache"
max_size_bytes = 1073741824
"#;
        let config: Config = toml::from_str(toml).unwrap();
        assert!(matches!(config.backend, BackendConfig::Disk(_)));
        if let BackendConfig::Disk(d) = &config.backend {
            assert_eq!(d.root, std::path::Path::new("/tmp/cache"));
            assert_eq!(d.max_size_bytes.as_u64(), 1_073_741_824);
        }
    }

    #[test]
    fn config_toml_disk_backend_human_readable_size() {
        let toml = r#"
[backend]
type = "disk"
root = "/tmp/cache"
max_size_bytes = "20 GiB"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        if let BackendConfig::Disk(d) = &config.backend {
            assert_eq!(d.max_size_bytes, ByteSize::gib(20));
        }
    }

    #[test]
    fn config_toml_sqlite_backend_human_readable_size() {
        let toml = r#"
[backend]
type = "sqlite"
path = "/tmp/cache.db"
max_size_bytes = "50 GB"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        if let BackendConfig::Sqlite(s) = &config.backend {
            assert_eq!(s.max_size_bytes, Some(ByteSize::gb(50)));
        }
    }

    #[test]
    fn config_toml_sqlite_backend_no_size_limit() {
        let toml = r#"
[backend]
type = "sqlite"
path = "/tmp/cache.db"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        if let BackendConfig::Sqlite(s) = &config.backend {
            assert_eq!(s.max_size_bytes, None);
        }
    }

    #[test]
    fn config_toml_s3_backend_round_trips() {
        let toml = r#"
[backend]
type = "s3"
bucket = "my-bucket"
region = "us-east-1"
prefix = "bazel/cache"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        assert!(matches!(config.backend, BackendConfig::S3(_)));
    }

    #[test]
    fn config_toml_gcs_backend_round_trips() {
        let toml = r#"
[backend]
type = "gcs"
bucket = "my-gcs-bucket"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        assert!(matches!(config.backend, BackendConfig::Gcs(_)));
    }

    #[test]
    fn config_toml_gha_backend_round_trips() {
        let toml = r#"
[backend]
type = "gha"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        assert!(matches!(config.backend, BackendConfig::Gha(_)));
    }

    #[test]
    fn out_of_range_gha_compression_settings_fail_validation() {
        for extra in [
            "compression_level = 0",
            "compression_level = 23",
            "compression_window_log = 28",
            "compression_window_log = 5",
        ] {
            let c: Config =
                toml::from_str(&format!("[backend]\ntype = \"gha\"\n{extra}\n")).unwrap();
            assert!(
                c.backend.validate(c.shutdown_flush_timeout_secs).is_err(),
                "{extra}"
            );
        }
    }

    #[test]
    fn gha_compression_defaults_to_9_with_a_2_pow_27_window_and_is_configurable() {
        let gha = |t: &str| match toml::from_str::<Config>(t).unwrap().backend {
            BackendConfig::Gha(g) => (g.compression_level, g.compression_window_log),
            _ => panic!("not gha"),
        };
        assert_eq!(gha("[backend]\ntype = \"gha\"\n"), (9, 27));
        assert_eq!(
            gha("[backend]\ntype = \"gha\"\ncompression_level = 3\ncompression_window_log = 0\n"),
            (3, 0)
        );
    }

    #[test]
    fn gha_flush_deadline_defaults_to_240_and_is_configurable() {
        let gha = |c: &Config| match &c.backend {
            BackendConfig::Gha(g) => g.flush_deadline(c.shutdown_flush_timeout_secs),
            _ => panic!("not gha"),
        };
        // Default shutdown timeout is 120 s, so the 240 s default is lowered to fit it.
        let d: Config = toml::from_str("[backend]\ntype = \"gha\"\n").unwrap();
        assert_eq!(gha(&d), 120 - FLUSH_DEADLINE_MARGIN_SECS);
        let d: Config =
            toml::from_str("shutdown_flush_timeout_secs = 600\n[backend]\ntype = \"gha\"\n")
                .unwrap();
        assert_eq!(gha(&d), 240);
        let c: Config =
            toml::from_str("[backend]\ntype = \"gha\"\nflush_deadline_secs = 90\n").unwrap();
        assert_eq!(gha(&c), 90);
        c.backend.validate(c.shutdown_flush_timeout_secs).unwrap();
    }

    #[test]
    fn a_flush_deadline_the_shutdown_timeout_cannot_honour_is_rejected() {
        for (deadline, shutdown, ok) in [
            (91, 120, false),
            (90, 120, true),
            (0, 120, false),
            (240, 600, true),
        ] {
            let c: Config = toml::from_str(&format!(
                "shutdown_flush_timeout_secs = {shutdown}\n[backend]\ntype = \"gha\"\nflush_deadline_secs = {deadline}\n"
            ))
            .unwrap();
            assert_eq!(
                c.backend.validate(shutdown).is_ok(),
                ok,
                "{deadline}/{shutdown}"
            );
        }
        let layered: Config = toml::from_str(
            "[backend]\ntype = \"layered\"\n[backend.primary]\ntype = \"gha\"\nflush_deadline_secs = 500\n[backend.fallback]\ntype = \"gha\"\n",
        )
        .unwrap();
        assert!(
            layered.backend.validate(120).is_err(),
            "nested gha is checked"
        );
    }

    #[test]
    fn a_gha_backend_needs_a_usable_shutdown_timeout_and_two_packs() {
        let parse = |extra: &str, gha: &str| -> Config {
            toml::from_str(&format!("{extra}[backend]\ntype = \"gha\"\n{gha}")).unwrap()
        };
        for secs in [0, 1, 30] {
            let c = parse(&format!("shutdown_flush_timeout_secs = {secs}\n"), "");
            let e = c.backend.validate(secs).unwrap_err();
            assert!(
                e.contains("too short") && e.contains("must exceed 30"),
                "{e}"
            );
        }
        let c = parse("shutdown_flush_timeout_secs = 31\n", "");
        assert!(c.backend.validate(31).is_ok());
        let c = parse("", "max_packs = 1\n");
        assert!(c.backend.validate(120).unwrap_err().contains("at least 2"));
    }

    #[test]
    fn config_toml_layered_backend_round_trips() {
        let toml = r#"
[backend]
type = "layered"

[backend.primary]
type = "disk"
root = "/tmp/l1"

[backend.fallback]
type = "s3"
bucket = "my-bucket"
region = "us-east-1"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        assert!(matches!(config.backend, BackendConfig::Layered(_)));
    }

    #[test]
    fn config_toml_default_ports() {
        let toml = r#"
[backend]
type = "gha"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        assert_eq!(config.http_addr, "127.0.0.1:9090");
        assert_eq!(config.grpc_addr, "127.0.0.1:9091");
    }

    #[test]
    fn config_toml_custom_ports() {
        let toml = r#"
http_addr = "127.0.0.1:8080"
grpc_addr = "127.0.0.1:8081"
[backend]
type = "gha"
"#;
        let config: Config = toml::from_str(toml).unwrap();
        assert_eq!(config.http_addr, "127.0.0.1:8080");
    }

    #[test]
    fn config_missing_backend_returns_error() {
        let toml = r#"
http_addr = "127.0.0.1:9090"
"#;
        let result: Result<Config, _> = toml::from_str(toml);
        assert!(result.is_err());
    }

    #[test]
    fn config_unknown_backend_type_returns_error() {
        let toml = r#"
[backend]
type = "redis"
"#;
        let result: Result<Config, _> = toml::from_str(toml);
        assert!(result.is_err());
    }
}
