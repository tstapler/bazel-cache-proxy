use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;

mod config;
mod factory;

#[derive(Parser)]
#[command(
    name = "bazel-cache-proxy",
    version,
    about = "Bazel remote cache proxy"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the cache proxy server
    Serve {
        /// Path to TOML config file
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Validate config file
    /// Exit code: 0 = valid, 1 = parse error, 2 = backend unreachable
    ValidateConfig {
        /// Path to TOML config file
        #[arg(short, long)]
        config: PathBuf,
    },
}

/// Runs the shutdown flush, giving up after `bound` so a stuck upload cannot hang the process.
async fn bounded_flush<F>(
    flush: F,
    bound: std::time::Duration,
) -> Result<bazel_cache_proxy_core::backend::FlushReport, String>
where
    F: std::future::Future<
        Output = Result<
            bazel_cache_proxy_core::backend::FlushReport,
            bazel_cache_proxy_core::error::CacheError,
        >,
    >,
{
    match tokio::time::timeout(bound, flush).await {
        Ok(r) => r.map_err(|e| e.to_string()),
        Err(_) => Err(format!("timed out after {}s", bound.as_secs())),
    }
}

fn main() {
    let rt = tokio::runtime::Runtime::new().expect("failed to start the async runtime");
    rt.block_on(run());
    // A pack build in `spawn_blocking` cannot be cancelled; dropping the runtime would wait for
    // it however long it takes, so cap that wait.
    rt.shutdown_timeout(std::time::Duration::from_secs(5));
}

async fn run() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::ValidateConfig { config } => match config::Config::from_file(&config) {
            Ok(_cfg) => {
                println!("Config OK");
                std::process::exit(0);
            }
            Err(e) => {
                eprintln!("Config error: {e}");
                std::process::exit(1);
            }
        },
        Commands::Serve { config } => {
            let cfg = config::Config::from_file(&config).unwrap_or_else(|e| {
                eprintln!("Failed to load config: {e}");
                std::process::exit(1);
            });

            let http_addr: std::net::SocketAddr = cfg.http_addr.parse().unwrap_or_else(|e| {
                eprintln!("Invalid http_addr: {e}");
                std::process::exit(1);
            });
            let grpc_addr: std::net::SocketAddr = cfg.grpc_addr.parse().unwrap_or_else(|e| {
                eprintln!("Invalid grpc_addr: {e}");
                std::process::exit(1);
            });

            let backend: Arc<dyn bazel_cache_proxy_core::StorageBackend> =
                Arc::new(bazel_cache_proxy_core::stats::InstrumentedBackend::new(
                    factory::build_backend(&cfg.backend, cfg.shutdown_flush_timeout_secs).await,
                ));

            // Initialize Prometheus metrics recorder and get a handle for the scrape endpoint
            let prom_handle = metrics_exporter_prometheus::PrometheusBuilder::new()
                .install_recorder()
                .expect("failed to install Prometheus recorder");

            let metrics_path = cfg.metrics_path.clone();
            let metrics_renderer: Arc<dyn Fn() -> String + Send + Sync + 'static> =
                Arc::new(move || prom_handle.render());

            tracing::info!("HTTP server listening on {http_addr}");
            tracing::info!("gRPC server listening on {grpc_addr}");
            tracing::info!("Prometheus metrics at {metrics_path}");

            // Start both servers concurrently
            let ready = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
            let http_backend = backend.clone();
            let http_ready = ready.clone();

            let http_fut = bazel_cache_proxy_core::http::server::serve_with_metrics(
                http_backend,
                http_addr,
                Some(http_ready),
                Some((metrics_path, metrics_renderer)),
            );
            let grpc_fut = bazel_cache_proxy_core::grpc::server::serve(backend.clone(), grpc_addr);

            tokio::join!(
                async {
                    if let Err(e) = http_fut.await {
                        tracing::error!("HTTP server error: {e}");
                    }
                },
                async {
                    if let Err(e) = grpc_fut.await {
                        tracing::error!("gRPC server error: {e}");
                    }
                },
            );

            // Servers stop on SIGTERM/Ctrl-C; publish pending writes before exiting.
            let bound = std::time::Duration::from_secs(cfg.shutdown_flush_timeout_secs);
            // The backend aims to finish a little before the hard bound so it can wind down.
            let cutoff = tokio::time::Instant::now()
                + bound.saturating_sub(std::time::Duration::from_secs(2));
            let flushed = bounded_flush(backend.flush_by(Some(cutoff)), bound).await;
            // Logged even when the flush failed: the hit rate is still the useful part.
            tracing::info!("{}", bazel_cache_proxy_core::stats::global().log_line());
            match flushed {
                Ok(report) => tracing::info!(?report, "flushed cache on shutdown"),
                Err(e) => {
                    tracing::error!("flush on shutdown failed: {e}");
                    std::process::exit(1);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_hung_flush_is_abandoned_at_the_bound() {
        let r = bounded_flush(std::future::pending(), std::time::Duration::from_secs(120)).await;
        assert_eq!(r.unwrap_err(), "timed out after 120s");
    }

    #[tokio::test]
    async fn a_flush_that_finishes_in_time_returns_its_report() {
        let ok = async { Ok(Default::default()) };
        assert!(bounded_flush(ok, std::time::Duration::from_secs(1))
            .await
            .is_ok());
    }
}
