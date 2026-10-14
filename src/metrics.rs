//! Prometheus metrics for the pipeline daemon. A single global
//! recorder (installed once per process) serves the metrics; all
//! metric names carry the `media_pipeline_` prefix. A dedicated
//! task serves the text payload over TCP at `[metrics].bind:port`
//! and another polls the SQLite DB to refresh the per-state gauges.
//!
//! The exporter's bundled HTTP listener is not used — the response is
//! a hand-rolled HTTP/1.1 frame, so serving needs no HTTP crate.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{interval, MissedTickBehavior};
use tracing::{error, info, warn};

use crate::db::Database;

/// Rendered handle, kept for the serve task. `set_global_recorder`
/// errors on a second global recorder install, so `init` only ever
/// builds one.
static HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();

/// Files the current run has marked `synced` so far. The prometheus
/// facade cannot read counter values back, so the sync Ok branch
/// bumps this atom alongside the counter and `run_full` publishes
/// the total as a `run_id`-labeled gauge at run end.
static FILES_SYNCED_THIS_RUN: AtomicU64 = AtomicU64::new(0);

/// Files marked `synced` in the current run so far.
pub fn bump_files_synced() -> u64 {
    FILES_SYNCED_THIS_RUN.fetch_add(1, Ordering::Relaxed)
}

/// Record the current unix time as the last successful sync. Called
/// from the daemon loop after a clean `run_full`.
pub fn note_last_sync_success() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as f64)
        .unwrap_or(0.0);
    ::metrics::gauge!("media_pipeline_last_sync_timestamp_seconds").set(now);
}

/// Snapshot and reset this run's files-synced total (run end).
pub fn take_files_synced() -> u64 {
    FILES_SYNCED_THIS_RUN.swap(0, Ordering::Relaxed)
}

/// Install the global recorder (once) and spawn the `/metrics` server
/// task plus the DB gauge poller. Repeated calls are no-ops rather
/// than panics. The caller gates on `[metrics].enabled` first.
pub fn init(addr: SocketAddr, db: &Database) -> anyhow::Result<()> {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();

    if let Err(e) = ::metrics::set_global_recorder(recorder) {
        anyhow::bail!("failed to install global metrics recorder: {e}");
    }

    if HANDLE.set(handle).is_ok() {
        // Always-present sample so a healthy scrape is distinguishable
        // from an empty registry, and so the deployed version is visible
        // on the dashboard.
        ::metrics::gauge!("media_pipeline_up", "version" => env!("CARGO_PKG_VERSION")).set(1.0);

        // The recorder maintains aggregated histogram distributions only
        // while this task runs; without it, histogram renders go stale.
        let upkeep_handle = HANDLE.get().expect("just set").clone();
        tokio::spawn(async move {
            let mut tick = interval(Duration::from_secs(60));
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                upkeep_handle.run_upkeep();
            }
        });
        tokio::spawn(serve(HANDLE.get().cloned().expect("just set"), addr));
        tokio::spawn(poll_db_gauges(db.clone()));
        info!(bind = %addr, "metrics endpoint enabled");
    }
    Ok(())
}

/// Accept loop for the `/metrics` endpoint. Speaks just enough
/// HTTP/1.1 for a prometheus scrape: a single request line, one
/// response, `Connection: close`.
async fn serve(handle: PrometheusHandle, addr: SocketAddr) {
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            error!(addr = %addr, error = %e, "metrics listen failed; metrics disabled");
            return;
        }
    };
    let bound = listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| addr.to_string());
    info!(bind = %bound, "metrics endpoint listening");

    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let handle = handle.clone();
        tokio::spawn(async move {
            if let Err(e) = respond(&handle, stream).await {
                warn!(error = %e, "metrics request failed");
            }
        });
    }
}

/// Read one request and write one response. Anything other than a
/// GET on `/metrics` gets a 404.
async fn respond(handle: &PrometheusHandle, mut stream: TcpStream) -> std::io::Result<()> {
    let mut buf = [0u8; 2048];
    let n = stream.read(&mut buf).await.unwrap_or(0);
    let request_line = String::from_utf8_lossy(&buf[..n.min(buf.len())]);
    let path = request_line.split_whitespace().nth(1).unwrap_or("/");

    let (status, body) = if path.starts_with("/metrics") {
        ("200 OK", handle.render())
    } else {
        ("404 Not Found", "not found\n".to_string())
    };

    let response = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: text/plain; version=0.0.4\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {}",
        body.len(),
        body
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    stream.shutdown().await
}

/// Refresh the per-state gauges from the DB every 60s. The counts
/// are tiny aggregate queries; `spawn_blocking` keeps the rusqlite
/// lock off the runtime threads.
async fn poll_db_gauges(db: Database) {
    let mut tick = interval(Duration::from_secs(60));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tick.tick().await;
        let db = db.clone();
        let result = tokio::task::spawn_blocking(move || -> anyhow::Result<(Vec<(String, i64)>, Vec<(String, i64)>)> {
            Ok((db.count_directories_by_state()?, db.count_files_by_state()?))
        })
        .await;

        match result {
            Ok(Ok((dirs, files))) => {
                for (state, count) in dirs {
                    ::metrics::gauge!("media_pipeline_directories_by_state", "state" => state).set(count as f64);
                }
                for (state, count) in files {
                    ::metrics::gauge!("media_pipeline_files_by_state", "state" => state).set(count as f64);
                }
            }
            Ok(Err(e)) => warn!(error = %e, "metrics DB gauge poll failed"),
            Err(e) => warn!(error = %e, "metrics DB gauge poll task failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_handle() -> PrometheusHandle {
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        ::metrics::with_local_recorder(&recorder, || {
            ::metrics::counter!("media_pipeline_files_synced_total", "category" => "movies").increment(3);
            ::metrics::gauge!("media_pipeline_directories_by_state", "state" => "synced").set(7.0);
            ::metrics::gauge!("media_pipeline_run_info", "run_id" => "1234").set(1.0);
            ::metrics::histogram!("media_pipeline_directory_walk_seconds", "category" => "tv").record(4.2);
        });
        handle
    }

    #[test]
    fn render_uses_media_pipeline_names() {
        let rendered = test_handle().render();
        assert!(rendered.contains("media_pipeline_files_synced_total"));
        assert!(rendered.contains("media_pipeline_directories_by_state"));
        assert!(rendered.contains("media_pipeline_run_info"));
        assert!(rendered.contains("media_pipeline_directory_walk_seconds"));
        assert!(rendered.contains("category=\"movies\""));
        assert!(rendered.contains("state=\"synced\""));
        assert!(rendered.contains("run_id=\"1234\""));
        // Unprefixed names must not leak through.
        assert!(!rendered.contains("\nfiles_synced_total"));
    }

    #[tokio::test]
    async fn serve_answers_get_metrics_and_404s_other_paths() {
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        // Bind once only to discover an ephemeral port, then release it
        // so `serve` can bind the same concrete address.
        let probe = TcpListener::bind(addr).await.unwrap();
        let bound = probe.local_addr().unwrap();
        drop(probe);

        let serve_handle = test_handle();
        let t1 = tokio::spawn(serve(serve_handle.clone(), bound));
        let t2 = tokio::spawn(serve(serve_handle, bound));
        // First spawn binds; the second fails to bind and exits.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut stream = TcpStream::connect(bound).await.unwrap();
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
            .await
            .unwrap();
        let mut body = String::new();
        stream.read_to_string(&mut body).await.unwrap();
        assert!(body.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(body.contains("text/plain; version=0.0.4"));
        assert!(body.contains("media_pipeline_files_synced_total"));

        let mut stream = TcpStream::connect(bound).await.unwrap();
        stream
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: t\r\n\r\n")
            .await
            .unwrap();
        let mut body = String::new();
        stream.read_to_string(&mut body).await.unwrap();
        assert!(body.starts_with("HTTP/1.1 404 Not Found\r\n"));

        t1.abort();
        t2.abort();
    }

    #[test]
    fn files_synced_bump_and_take_are_cumulative_then_reset() {
        assert_eq!(bump_files_synced(), 0);
        assert_eq!(bump_files_synced(), 1);
        assert_eq!(take_files_synced(), 2);
        assert_eq!(take_files_synced(), 0);
    }
}