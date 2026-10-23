//! Prometheus metrics for the pipeline daemon. A single global
//! recorder (installed once per process) serves the metrics; all
//! metric names carry the `media_pipeline_` prefix. A dedicated
//! task serves the text payload over TCP at `[metrics].bind:port`,
//! another polls the SQLite DB to refresh the per-state gauges, and
//! a third publishes the current run's gauges on a 5s tick while
//! `run_full` tracks it. The run gauges carry values for the active
//! run and the last `KEEP_FINISHED_RUNS` finished runs; evicted runs
//! hold zeros for the process lifetime.
//!
//! The exporter's bundled HTTP listener is not used — the response is
//! a hand-rolled HTTP/1.1 frame, so serving needs no HTTP crate.

use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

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
    ::metrics::gauge!("media_pipeline_last_sync_timestamp_seconds").set(unix_now());
}

/// Snapshot and reset this run's files-synced total (run end).
pub fn take_files_synced() -> u64 {
    FILES_SYNCED_THIS_RUN.swap(0, Ordering::Relaxed)
}

/// Phases a run passes through. A closed set so the run publisher
/// can zero every phase that is not current.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum RunPhase {
    Init,
    Sync,
    Drain,
    Analyze,
    Plex,
}

impl RunPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            RunPhase::Init => "init",
            RunPhase::Sync => "sync",
            RunPhase::Drain => "drain",
            RunPhase::Analyze => "analyze",
            RunPhase::Plex => "plex",
        }
    }
}

const RUN_PHASES: [RunPhase; 5] = [
    RunPhase::Init,
    RunPhase::Sync,
    RunPhase::Drain,
    RunPhase::Analyze,
    RunPhase::Plex,
];

/// Status labels a run can report; exactly one of them carries the
/// truth value at any time.
const RUN_STATUS_LABELS: [&str; 3] = ["running", "success", "failed"];

/// Last-run-status gauge values, numeric so `max()` selects the
/// truth series: running outranks success outranks failed.
const STATUS_VALUE_RUNNING: f64 = 2.0;
const STATUS_VALUE_SUCCESS: f64 = 1.0;

/// What the publisher needs to emit the current run's gauges.
#[derive(Clone)]
struct RunState {
    run_id: String,
    started: Instant,
    phase: RunPhase,
    category: Option<String>,
    categories_seen: Vec<String>,
}

/// Finished runs whose gauges keep their final values; older finished
/// runs have their gauges zeroed so they drop out of `run_info == 1`
/// views instead of re-asserting dead values at every scrape.
const KEEP_FINISHED_RUNS: usize = 5;

/// Current run's state; empty when no run is active.
static RUN_STATE: OnceLock<Mutex<Option<RunState>>> = OnceLock::new();

fn run_state() -> &'static Mutex<Option<RunState>> {
    RUN_STATE.get_or_init(|| Mutex::new(None))
}

static FINISHED_RUNS: OnceLock<Mutex<VecDeque<String>>> = OnceLock::new();

fn finished_runs() -> &'static Mutex<VecDeque<String>> {
    FINISHED_RUNS.get_or_init(|| Mutex::new(VecDeque::new()))
}

/// Now as unix-epoch seconds, the unit the timestamp gauges use.
fn unix_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Start tracking a run so the publisher task emits its gauges
/// mid-run. A no-op when a run is already tracked.
pub fn begin_run(run_id: String) {
    let mut state = run_state().lock().unwrap();
    if state.is_none() {
        ::metrics::gauge!("media_pipeline_run_start_timestamp_seconds",
            "run_id" => run_id.clone())
            .set(unix_now());
        *state = Some(RunState {
            run_id,
            started: Instant::now(),
            phase: RunPhase::Init,
            category: None,
            categories_seen: Vec::new(),
        });
    }
}

/// Set the current run's pipeline hook phase.
pub fn set_run_phase(phase: RunPhase) {
    if let Some(state) = run_state().lock().unwrap().as_mut() {
        state.phase = phase;
    }
}

/// Set the current run's category; new categories are remembered so
/// their gauges can be re-zeroed when the run leaves them.
pub fn set_run_category(category: &str) {
    if let Some(state) = run_state().lock().unwrap().as_mut() {
        state.category = Some(category.to_string());
        if !state.categories_seen.iter().any(|c| c == category) {
            state.categories_seen.push(category.to_string());
        }
    }
}

/// Publish a run's final series, bump `runs_total`, and stop
/// tracking the run.
pub fn end_run(run_id: &str, success: bool, elapsed: f64) {
    let files_synced = take_files_synced();
    publish_final_run(run_id, success, files_synced, elapsed);
    if success {
        ::metrics::counter!("media_pipeline_runs_total", "status" => "success").increment(1);
    } else {
        ::metrics::counter!("media_pipeline_runs_total", "status" => "failed").increment(1);
    }
    *run_state().lock().unwrap() = None;
}

/// Set `run_info` for `run_id` so `status` carries 1 and the other
/// two statuses carry 0.
fn emit_run_info(run_id: &str, status: &str) {
    for s in RUN_STATUS_LABELS {
        ::metrics::gauge!("media_pipeline_run_info", "run_id" => run_id.to_string(), "status" => s)
            .set(if s == status { 1.0 } else { 0.0 });
    }
}

/// Set `last_run_status` so `status` carries its numeric truth value
/// and the other two carry 0.
fn emit_last_run_status(status: &str) {
    let truth = match status {
        "running" => STATUS_VALUE_RUNNING,
        "success" => STATUS_VALUE_SUCCESS,
        _ => 0.0,
    };
    for s in RUN_STATUS_LABELS {
        ::metrics::gauge!("media_pipeline_last_run_status", "status" => s)
            .set(if s == status { truth } else { 0.0 });
    }
}

/// Emit the active run's gauges for one publisher tick.
fn publish_active_run(state: &RunState, files_synced: u64) {
    let elapsed = state.started.elapsed().as_secs_f64();
    emit_run_info(&state.run_id, "running");
    emit_last_run_status("running");
    ::metrics::gauge!("media_pipeline_run_active", "run_id" => state.run_id.clone()).set(1.0);
    ::metrics::gauge!("media_pipeline_run_files_synced", "run_id" => state.run_id.clone())
        .set(files_synced as f64);
    ::metrics::gauge!("media_pipeline_run_duration_seconds", "run_id" => state.run_id.clone())
        .set(elapsed);
    ::metrics::gauge!("media_pipeline_run_files_synced_current").set(files_synced as f64);
    ::metrics::gauge!("media_pipeline_run_duration_seconds_current").set(elapsed);
    for phase in RUN_PHASES {
        ::metrics::gauge!(
            "media_pipeline_run_phase",
            "run_id" => state.run_id.clone(),
            "phase" => phase.as_str()
        )
        .set(if phase == state.phase { 1.0 } else { 0.0 });
    }
    for category in &state.categories_seen {
        let current = state.category.as_deref() == Some(category.as_str());
        ::metrics::gauge!(
            "media_pipeline_run_category",
            "run_id" => state.run_id.clone(),
            "category" => category.clone()
        )
        .set(if current { 1.0 } else { 0.0 });
    }
}

/// Zero a finished run's per-run gauges once it leaves the retained
/// window. The phase and category series also stay registered for the
/// process lifetime, but every dashboard view gates them on
/// `run_active`, so they are left at their final published values.
fn clear_run_gauges(run_id: &str) {
    for s in RUN_STATUS_LABELS {
        ::metrics::gauge!("media_pipeline_run_info", "run_id" => run_id.to_string(), "status" => s)
            .set(0.0);
    }
    ::metrics::gauge!("media_pipeline_run_active", "run_id" => run_id.to_string()).set(0.0);
    ::metrics::gauge!("media_pipeline_run_files_synced", "run_id" => run_id.to_string())
        .set(0.0);
    ::metrics::gauge!("media_pipeline_run_duration_seconds", "run_id" => run_id.to_string())
        .set(0.0);
}

/// Emit a finished run's series so the `run_id`-labeled gauges and
/// the `current` series carry the final values. Last phase and
/// category series keep their published values; the dashboard gates
/// them on `run_active`. The run joins the retained finished-run
/// window; the run evicted from it has its gauges zeroed.
fn publish_final_run(run_id: &str, success: bool, files_synced: u64, elapsed: f64) {
    let truth = if success { "success" } else { "failed" };
    emit_run_info(run_id, truth);
    emit_last_run_status(truth);
    ::metrics::gauge!("media_pipeline_run_active", "run_id" => run_id.to_string()).set(0.0);
    ::metrics::gauge!("media_pipeline_run_files_synced", "run_id" => run_id.to_string())
        .set(files_synced as f64);
    ::metrics::gauge!("media_pipeline_run_duration_seconds", "run_id" => run_id.to_string())
        .set(elapsed);
    ::metrics::gauge!("media_pipeline_run_files_synced_current").set(files_synced as f64);
    ::metrics::gauge!("media_pipeline_run_duration_seconds_current").set(elapsed);

    let mut recent = finished_runs().lock().unwrap();
    if recent.back().map(String::as_str) != Some(run_id) {
        recent.push_back(run_id.to_string());
    }
    while recent.len() > KEEP_FINISHED_RUNS {
        if let Some(evicted) = recent.pop_front() {
            clear_run_gauges(&evicted);
        }
    }
}

/// Publish the tracked run's gauges every 5s. Nothing is emitted
/// while no run is tracked; series the publisher last wrote hold
/// their values.
async fn publish_run_gauges() {
    let mut tick = interval(Duration::from_secs(5));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let state = run_state().lock().unwrap().clone();
        if let Some(state) = state {
            let files = FILES_SYNCED_THIS_RUN.load(Ordering::Relaxed);
            publish_active_run(&state, files);
        }
    }
}

/// Install the global recorder (once) and spawn the `/metrics` server
/// task, the DB gauge poller, and the run publisher. Repeated calls
/// are no-ops rather than panics. The caller gates on
/// `[metrics].enabled` first.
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
        tokio::spawn(publish_run_gauges());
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
        let result = tokio::task::spawn_blocking(move || -> anyhow::Result<(Vec<(String, i64)>, Vec<(String, i64)>, Vec<(String, String)>)> {
            Ok((
                db.count_directories_by_state()?,
                db.count_files_by_state()?,
                db.list_failed_files()?,
            ))
        })
        .await;

        match result {
            Ok(Ok((dirs, files, failed_files))) => {
                for (state, count) in dirs {
                    ::metrics::gauge!("media_pipeline_directories_by_state", "state" => state).set(count as f64);
                }
                for (state, count) in files {
                    ::metrics::gauge!("media_pipeline_files_by_state", "state" => state).set(count as f64);
                }
                emit_failed_files(&failed_files);
            }
            Ok(Err(e)) => warn!(error = %e, "metrics DB gauge poll failed"),
            Err(e) => warn!(error = %e, "metrics DB gauge poll task failed"),
        }
    }
}

/// rel_path keys already emitted as failed, so a file that leaves the
/// failed state gets an explicit 0 instead of leaving a stale series.
/// Emitted series persist for the process lifetime in the renderer, so
/// anything ever set to 1 must be reset to 0 by a later poll.
static FAILED_FILES_EMITS: OnceLock<Mutex<HashSet<(String, String)>>> = OnceLock::new();

fn emit_failed_files(failed: &[(String, String)]) {
    let seen = FAILED_FILES_EMITS.get_or_init(|| Mutex::new(HashSet::new()));
    let mut seen = seen.lock().unwrap();
    let current: HashSet<_> = failed.iter().cloned().collect();
    for (category, rel_path) in failed {
        ::metrics::gauge!("media_pipeline_failed_file_info", "category" => category.clone(), "rel_path" => rel_path.clone())
            .set(1.0);
        seen.insert((category.clone(), rel_path.clone()));
    }
    seen.retain(|(category, rel_path)| {
        if current.contains(&(category.clone(), rel_path.clone())) {
            return true;
        }
        ::metrics::gauge!("media_pipeline_failed_file_info", "category" => category.clone(), "rel_path" => rel_path.clone())
            .set(0.0);
        false
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serializes the tests that touch the process-global atomic.
    static GLOBAL_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

    fn global_lock() -> std::sync::MutexGuard<'static, ()> {
        GLOBAL_LOCK.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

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
        let _guard = global_lock();
        bump_files_synced();
        bump_files_synced();
        assert!(take_files_synced() >= 2);
        assert_eq!(take_files_synced(), 0);
    }

    fn active_state() -> RunState {
        RunState {
            run_id: "1712345".to_string(),
            started: Instant::now(),
            phase: RunPhase::Sync,
            category: Some("movies".to_string()),
            categories_seen: vec!["movies".to_string(), "tv".to_string()],
        }
    }

    #[test]
    fn publish_active_run_sets_running_and_phase_gauges() {
        let _guard = global_lock();
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        ::metrics::with_local_recorder(&recorder, || {
            bump_files_synced();
            bump_files_synced();
            bump_files_synced();
            publish_active_run(&active_state(), 3);

            let rendered = handle.render();
            assert!(rendered.contains(
                r#"media_pipeline_run_info{run_id="1712345",status="running"} 1"#,
            ));
            assert!(rendered.contains(
                r#"media_pipeline_run_info{run_id="1712345",status="success"} 0"#,
            ));
            assert!(rendered.contains(
                r#"media_pipeline_run_info{run_id="1712345",status="failed"} 0"#,
            ));
            assert!(rendered.contains(r#"media_pipeline_run_active{run_id="1712345"} 1"#));
            assert!(rendered.contains(r#"media_pipeline_run_files_synced{run_id="1712345"} 3"#));
            assert!(rendered.contains("media_pipeline_run_files_synced_current 3"));
            assert!(rendered.contains("media_pipeline_run_duration_seconds_current"));
            assert!(rendered.contains(
                r#"media_pipeline_last_run_status{status="running"} 2"#,
            ));
            assert!(rendered.contains(r#"media_pipeline_last_run_status{status="success"} 0"#));
            assert!(rendered.contains(
                r#"media_pipeline_run_phase{run_id="1712345",phase="sync"} 1"#,
            ));
            assert!(rendered.contains(
                r#"media_pipeline_run_phase{run_id="1712345",phase="drain"} 0"#,
            ));
            assert!(rendered.contains(
                r#"media_pipeline_run_category{run_id="1712345",category="movies"} 1"#,
            ));
            assert!(rendered.contains(
                r#"media_pipeline_run_category{run_id="1712345",category="tv"} 0"#,
            ));
        });
    }

    #[test]
    fn publish_final_run_overwrites_running_values() {
        for (success, truth) in
            [(true, "success"), (false, "failed")]
        {
            let _guard = global_lock();
            // Reset the atomic so each case's final file count is exact.
            take_files_synced();
            let recorder = PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            ::metrics::with_local_recorder(&recorder, || {
                publish_active_run(&active_state(), 3);
                publish_final_run("1712345", success, 5, 42.0);

                let rendered = handle.render();
                assert!(rendered.contains(&format!(
                    r#"media_pipeline_run_info{{run_id="1712345",status="{truth}"}} 1"#,
                )));
                assert!(rendered.contains(
                    r#"media_pipeline_run_info{run_id="1712345",status="running"} 0"#,
                ));
                assert!(rendered.contains(r#"media_pipeline_run_active{run_id="1712345"} 0"#));
                assert!(rendered.contains(r#"media_pipeline_run_files_synced{run_id="1712345"} 5"#));
                assert!(rendered.contains("media_pipeline_run_files_synced_current 5"));
                if truth == "success" {
                    assert!(rendered
                        .contains(r#"media_pipeline_last_run_status{status="success"} 1"#));
                } else {
                    assert!(rendered
                        .contains(r#"media_pipeline_last_run_status{status="failed"} 0"#));
                }
            });
        }
    }

    #[test]
    fn evicted_finished_run_gauges_zero_out() {
        let _guard = global_lock();
        // Tests share the process-global finished-run window; drain it
        // so this test's six finishes evict exactly its own oldest run.
        finished_runs().lock().unwrap().clear();
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        ::metrics::with_local_recorder(&recorder, || {
            for n in 1..=6u64 {
                publish_final_run(&format!("90000{n}"), n == 6, 1, 2.0);
            }
            let rendered = handle.render();
            // The evicted run's gauges hold zeros on every status.
            assert!(rendered.contains(
                r#"media_pipeline_run_info{run_id="900001",status="success"} 0"#,
            ));
            assert!(rendered.contains(
                r#"media_pipeline_run_info{run_id="900001",status="running"} 0"#,
            ));
            assert!(rendered.contains(
                r#"media_pipeline_run_info{run_id="900001",status="failed"} 0"#,
            ));
            assert!(rendered.contains(r#"media_pipeline_run_files_synced{run_id="900001"} 0"#));
            // The newest finish stays visible.
            assert!(rendered.contains(
                r#"media_pipeline_run_info{run_id="900006",status="success"} 1"#,
            ));
            assert_eq!(finished_runs().lock().unwrap().len(), KEEP_FINISHED_RUNS);
        });
    }

    #[test]
    fn run_state_lifecycle_begin_phase_category_end() {
        let _guard = global_lock();
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        ::metrics::with_local_recorder(&recorder, || {
            begin_run("1999999".to_string());
            assert!(run_state().lock().unwrap().is_some());
            bump_files_synced();
            bump_files_synced();
            set_run_phase(RunPhase::Plex);
            set_run_category("tv");
            set_run_category("movies");
            {
                let state = run_state().lock().unwrap();
                let state = state.as_ref().unwrap();
                assert_eq!(state.phase, RunPhase::Plex);
                assert_eq!(state.category.as_deref(), Some("movies"));
                assert_eq!(
                    state.categories_seen,
                    vec!["tv".to_string(), "movies".to_string()]
                );
                let snapshot = state.clone();
                publish_active_run(&snapshot, 2);
            }
            let rendered = handle.render();
            assert!(rendered.contains(r#"media_pipeline_run_phase{run_id="1999999",phase="plex"} 1"#));

            end_run("1999999", true, 1.2);
            assert!(run_state().lock().unwrap().is_none());
            let rendered = handle.render();
            assert!(rendered.contains(r#"media_pipeline_run_info{run_id="1999999",status="success"} 1"#));
            assert!(rendered.contains("media_pipeline_run_files_synced_current 2"));
            assert!(rendered.contains(r#"media_pipeline_runs_total{status="success"} 1"#));
        });
    }

    #[test]
    fn failed_file_gauge_flips_to_zero_on_retry() {
        let _guard = global_lock();
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let rel_path = "Movie (2020)/Movie.2020.mkv";
        let failed = vec![("movies".to_string(), rel_path.to_string())];

        ::metrics::with_local_recorder(&recorder, || emit_failed_files(&failed));
        let rendered = handle.render();
        let line = rendered
            .lines()
            .find(|l| l.starts_with("media_pipeline_failed_file_info") && l.contains(rel_path))
            .expect("failed-file series missing after emit");
        assert!(line.ends_with("} 1"), "expected 1, line: {line}");

        // Same poll emits it again; identical labels collapse onto one series.
        ::metrics::with_local_recorder(&recorder, || emit_failed_files(&failed));
        ::metrics::with_local_recorder(&recorder, || emit_failed_files(&[]));
        let rendered = handle.render();
        let line = rendered
            .lines()
            .find(|l| l.starts_with("media_pipeline_failed_file_info") && l.contains(rel_path))
            .expect("failed-file series missing after reset");
        assert!(line.ends_with("} 0"), "expected 0, line: {line}");
        assert_eq!(
            rendered.lines().filter(|l| l.starts_with("media_pipeline_failed_file_info")).count(),
            1
        );
    }

    #[test]
    fn failed_file_gauge_rearms_on_new_failure() {
        let _guard = global_lock();
        let recorder = PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let rel_path = "tv/Show (2001)/S01E01.mkv";
        let failed = vec![("tv".to_string(), rel_path.to_string())];

        ::metrics::with_local_recorder(&recorder, || emit_failed_files(&failed));
        ::metrics::with_local_recorder(&recorder, || emit_failed_files(&[]));
        ::metrics::with_local_recorder(&recorder, || emit_failed_files(&failed));
        let rendered = handle.render();
        let line = rendered
            .lines()
            .find(|l| l.starts_with("media_pipeline_failed_file_info") && l.contains(rel_path))
            .expect("failed-file series missing after re-failure");
        assert!(line.ends_with("} 1"), "expected 1 after re-failure, line: {line}");
    }
}