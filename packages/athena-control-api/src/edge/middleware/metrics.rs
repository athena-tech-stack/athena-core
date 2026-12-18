//! Low-cardinality Prometheus instrumentation for the native edge and its
//! process-local runtime capacity controls.

use std::collections::BTreeMap;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use axum::body::Body;
use axum::extract::MatchedPath;
use axum::http::{header::CONTENT_LENGTH, Request, Response};
use axum::middleware::Next;

const LATENCY_BUCKETS: &[f64] = &[
    // The API read alert compares p95 with two seconds. Keep that exact boundary:
    // interpolation across 1s..2.5s can otherwise report a breach when all reads
    // finished below two seconds. Neighboring buckets improve the chart estimate.
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 1.5, 2.0, 2.5, 5.0, 10.0,
];
const SIZE_BUCKETS: &[f64] = &[
    100.0,
    1_000.0,
    10_000.0,
    100_000.0,
    1_000_000.0,
    10_000_000.0,
];
const EXCLUDED_HANDLERS: &[&str] = &["/health", "/health/live", "/health/ready", "/metrics"];

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct HandlerLabels {
    handler: String,
    method: String,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct RequestLabels {
    handler: String,
    method: String,
    status: String,
}

#[derive(Clone)]
struct Histogram {
    buckets: Vec<u64>,
    count: u64,
    sum: f64,
}

impl Histogram {
    fn new(bucket_count: usize) -> Self {
        Self {
            buckets: vec![0; bucket_count],
            count: 0,
            sum: 0.0,
        }
    }

    fn observe(&mut self, value: f64, boundaries: &[f64]) {
        self.count = self.count.saturating_add(1);
        self.sum += value;
        for (index, boundary) in boundaries.iter().enumerate() {
            if value <= *boundary {
                self.buckets[index] = self.buckets[index].saturating_add(1);
            }
        }
    }
}

#[derive(Default)]
struct Registry {
    requests: BTreeMap<RequestLabels, u64>,
    inprogress: BTreeMap<HandlerLabels, u64>,
    latency: BTreeMap<HandlerLabels, Histogram>,
    request_size: BTreeMap<HandlerLabels, Histogram>,
    response_size: BTreeMap<HandlerLabels, Histogram>,
    active_transcript_drivers: u64,
    transcript_claims_admitted: u64,
    transcript_team_capacity_waits: u64,
    realtime_capacity_rejections: u64,
    active_tool_executions: u64,
    waiting_tool_executions: u64,
    active_endpoint_sessions: u64,
}

fn registry() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(Registry::default()))
}

/// RAII ownership for the process-local active-driver gauge. The guard lives
/// for exactly one claimed transcript task, including cancellation and panic
/// unwinding paths.
pub(crate) struct ActiveTranscriptDriverGuard;

pub(crate) fn active_transcript_driver() -> ActiveTranscriptDriverGuard {
    let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
    state.active_transcript_drivers = state.active_transcript_drivers.saturating_add(1);
    ActiveTranscriptDriverGuard
}

impl Drop for ActiveTranscriptDriverGuard {
    fn drop(&mut self) {
        let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
        state.active_transcript_drivers = state.active_transcript_drivers.saturating_sub(1);
    }
}

pub(crate) fn record_transcript_claim_admitted() {
    let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
    state.transcript_claims_admitted = state.transcript_claims_admitted.saturating_add(1);
}

pub(crate) fn record_transcript_team_capacity_wait() {
    let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
    state.transcript_team_capacity_waits = state.transcript_team_capacity_waits.saturating_add(1);
}

pub(crate) fn record_realtime_capacity_rejection() {
    let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
    state.realtime_capacity_rejections = state.realtime_capacity_rejections.saturating_add(1);
}

pub(crate) struct ActiveToolExecutionGuard;

pub(crate) fn active_tool_execution() -> ActiveToolExecutionGuard {
    let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
    state.active_tool_executions = state.active_tool_executions.saturating_add(1);
    ActiveToolExecutionGuard
}

impl Drop for ActiveToolExecutionGuard {
    fn drop(&mut self) {
        let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
        state.active_tool_executions = state.active_tool_executions.saturating_sub(1);
    }
}

pub(crate) struct WaitingToolExecutionGuard;

pub(crate) fn waiting_tool_execution() -> WaitingToolExecutionGuard {
    let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
    state.waiting_tool_executions = state.waiting_tool_executions.saturating_add(1);
    WaitingToolExecutionGuard
}

impl Drop for WaitingToolExecutionGuard {
    fn drop(&mut self) {
        let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
        state.waiting_tool_executions = state.waiting_tool_executions.saturating_sub(1);
    }
}

pub(crate) struct ActiveEndpointSessionGuard;

pub(crate) fn active_endpoint_session() -> ActiveEndpointSessionGuard {
    let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
    state.active_endpoint_sessions = state.active_endpoint_sessions.saturating_add(1);
    ActiveEndpointSessionGuard
}

impl Drop for ActiveEndpointSessionGuard {
    fn drop(&mut self) {
        let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
        state.active_endpoint_sessions = state.active_endpoint_sessions.saturating_sub(1);
    }
}

fn content_length(headers: &axum::http::HeaderMap) -> Option<f64> {
    headers
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(|value| value as f64)
}

fn grouped_status(status: axum::http::StatusCode) -> String {
    format!("{}xx", status.as_u16() / 100)
}

pub async fn http_metrics_middleware(req: Request<Body>, next: Next) -> Response<Body> {
    let matched_path = req
        .extensions()
        .get::<MatchedPath>()
        .map(|path| path.as_str().to_string());
    let Some(handler) = matched_path else {
        return next.run(req).await;
    };
    if EXCLUDED_HANDLERS.contains(&handler.as_str()) {
        return next.run(req).await;
    }
    let labels = HandlerLabels {
        handler,
        method: req.method().as_str().to_string(),
    };
    let request_size = content_length(req.headers());
    {
        let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
        let count = state.inprogress.entry(labels.clone()).or_default();
        *count = count.saturating_add(1);
        if let Some(size) = request_size {
            state
                .request_size
                .entry(labels.clone())
                .or_insert_with(|| Histogram::new(SIZE_BUCKETS.len()))
                .observe(size, SIZE_BUCKETS);
        }
    }

    let started = Instant::now();
    let response = next.run(req).await;
    let elapsed = started.elapsed().as_secs_f64();
    let response_size = content_length(response.headers());
    let request_labels = RequestLabels {
        handler: labels.handler.clone(),
        method: labels.method.clone(),
        status: grouped_status(response.status()),
    };
    {
        let mut state = registry().lock().unwrap_or_else(|error| error.into_inner());
        if let Some(count) = state.inprogress.get_mut(&labels) {
            *count = count.saturating_sub(1);
        }
        let count = state.requests.entry(request_labels).or_default();
        *count = count.saturating_add(1);
        state
            .latency
            .entry(labels.clone())
            .or_insert_with(|| Histogram::new(LATENCY_BUCKETS.len()))
            .observe(elapsed, LATENCY_BUCKETS);
        if let Some(size) = response_size {
            state
                .response_size
                .entry(labels)
                .or_insert_with(|| Histogram::new(SIZE_BUCKETS.len()))
                .observe(size, SIZE_BUCKETS);
        }
    }
    response
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('"', "\\\"")
}

fn render_histograms(
    output: &mut String,
    name: &str,
    help: &str,
    rows: &BTreeMap<HandlerLabels, Histogram>,
    boundaries: &[f64],
) {
    output.push_str(&format!("# HELP {name} {help}\n# TYPE {name} histogram\n"));
    for (labels, histogram) in rows {
        let handler = escape_label(&labels.handler);
        let method = escape_label(&labels.method);
        for (index, boundary) in boundaries.iter().enumerate() {
            output.push_str(&format!(
                "{name}_bucket{{handler=\"{handler}\",method=\"{method}\",le=\"{boundary}\"}} {}\n",
                histogram.buckets[index]
            ));
        }
        output.push_str(&format!(
            "{name}_bucket{{handler=\"{handler}\",method=\"{method}\",le=\"+Inf\"}} {}\n",
            histogram.count
        ));
        output.push_str(&format!(
            "{name}_sum{{handler=\"{handler}\",method=\"{method}\"}} {}\n",
            histogram.sum
        ));
        output.push_str(&format!(
            "{name}_count{{handler=\"{handler}\",method=\"{method}\"}} {}\n",
            histogram.count
        ));
    }
}

/// Read the canonical shared pool at scrape time; no polling task or duplicate counters.
/// SQLx samples size and idle separately, so concurrent checkout/return can race.
pub(crate) fn render_pool(output: &mut String, pool: &sqlx::PgPool) {
    let size = pool.size();
    let idle = (pool.num_idle() as u32).min(size);
    for (name, help, value) in [
        ("athena_db_pool_connections", "Connections managed by the shared SQLx pool, including connections being established.", size),
        ("athena_db_pool_connections_idle", "Idle connections available in the shared SQLx pool.", idle),
        ("athena_db_pool_connections_in_use", "Non-idle pool connections; includes checkout, connection establishment and maintenance, not only executing queries.", size.saturating_sub(idle)),
        ("athena_db_pool_connections_max", "Configured maximum connections for the shared SQLx pool.", pool.options().get_max_connections()),
    ] {
        output.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n"));
    }
}

pub(crate) fn render() -> String {
    let state = registry().lock().unwrap_or_else(|error| error.into_inner());
    let mut output = String::new();
    output.push_str(
        "# HELP http_requests_total Total HTTP requests by route, method, and status class.\n\
         # TYPE http_requests_total counter\n",
    );
    for (labels, count) in &state.requests {
        output.push_str(&format!(
            "http_requests_total{{handler=\"{}\",method=\"{}\",status=\"{}\"}} {count}\n",
            escape_label(&labels.handler),
            escape_label(&labels.method),
            escape_label(&labels.status),
        ));
    }
    output.push_str(
        "# HELP athena_http_requests_inprogress HTTP requests currently in progress.\n\
         # TYPE athena_http_requests_inprogress gauge\n",
    );
    for (labels, count) in &state.inprogress {
        output.push_str(&format!(
            "athena_http_requests_inprogress{{handler=\"{}\",method=\"{}\"}} {count}\n",
            escape_label(&labels.handler),
            escape_label(&labels.method),
        ));
    }
    render_histograms(
        &mut output,
        "http_request_duration_seconds",
        "HTTP request latency in seconds.",
        &state.latency,
        LATENCY_BUCKETS,
    );
    render_histograms(
        &mut output,
        "http_request_size_bytes",
        "HTTP request body size in bytes when Content-Length is available.",
        &state.request_size,
        SIZE_BUCKETS,
    );
    render_histograms(
        &mut output,
        "http_response_size_bytes",
        "HTTP response body size in bytes when Content-Length is available.",
        &state.response_size,
        SIZE_BUCKETS,
    );
    output.push_str(
        "# HELP athena_transcript_drivers_active Active transcript drivers on this control-api replica.\n\
         # TYPE athena_transcript_drivers_active gauge\n",
    );
    output.push_str(&format!(
        "athena_transcript_drivers_active {}\n",
        state.active_transcript_drivers
    ));
    output.push_str(
        "# HELP athena_transcript_claims_admitted_total Durable transcript claims admitted by this control-api replica.\n\
         # TYPE athena_transcript_claims_admitted_total counter\n",
    );
    output.push_str(&format!(
        "athena_transcript_claims_admitted_total {}\n",
        state.transcript_claims_admitted
    ));
    output.push_str(
        "# HELP athena_transcript_team_capacity_waits_total Transcript claim attempts deferred because the team-wide active-agent capacity was full.\n\
         # TYPE athena_transcript_team_capacity_waits_total counter\n",
    );
    output.push_str(&format!(
        "athena_transcript_team_capacity_waits_total {}\n",
        state.transcript_team_capacity_waits
    ));
    output.push_str(
        "# HELP athena_realtime_capacity_rejections_total Realtime connection admissions rejected because deployment-wide capacity was full.\n\
         # TYPE athena_realtime_capacity_rejections_total counter\n",
    );
    output.push_str(&format!(
        "athena_realtime_capacity_rejections_total {}\n",
        state.realtime_capacity_rejections
    ));
    output.push_str(
        "# HELP athena_tool_executions_active Rust-owned tool executions currently active on this control-api replica.\n\
         # TYPE athena_tool_executions_active gauge\n",
    );
    output.push_str(&format!(
        "athena_tool_executions_active {}\n",
        state.active_tool_executions
    ));
    output.push_str(
        "# HELP athena_tool_executions_waiting Rust-owned tool executions waiting for a local execution permit on this control-api replica.\n\
         # TYPE athena_tool_executions_waiting gauge\n",
    );
    output.push_str(&format!(
        "athena_tool_executions_waiting {}\n",
        state.waiting_tool_executions
    ));
    output.push_str(
        "# HELP athena_endpoint_sessions_active Authenticated endpoint transport sessions currently active on this control-api replica.\n\
         # TYPE athena_endpoint_sessions_active gauge\n",
    );
    output.push_str(&format!(
        "athena_endpoint_sessions_active {}\n",
        state.active_endpoint_sessions
    ));
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use axum::Router;
    use tower::ServiceExt;

    #[test]
    fn latency_histogram_preserves_the_two_second_alert_boundary() {
        // Reproduce classic-histogram quantile interpolation over the actual
        // exported boundaries. The first distribution previously estimated
        // p95=2.125s even though every request finished within 1.1 seconds.
        fn p95(histogram: &Histogram) -> f64 {
            let rank = histogram.count as f64 * 0.95;
            let mut previous_count = 0;
            let mut previous_bound = 0.0;
            for (&bound, &count) in LATENCY_BUCKETS.iter().zip(&histogram.buckets) {
                if count as f64 >= rank {
                    return previous_bound
                        + (rank - previous_count as f64) / (count - previous_count) as f64
                            * (bound - previous_bound);
                }
                previous_count = count;
                previous_bound = bound;
            }
            panic!("test distribution exceeds finite buckets")
        }

        for (fast_count, fast_seconds, slow_seconds, should_alert) in [
            (80, 0.2, 1.1, false),
            (95, 2.0, 2.1, false),
            (94, 0.2, 2.1, true),
        ] {
            let mut histogram = Histogram::new(LATENCY_BUCKETS.len());
            for index in 0..100 {
                histogram.observe(
                    if index < fast_count {
                        fast_seconds
                    } else {
                        slow_seconds
                    },
                    LATENCY_BUCKETS,
                );
            }
            assert_eq!(p95(&histogram) > 2.0, should_alert);
            let mut text = String::new();
            render_histograms(
                &mut text,
                "http_request_duration_seconds",
                "latency",
                &BTreeMap::from([(
                    HandlerLabels {
                        handler: "/api/test".into(),
                        method: "GET".into(),
                    },
                    histogram,
                )]),
                LATENCY_BUCKETS,
            );
            assert!(text.contains("le=\"2\"}"));
        }
    }

    #[tokio::test]
    async fn pool_metrics_follow_checkout_and_return() {
        let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
            println!("skipped: ATHENA_TEST_DATABASE_URL not set");
            return;
        };
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("test pool");
        let first = pool.acquire().await.expect("first connection");
        let second = pool.acquire().await.expect("second connection");
        let mut text = String::new();
        render_pool(&mut text, &pool);
        assert!(text.contains("athena_db_pool_connections 2\n"));
        assert!(text.contains("athena_db_pool_connections_idle 0\n"));
        assert!(text.contains("athena_db_pool_connections_in_use 2\n"));
        assert!(text.contains("athena_db_pool_connections_max 2\n"));
        drop(first);
        drop(second);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while pool.num_idle() != 2 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("connections returned to pool");
        text.clear();
        render_pool(&mut text, &pool);
        assert!(text.contains("athena_db_pool_connections_idle 2\n"));
        assert!(text.contains("athena_db_pool_connections_in_use 0\n"));
        pool.close().await;
    }

    #[tokio::test]
    async fn records_templated_routes_with_grouped_statuses() {
        let app = Router::new()
            .route("/metric-probe/:id", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(http_metrics_middleware));
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/metric-probe/123")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        let text = render();
        assert!(text.contains(
            "http_requests_total{handler=\"/metric-probe/:id\",method=\"GET\",status=\"2xx\"} 1"
        ));
        assert!(text.contains("http_request_duration_seconds_count"));
        assert!(text.contains("athena_http_requests_inprogress"));
    }

    #[test]
    fn runtime_capacity_metrics_are_unlabelled() {
        let driver = active_transcript_driver();
        let active_tool = active_tool_execution();
        let waiting_tool = waiting_tool_execution();
        let endpoint_session = active_endpoint_session();
        record_transcript_claim_admitted();
        record_transcript_team_capacity_wait();
        record_realtime_capacity_rejection();
        let text = render();
        for name in [
            "athena_transcript_drivers_active",
            "athena_transcript_claims_admitted_total",
            "athena_transcript_team_capacity_waits_total",
            "athena_realtime_capacity_rejections_total",
            "athena_tool_executions_active",
            "athena_tool_executions_waiting",
            "athena_endpoint_sessions_active",
        ] {
            let sample = text
                .lines()
                .find(|line| line.starts_with(name))
                .expect("capacity metric sample");
            assert!(!sample.contains('{'), "capacity metrics carry no labels");
        }
        let active = text
            .lines()
            .find(|line| line.starts_with("athena_transcript_drivers_active "))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<u64>().ok())
            .expect("active transcript gauge value");
        assert!(active >= 1);
        let active_tools = text
            .lines()
            .find(|line| line.starts_with("athena_tool_executions_active "))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<u64>().ok())
            .expect("active tool gauge value");
        let waiting_tools = text
            .lines()
            .find(|line| line.starts_with("athena_tool_executions_waiting "))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<u64>().ok())
            .expect("waiting tool gauge value");
        assert!(active_tools >= 1);
        assert!(waiting_tools >= 1);
        let endpoint_sessions = text
            .lines()
            .find(|line| line.starts_with("athena_endpoint_sessions_active "))
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<u64>().ok())
            .expect("active endpoint session gauge value");
        assert!(endpoint_sessions >= 1);
        drop(endpoint_session);
        drop(waiting_tool);
        drop(active_tool);
        drop(driver);
    }
}
