//! Counters about the server's work, and the HTTP endpoint that serves them
//! in the Prometheus text format.
//!
//! The endpoint answers `GET /metrics` and `GET /health` and nothing else.
//! It is plain HTTP without authentication, like most exporters, which is
//! why it is off unless a port is configured.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::engine::Engine;

/// Upper bounds of the statement duration buckets, in seconds.
const DURATION_BOUNDS: [f64; 14] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];
/// A scraper that has not sent its request by now is dropped.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_REQUEST_BYTES: usize = 8 * 1024;

/// How a statement ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ending {
    Ok,
    Error,
    /// Cancelled, or the client went away before it finished.
    Interrupted,
}

impl Ending {
    const ALL: [Self; 3] = [Self::Ok, Self::Error, Self::Interrupted];

    pub fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::Interrupted => "interrupted",
        }
    }
}

#[derive(Debug)]
pub struct Metrics {
    /// Seconds since the Unix epoch.
    started: f64,
    connections_opened: AtomicU64,
    connections_closed: AtomicU64,
    statements_started: AtomicU64,
    /// By [`Ending`], in the order of [`Ending::ALL`].
    statements_ended: [AtomicU64; 3],
    rows_sent: AtomicU64,
    /// Statements per duration bucket, with one more for those beyond the
    /// last bound.
    durations: [AtomicU64; DURATION_BOUNDS.len() + 1],
    duration_micros: AtomicU64,
}

/// An open client connection; dropping it records that it closed.
pub struct Connection(Arc<Metrics>);

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.connections_closed.fetch_add(1, Ordering::Relaxed);
    }
}

impl Default for Metrics {
    fn default() -> Self {
        let started = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0.0, |since| since.as_secs_f64());
        Self {
            started,
            connections_opened: AtomicU64::new(0),
            connections_closed: AtomicU64::new(0),
            statements_started: AtomicU64::new(0),
            statements_ended: Default::default(),
            rows_sent: AtomicU64::new(0),
            durations: Default::default(),
            duration_micros: AtomicU64::new(0),
        }
    }
}

impl Metrics {
    pub fn connection_opened(self: &Arc<Self>) -> Connection {
        self.connections_opened.fetch_add(1, Ordering::Relaxed);
        Connection(self.clone())
    }

    pub fn statement_started(&self) {
        self.statements_started.fetch_add(1, Ordering::Relaxed);
    }

    /// Records the end of a statement that [`Self::statement_started`].
    pub fn statement_ended(&self, ending: Ending, elapsed: Duration, rows_sent: u64) {
        let seconds = elapsed.as_secs_f64();
        let bucket = DURATION_BOUNDS
            .iter()
            .position(|bound| seconds <= *bound)
            .unwrap_or(DURATION_BOUNDS.len());
        self.durations[bucket].fetch_add(1, Ordering::Relaxed);
        self.duration_micros
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
        self.rows_sent.fetch_add(rows_sent, Ordering::Relaxed);
        self.statements_ended[ending as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// Records a statement that was refused before it started, such as one
    /// that does not parse.
    pub fn statement_rejected(&self) {
        self.statement_started();
        self.statement_ended(Ending::Error, Duration::ZERO, 0);
    }

    /// The metrics in the Prometheus text exposition format.
    pub fn render(&self, engine: &Engine) -> String {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let mut page = Page::default();

        page.metric(
            "siltdb_build_info",
            "gauge",
            "The version of the running server.",
        );
        page.sample(
            "siltdb_build_info",
            &[("version", env!("CARGO_PKG_VERSION"))],
            1,
        );
        page.metric(
            "siltdb_start_time_seconds",
            "gauge",
            "When the server started, in seconds since the Unix epoch.",
        );
        page.sample("siltdb_start_time_seconds", &[], self.started);

        let opened = load(&self.connections_opened);
        page.metric(
            "siltdb_connections_total",
            "counter",
            "Client connections accepted.",
        );
        page.sample("siltdb_connections_total", &[], opened);
        page.metric(
            "siltdb_connections_open",
            "gauge",
            "Client connections open now.",
        );
        page.sample(
            "siltdb_connections_open",
            &[],
            opened.saturating_sub(load(&self.connections_closed)),
        );

        let ended: Vec<u64> = self.statements_ended.iter().map(load).collect();
        page.metric(
            "siltdb_statements_total",
            "counter",
            "Statements finished, by how they ended.",
        );
        for ending in Ending::ALL {
            page.sample(
                "siltdb_statements_total",
                &[("status", ending.label())],
                ended[ending as usize],
            );
        }
        page.metric(
            "siltdb_statements_running",
            "gauge",
            "Statements running now.",
        );
        page.sample(
            "siltdb_statements_running",
            &[],
            load(&self.statements_started).saturating_sub(ended.iter().sum()),
        );
        page.metric(
            "siltdb_rows_sent_total",
            "counter",
            "Result rows sent to clients.",
        );
        page.sample("siltdb_rows_sent_total", &[], load(&self.rows_sent));

        page.metric(
            "siltdb_statement_duration_seconds",
            "histogram",
            "How long statements took, including sending their rows.",
        );
        let mut cumulative = 0;
        for (bucket, count) in self.durations.iter().enumerate() {
            cumulative += load(count);
            let bound = DURATION_BOUNDS
                .get(bucket)
                .map_or("+Inf".to_string(), |bound| bound.to_string());
            page.sample(
                "siltdb_statement_duration_seconds_bucket",
                &[("le", &bound)],
                cumulative,
            );
        }
        page.sample(
            "siltdb_statement_duration_seconds_sum",
            &[],
            load(&self.duration_micros) as f64 / 1e6,
        );
        page.sample("siltdb_statement_duration_seconds_count", &[], cumulative);

        page.metric(
            "siltdb_query_memory_reserved_bytes",
            "gauge",
            "Query memory reserved now, as tracked by the memory pool.",
        );
        page.sample(
            "siltdb_query_memory_reserved_bytes",
            &[],
            engine.memory_reserved(),
        );
        page.metric(
            "siltdb_query_memory_peak_bytes",
            "gauge",
            "The most query memory reserved at one time since the server started.",
        );
        page.sample("siltdb_query_memory_peak_bytes", &[], engine.memory_peak());
        if let Some(limit) = engine.memory_limit() {
            page.metric(
                "siltdb_query_memory_limit_bytes",
                "gauge",
                "The size of the query memory pool.",
            );
            page.sample("siltdb_query_memory_limit_bytes", &[], limit);
        }

        if let Some(cache) = engine.cache_metrics() {
            page.metric(
                "siltdb_cache_hits_total",
                "counter",
                "Object store block reads answered by the cache, by tier.",
            );
            page.sample(
                "siltdb_cache_hits_total",
                &[("tier", "memory")],
                cache.memory_hits,
            );
            page.sample(
                "siltdb_cache_hits_total",
                &[("tier", "disk")],
                cache.disk_hits,
            );
            page.metric(
                "siltdb_cache_misses_total",
                "counter",
                "Object store block reads that had to be fetched.",
            );
            page.sample("siltdb_cache_misses_total", &[], cache.misses);
            page.metric(
                "siltdb_cache_served_bytes_total",
                "counter",
                "Bytes returned to readers through the cache.",
            );
            page.sample("siltdb_cache_served_bytes_total", &[], cache.bytes_served);
            page.metric(
                "siltdb_cache_fetched_bytes_total",
                "counter",
                "Bytes fetched from object stores to fill cache misses.",
            );
            page.sample("siltdb_cache_fetched_bytes_total", &[], cache.bytes_fetched);
            page.metric(
                "siltdb_cache_size_bytes",
                "gauge",
                "Bytes held by the cache now, by tier.",
            );
            page.sample(
                "siltdb_cache_size_bytes",
                &[("tier", "memory")],
                cache.memory_bytes,
            );
            page.sample(
                "siltdb_cache_size_bytes",
                &[("tier", "disk")],
                cache.disk_bytes,
            );
        }
        page.text
    }
}

/// A page of metrics being written.
#[derive(Default)]
struct Page {
    text: String,
}

impl Page {
    fn metric(&mut self, name: &str, kind: &str, help: &str) {
        let _ = writeln!(self.text, "# HELP {name} {help}\n# TYPE {name} {kind}");
    }

    fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: impl std::fmt::Display) {
        self.text.push_str(name);
        for (index, (label, text)) in labels.iter().enumerate() {
            let separator = if index == 0 { '{' } else { ',' };
            // The label values written here need no escaping.
            let _ = write!(self.text, "{separator}{label}=\"{text}\"");
        }
        if !labels.is_empty() {
            self.text.push('}');
        }
        let _ = writeln!(self.text, " {value}");
    }
}

/// Answers scrapes until the future is dropped.
pub async fn serve(listener: TcpListener, metrics: Arc<Metrics>, engine: Arc<Engine>) {
    loop {
        let socket = match listener.accept().await {
            Ok((socket, _)) => socket,
            Err(error) => {
                eprintln!("metrics endpoint: accept failed: {error}");
                continue;
            }
        };
        let (metrics, engine) = (metrics.clone(), engine.clone());
        tokio::spawn(async move {
            // A scraper that stalls or hangs up is its own problem.
            let _ = tokio::time::timeout(REQUEST_TIMEOUT, respond(socket, &metrics, &engine)).await;
        });
    }
}

async fn respond(mut socket: TcpStream, metrics: &Metrics, engine: &Engine) -> std::io::Result<()> {
    let mut request = Vec::with_capacity(512);
    let mut chunk = [0; 512];
    while !request.windows(4).any(|window| window == b"\r\n\r\n")
        && request.len() < MAX_REQUEST_BYTES
    {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        request.extend_from_slice(&chunk[..read]);
    }
    let request = String::from_utf8_lossy(&request);
    let mut request_line = request.lines().next().unwrap_or_default().split(' ');
    let method = request_line.next().unwrap_or_default();
    let target = request_line.next().unwrap_or_default();
    let path = target.split('?').next().unwrap_or_default();

    const TEXT: &str = "text/plain; charset=utf-8";
    let (status, content_type, body) = match (method, path) {
        ("GET" | "HEAD", "/metrics") => (
            "200 OK",
            "text/plain; version=0.0.4; charset=utf-8",
            metrics.render(engine),
        ),
        ("GET" | "HEAD", "/health") => ("200 OK", TEXT, "ok\n".to_string()),
        ("GET" | "HEAD", _) => ("404 Not Found", TEXT, "try /metrics\n".to_string()),
        _ => (
            "405 Method Not Allowed",
            TEXT,
            "only GET is supported\n".to_string(),
        ),
    };
    let mut response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    if method != "HEAD" {
        response.push_str(&body);
    }
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_fall_into_cumulative_buckets() {
        let metrics = Metrics::default();
        for (ending, millis) in [
            (Ending::Ok, 0),
            (Ending::Ok, 3),
            (Ending::Error, 40),
            (Ending::Interrupted, 90_000),
        ] {
            metrics.statement_started();
            metrics.statement_ended(ending, Duration::from_millis(millis), 10);
        }
        metrics.statement_started();

        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let counts: Vec<u64> = metrics.durations.iter().map(load).collect();
        // 0 ms and 3 ms, 40 ms, and one beyond the last bound.
        assert_eq!(counts[0], 1);
        assert_eq!(counts[1], 1);
        assert_eq!(counts[4], 1);
        assert_eq!(counts[DURATION_BOUNDS.len()], 1);
        assert_eq!(counts.iter().sum::<u64>(), 4);
        assert_eq!(load(&metrics.rows_sent), 40);
        assert_eq!(load(&metrics.statements_ended[Ending::Ok as usize]), 2);
        assert_eq!(load(&metrics.statements_started), 5);
    }

    #[test]
    fn samples_are_written_in_the_exposition_format() {
        let mut page = Page::default();
        page.metric("siltdb_things_total", "counter", "Things.");
        page.sample("siltdb_things_total", &[], 3);
        page.sample(
            "siltdb_things_total",
            &[("kind", "odd"), ("size", "big")],
            1.5,
        );
        assert_eq!(
            page.text,
            "# HELP siltdb_things_total Things.\n\
             # TYPE siltdb_things_total counter\n\
             siltdb_things_total 3\n\
             siltdb_things_total{kind=\"odd\",size=\"big\"} 1.5\n"
        );
    }
}
