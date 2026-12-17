//! Fixed series, Prometheus text 0.0.4: https://prometheus.io/docs/instrumenting/exposition_formats/
use crate::HttpState;
use axum::{extract::State, http::header::CONTENT_TYPE, response::IntoResponse};
use std::{
    fmt::Write,
    sync::{Arc, Mutex, atomic::Ordering::Relaxed},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

impl HttpState {
    pub fn samples(&self) -> [(&'static str, u64); 7] {
        let stats = &self.stats;
        [
            ("capacity", self.capacity as u64),
            (
                "in_flight",
                (self.capacity - self.slots.available_permits()) as u64,
            ),
            ("writer_queue_depth", stats.waiting.load(Relaxed) as u64),
            ("overloaded_total", stats.overloaded.load(Relaxed)),
            ("upload_timeouts_total", stats.upload_timeouts.load(Relaxed)),
            (
                "admission_timeouts_total",
                stats.admission_timeouts.load(Relaxed),
            ),
            ("ingest_errors_total", stats.ingest_errors.load(Relaxed)),
        ]
    }
}

const BOUNDS_MS: [u64; 12] = [1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, 30000];
const NAME: &str = "ice1_commit_duration_seconds";

#[derive(Default, Clone, Copy)]
struct Publication {
    processed: u64,
    committed: u64,
    ignored: u64,
    rejected: u64,
    retried: u64,
    errors: u64,
    checkpoint: Option<i64>,
    inbox: Option<(i64, i64)>,
    lag: Option<Duration>,
    buckets: [u64; BOUNDS_MS.len()],
    count: u64,
    sum: Duration,
}

// Use all included rows before key reduction. A missing timestamp makes the
// maximum delay unknowable; never substitute connector or ingestion time.
pub struct SourceTimes {
    oldest: Duration,
    newest: Duration,
}

impl SourceTimes {
    pub fn from_groups(groups: &crate::event::Groups) -> Option<Self> {
        let mut times = groups.rows.values().flatten().map(|row| {
            let ms = row.get("__source_ts_ms")?.as_u64()?;
            (ms > 0).then(|| Duration::from_millis(ms))
        });
        let first = times.next()??;
        let mut range = Self {
            oldest: first,
            newest: first,
        };
        for time in times {
            let time = time?;
            range.oldest = range.oldest.min(time);
            range.newest = range.newest.max(time);
        }
        Some(range)
    }

    fn lag(self) -> Option<Duration> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
        (self.newest <= now).then(|| now - self.oldest)
    }
}

// Snapshot progress and all buckets together; never hold this lock during I/O.
#[derive(Default)]
pub struct Commits(Mutex<Publication>);

impl Commits {
    pub fn new(checkpoint: Option<i64>) -> Self {
        Self(Mutex::new(Publication {
            checkpoint,
            ..Publication::default()
        }))
    }

    fn snapshot_guard(&self) -> std::sync::MutexGuard<'_, Publication> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn inbox(&self, pending: i64, bytes: i64) {
        self.snapshot_guard().inbox = Some((pending, bytes));
    }

    pub fn processed(&self, records: usize) {
        self.snapshot_guard().processed += records as u64;
    }

    pub fn rejected(&self, records: usize) {
        self.snapshot_guard().rejected += records as u64;
    }

    pub fn ingest_error(&self, records: usize) {
        self.snapshot_guard().errors += records as u64;
    }

    pub fn replayed(&self, records: usize) {
        self.snapshot_guard().retried += records as u64;
    }

    pub fn observe(
        &self,
        elapsed: Duration,
        checkpoint: Option<i64>,
        times: Option<SourceTimes>,
        committed: usize,
        ignored: usize,
    ) {
        let lag = times.and_then(SourceTimes::lag);
        let mut h = self.snapshot_guard();
        h.committed += committed as u64;
        h.ignored += ignored as u64;
        h.checkpoint = checkpoint;
        if h.inbox.is_some() {
            h.inbox = Some((0, 0));
        }
        h.lag = lag;
        h.count += 1;
        h.sum += elapsed;
        for (bucket, ms) in h.buckets.iter_mut().zip(BOUNDS_MS) {
            if elapsed <= Duration::from_millis(ms) {
                *bucket += 1;
            }
        }
    }

    fn render(&self, out: &mut String) {
        let h = *self.snapshot_guard();
        for (outcome, count) in [
            ("processed", h.processed),
            ("committed", h.committed),
            ("ignored", h.ignored),
            ("rejected", h.rejected),
            ("retried", h.retried),
            ("ingest_errors", h.errors),
        ] {
            let name = format!("ice1_events_{outcome}_total");
            writeln!(out, "# TYPE {name} counter\n{name} {count}").unwrap();
        }
        if let Some((count, bytes)) = h.inbox {
            for (name, value) in [
                ("ice1_inbox_pending_fragments", count),
                ("ice1_inbox_pending_bytes", bytes),
            ] {
                writeln!(out, "# TYPE {name} gauge\n{name} {value}").unwrap();
            }
        }
        if let Some(seq) = h.checkpoint {
            writeln!(
                out,
                "# TYPE ice1_checkpoint_sequence gauge\nice1_checkpoint_sequence {seq}"
            )
            .unwrap();
        }
        let lag = h.lag.map_or(f64::NAN, |d| d.as_secs_f64());
        writeln!(out, "# TYPE ice1_last_batch_source_lag_seconds gauge\nice1_last_batch_source_lag_seconds {lag}").unwrap();
        writeln!(
            out,
            "# HELP {NAME} Successful delivery publication transaction duration in seconds."
        )
        .unwrap();
        writeln!(out, "# TYPE {NAME} histogram").unwrap();
        for (count, ms) in h.buckets.into_iter().zip(BOUNDS_MS) {
            writeln!(
                out,
                "{NAME}_bucket{{le=\"{}\"}} {count}",
                Duration::from_millis(ms).as_secs_f64()
            )
            .unwrap();
        }
        writeln!(out, "{NAME}_bucket{{le=\"+Inf\"}} {}", h.count).unwrap();
        writeln!(out, "{NAME}_sum {}", h.sum.as_secs_f64()).unwrap();
        writeln!(out, "{NAME}_count {}", h.count).unwrap();
    }
}

fn resident_bytes(status: &str) -> Option<u64> {
    let mut fields = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?
        .split_ascii_whitespace();
    let kib = fields.next()?.parse::<u64>().ok()?;
    if fields.next()? != "kB" || fields.next().is_some() {
        return None;
    }
    kib.checked_mul(1024)
}

#[derive(Default)]
struct Resources {
    resident: Option<u64>,
    capacity: Option<u64>,
    used: Option<u64>,
    available: Option<u64>,
}

impl Resources {
    fn sample(warehouse: &std::fs::File) -> Self {
        let mut sample = Self {
            resident: std::fs::read_to_string("/proc/self/status")
                .ok()
                .and_then(|s| resident_bytes(&s)),
            ..Self::default()
        };
        if let Ok(stat) = rustix::fs::fstatvfs(warehouse)
            && stat.f_frsize > 0
            && stat.f_bavail <= stat.f_bfree
            && stat.f_bfree <= stat.f_blocks
        {
            sample.capacity = stat.f_blocks.checked_mul(stat.f_frsize);
            sample.used = (stat.f_blocks - stat.f_bfree).checked_mul(stat.f_frsize);
            sample.available = stat.f_bavail.checked_mul(stat.f_frsize);
        }
        sample
    }

    fn render(&self, out: &mut String) {
        for (name, value) in [
            ("ice1_process_resident_memory_bytes", self.resident),
            ("ice1_warehouse_filesystem_capacity_bytes", self.capacity),
            ("ice1_warehouse_filesystem_used_bytes", self.used),
            ("ice1_warehouse_filesystem_available_bytes", self.available),
        ] {
            // Missing telemetry must not look like an empty or full disk.
            let value = value.map_or_else(|| "NaN".to_owned(), |bytes| bytes.to_string());
            writeln!(out, "# TYPE {name} gauge\n{name} {value}").unwrap();
        }
    }
}

pub async fn scrape(State(state): State<Arc<HttpState>>) -> impl IntoResponse {
    let mut out = String::new();
    let warehouse = state.warehouse.clone();
    tokio::task::spawn_blocking(move || Resources::sample(&warehouse))
        .await
        .unwrap_or_default()
        .render(&mut out);
    for (key, value) in state.samples() {
        let kind = if key.ends_with("_total") {
            "counter"
        } else {
            "gauge"
        };
        writeln!(
            out,
            "# TYPE ice1_http_{key} {kind}\nice1_http_{key} {value}"
        )
        .unwrap();
    }
    state.commits.render(&mut out);
    (
        [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        out,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_resource_samples_are_not_zero() {
        assert_eq!(resident_bytes("VmRSS:\t 12 kB\n"), Some(12288));
        for status in ["", "VmRSS: 12 MB", "VmRSS: 18446744073709551615 kB"] {
            assert_eq!(resident_bytes(status), None);
        }
        let mut out = String::new();
        Resources::default().render(&mut out);
        assert_eq!(out.matches(" NaN\n").count(), 4);
    }

    #[test]
    fn histogram_includes_upper_bound_and_overflow() {
        let commits = Commits::default();
        for duration in [
            Duration::from_millis(1),
            Duration::from_micros(1001),
            Duration::from_secs(31),
        ] {
            commits.observe(duration, None, None, 0, 0);
        }
        let mut out = String::new();
        commits.render(&mut out);
        for sample in [
            "_bucket{le=\"0.001\"} 1",
            "_bucket{le=\"0.002\"} 2",
            "_bucket{le=\"30\"} 2",
            "_bucket{le=\"+Inf\"} 3",
            "_count 3",
            "_sum 31.002001",
        ] {
            assert!(out.contains(&format!("{NAME}{sample}\n")), "{out}");
        }
    }
}
