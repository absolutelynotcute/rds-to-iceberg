mod auth;
mod backup;
mod bridge;
mod checkpoint;
mod durability;
mod event;
mod input;
mod inspect;
mod integrity;
mod logging;
mod metrics;
mod publish;
mod rules;
mod sink;
mod stdin_batch;
mod storage;
#[cfg(test)]
mod tests;
mod v3;

use anyhow::{Context, Result};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, FromRequest, Request, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use clap::Parser;
use logging::Event;
use sink::Sink;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::sync::{Mutex, Semaphore};
use tokio::time::{Duration, Instant, timeout_at};

#[derive(Parser)]
#[command(about = "Replicate Debezium JSON events to local Iceberg tables")]
struct Options {
    #[command(flatten)]
    logging: logging::Options,
    #[arg(long, default_value = "warehouse")]
    warehouse: PathBuf,
    /// Require an exact Linux mount point containing the absolute warehouse path.
    #[arg(long)]
    require_mount: Option<PathBuf>,
    /// Minimum warehouse bytes available for ingestion (default 67108864).
    #[arg(long, conflicts_with = "initialize", value_parser = clap::value_parser!(u64).range(1..))]
    min_free_bytes: Option<u64>,
    /// Require this existing warehouse UUID, pinned outside the warehouse.
    #[arg(long, conflicts_with = "initialize")]
    warehouse_id: Option<uuid::Uuid>,
    /// Serve POST /events instead of reading newline-delimited JSON from stdin.
    #[arg(long)]
    listen: Option<SocketAddr>,
    /// Require a bearer token on all HTTP endpoints. Read a private file of 64 hex digits.
    #[arg(long, requires = "listen")]
    bearer_token_file: Option<PathBuf>,
    /// Maximum HTTP body bytes (default 2097152, maximum 67108864).
    #[arg(long, requires="listen", value_parser=clap::value_parser!(u32).range(1..=67108864))]
    http_max_bytes: Option<u32>,
    /// Maximum simultaneous HTTP deliveries (default 4, maximum 64).
    #[arg(long, requires="listen", value_parser=clap::value_parser!(u32).range(1..=64))]
    http_max_requests: Option<u32>,
    /// Deadline for HTTP body receipt and writer admission, in ms (default 30000).
    #[arg(long, requires="listen", value_parser=clap::value_parser!(u32).range(1..=3600000))]
    http_timeout_ms: Option<u32>,
    /// Stop admitting writes this many ms after SIGTERM/SIGINT (default unlimited).
    /// Already admitted writes are never canceled.
    #[arg(long, conflicts_with="initialize", value_parser=clap::value_parser!(u32).range(1..=3600000))]
    shutdown_timeout_ms: Option<u32>,
    #[command(flatten)]
    batching: stdin_batch::Options,
    /// Upsert using these comma-separated columns instead of appending history.
    #[arg(long, value_delimiter = ',')]
    key: Vec<String>,
    /// Versioned JSON file of exact source filters, column mappings and keys.
    #[arg(long)]
    table_rules: Option<PathBuf>,
    /// Validate ingestion options and rules without opening a warehouse or listener.
    #[arg(long)]
    validate_config: bool,
    /// Additional text marker reserved for unavailable source values.
    #[arg(long, value_parser=clap::builder::NonEmptyStringValueParser::new())]
    unavailable_placeholder: Option<String>,
    /// Require consecutive positive Idempotency-Key numbers starting at 1.
    #[arg(long)]
    ordered: bool,
    /// Require one complete source transaction per ordered delivery.
    #[arg(long, requires = "ordered")]
    source_checkpoints: bool,
    /// Accept serial Debezium transaction metadata and rows from this topic prefix.
    #[arg(long,requires="ordered",conflicts_with="source_checkpoints",value_parser=clap::builder::NonEmptyStringValueParser::new())]
    debezium_stream: Option<String>,
    /// Plan a full rewrite of one destination under the warehouse writer lock.
    #[arg(long, requires="warehouse_id", conflicts_with_all=["initialize","validate_config","listen"])]
    compact: Option<String>,
    /// Publish the verified replacement. Without this flag compact only reports the plan.
    #[arg(long, requires = "compact")]
    apply_compaction: bool,
    /// Plan metadata-only expiration for a destination. Retain at least the newest N snapshots.
    #[arg(long, requires_all=["warehouse_id","retain_last"], conflicts_with_all=["compact","initialize","validate_config","listen"])]
    expire_snapshots: Option<String>,
    #[arg(long, requires="expire_snapshots", value_parser=clap::value_parser!(u32).range(1..))]
    retain_last: Option<u32>,
    /// Publish the shorter snapshot history. Does not delete physical files.
    #[arg(long, requires = "expire_snapshots")]
    apply_expiration: bool,
    /// Initialize a fresh warehouse and exit. Never use on normal restarts.
    #[arg(long, conflicts_with = "validate_config")]
    initialize: bool,
    /// Verify retained Iceberg files against recorded SHA-256 before writing.
    #[arg(long, conflicts_with = "initialize")]
    verify_on_start: bool,
    #[command(subcommand)]
    command: Option<inspect::Command>,
}

#[derive(Clone)]
struct Shutdown {
    started: tokio::sync::watch::Receiver<Option<Instant>>,
    timeout: Option<Duration>,
}

impl Shutdown {
    fn register(timeout_ms: Option<u32>) -> Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let (tx, started) = tokio::sync::watch::channel(None);
        // Observe the first signal even while stdin is awaiting a commit.
        tokio::spawn(async move {
            tokio::select! {
                _ = interrupt.recv() => {},
                _ = terminate.recv() => {},
            }
            tx.send_replace(Some(Instant::now()));
        });
        Ok(Self {
            started,
            timeout: timeout_ms.map(|ms| Duration::from_millis(ms.into())),
        })
    }

    async fn wait(mut self) {
        let _ = self.started.wait_for(Option::is_some).await;
    }

    fn expired(&self) -> bool {
        self.started
            .borrow()
            .is_some_and(|start| self.timeout.is_some_and(|limit| start.elapsed() >= limit))
    }

    // Limit cancel-safe waits only. Never race a publication against a timer.
    async fn until<T>(&self, deadline: Instant, work: impl Future<Output = T>) -> Option<T> {
        tokio::pin!(work);
        let Some(limit) = self.timeout else {
            return timeout_at(deadline, work).await.ok();
        };
        tokio::select! {
            biased;
            _ = self.clone().wait() => {
                let start = (*self.started.borrow())?;
                timeout_at(deadline.min(start + limit), work).await.ok()
            }
            result = timeout_at(deadline, &mut work) => result.ok(),
        }
    }
}

struct HttpState {
    warehouse: Arc<std::fs::File>,
    shutdown: Shutdown,
    catalog: Mutex<Sink>,
    slots: Semaphore,
    timeout: Duration,
    capacity: usize,
    stats: HttpStats,
    commits: Arc<metrics::Commits>,
}

#[derive(Default)]
struct HttpStats {
    waiting: AtomicUsize,
    overloaded: AtomicU64,
    upload_timeouts: AtomicU64,
    admission_timeouts: AtomicU64,
    ingest_errors: AtomicU64,
    write_failed: AtomicBool,
}

// Release the gauge on cancellation and timeout as well as lock acquisition.
struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

async fn ready(State(state): State<Arc<HttpState>>) -> (StatusCode, &'static str) {
    if state.stats.write_failed.load(Relaxed) {
        (StatusCode::SERVICE_UNAVAILABLE, "ingest_failed")
    } else if state.slots.available_permits() == 0 {
        (StatusCode::SERVICE_UNAVAILABLE, "saturated")
    } else {
        (StatusCode::OK, "ready")
    }
}

async fn stats(State(state): State<Arc<HttpState>>) -> axum::Json<serde_json::Value> {
    axum::Json(
        state
            .samples()
            .into_iter()
            .map(|(name, value)| (name.to_owned(), serde_json::Value::from(value)))
            .collect(),
    )
}

async fn post_events(State(state): State<Arc<HttpState>>, request: Request) -> impl IntoResponse {
    let batch_id = uuid::Uuid::new_v4().to_string();
    let status = deliver(&state, request, &batch_id)
        .await
        .unwrap_or_else(|code| code);
    Event::Delivery {
        batch_id: &batch_id,
        status: status.as_u16(),
    }
    .log();
    (status, [("x-ice1-batch-id", batch_id)])
}

async fn deliver(
    state: &HttpState,
    request: Request,
    batch_id: &str,
) -> Result<StatusCode, StatusCode> {
    // Acquire before reading any body. Keep the permit through publication.
    let stats = &state.stats;
    let _slot = state.slots.try_acquire().map_err(|_| {
        stats.overloaded.fetch_add(1, Relaxed);
        StatusCode::SERVICE_UNAVAILABLE
    })?;
    let deadline = Instant::now() + state.timeout;
    let headers = request.headers();
    if headers.get_all("idempotency-key").iter().count() > 1 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let delivery = headers
        .get("idempotency-key")
        .map(|h| h.to_str())
        .transpose()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if delivery.is_some_and(|id| id.trim().is_empty() || id.len() > 256) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let delivery = delivery.map(str::to_owned);
    let body = state
        .shutdown
        .until(deadline, Bytes::from_request(request, &()))
        .await
        .ok_or_else(|| {
            stats.upload_timeouts.fetch_add(1, Relaxed);
            StatusCode::REQUEST_TIMEOUT
        })?
        .map_err(|err| err.into_response().status())?;
    let input = input::parse_events(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let records = input
        .get("events")
        .unwrap_or(&input)
        .as_array()
        .map_or(1, Vec::len);
    state.commits.processed(records);
    let admission_timeout = || {
        state.commits.rejected(records);
        stats.admission_timeouts.fetch_add(1, Relaxed);
        StatusCode::SERVICE_UNAVAILABLE
    };
    let catalog = {
        stats.waiting.fetch_add(1, Relaxed);
        let _waiting = Waiting(&stats.waiting);
        state
            .shutdown
            .until(deadline, state.catalog.lock())
            .await
            .ok_or_else(admission_timeout)?
    };
    let (groups, delivery) = if let Some(stream) = &catalog.rules.debezium_stream {
        if delivery.is_some() {
            state.commits.rejected(records);
            return Err(StatusCode::BAD_REQUEST);
        }
        match bridge::accept(&catalog, stream, input).await {
            Ok(bridge::Action::Queued) => return Ok(StatusCode::ACCEPTED),
            Ok(bridge::Action::Replay) => {
                state.commits.replayed(records);
                return Ok(StatusCode::OK);
            }
            Ok(bridge::Action::Publish(groups, id)) => (*groups, Some(id)),
            Err(err) if err.is::<bridge::Invalid>() => {
                state.commits.rejected(records);
                return Err(StatusCode::UNPROCESSABLE_ENTITY);
            }
            Err(_) => {
                state.commits.ingest_error(records);
                stats.ingest_errors.fetch_add(1, Relaxed);
                stats.write_failed.store(true, Relaxed);
                return Err(StatusCode::INTERNAL_SERVER_ERROR);
            }
        }
    } else {
        let groups = catalog.decode(input).map_err(|_| {
            state.commits.rejected(records);
            StatusCode::UNPROCESSABLE_ENTITY
        })?;
        (groups, delivery)
    };
    // Synchronous decoding can overrun the deadline. Never start a late write,
    // and never cancel a commit just because the admission deadline elapsed.
    if Instant::now() >= deadline || state.shutdown.expired() {
        return Err(admission_timeout());
    }
    let written = sink::ingest_batch(&catalog, groups, delivery.as_deref(), batch_id)
        .await
        .map_err(|err| {
            if err.is::<sink::PartialImage>() {
                state.commits.rejected(records);
                StatusCode::UNPROCESSABLE_ENTITY
            } else if err.is::<publish::ReusedId>() || err.is::<publish::SequenceError>() {
                state.commits.rejected(records);
                StatusCode::CONFLICT
            } else {
                state.commits.ingest_error(records);
                stats.ingest_errors.fetch_add(1, Relaxed);
                stats.write_failed.store(true, Relaxed);
                StatusCode::INTERNAL_SERVER_ERROR
            }
        })?;
    // A receipt replay does not demonstrate that a new write can succeed.
    if written > 0 {
        stats.write_failed.store(false, Relaxed);
    }
    #[cfg(test)]
    crate::tests::crash_point("before_http_ack");
    Ok(StatusCode::OK)
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let opts = Options::parse();
    logging::configure(opts.logging);
    let format = opts.logging.log_format;
    let mut operation = "configuration";
    if let Err(err) = run(opts, &mut operation).await {
        match format {
            logging::Format::Json => Event::Failed { operation }.log(),
            logging::Format::Text => {
                use std::io::Write;
                let _ = writeln!(std::io::stderr().lock(), "Error: {err:?}");
            }
        }
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}

async fn run(opts: Options, operation: &mut &'static str) -> Result<()> {
    let maintenance = opts.compact.is_some() || opts.expire_snapshots.is_some();
    if let Some(command) = opts.command {
        *operation = "administration";
        if let Some(mount) = &opts.require_mount {
            anyhow::ensure!(
                !matches!(command, inspect::Command::VerifyBackup { .. }),
                "verify-backup does not access the warehouse mount"
            );
            storage::require_mount(mount, &opts.warehouse)?;
        }
        anyhow::ensure!(
            !opts.validate_config
                && opts.min_free_bytes.is_none()
                && opts.shutdown_timeout_ms.is_none()
                && opts.batching == stdin_batch::Options::default()
                && opts.listen.is_none()
                && opts.compact.is_none()
                && opts.expire_snapshots.is_none()
                && !opts.ordered
                && !opts.initialize
                && opts.key.is_empty()
                && opts.table_rules.is_none()
                && opts.unavailable_placeholder.is_none()
                && !opts.verify_on_start,
            "inspection cannot be combined with ingestion options"
        );
        return inspect::run(&opts.warehouse, opts.warehouse_id, &command).await;
    }
    anyhow::ensure!(
        !opts.ordered || opts.listen.is_some() || maintenance,
        "--ordered requires --listen or a maintenance operation"
    );
    if let Some(addr) = opts.listen {
        anyhow::ensure!(
            addr.ip().is_loopback(),
            "unauthenticated HTTP is loopback-only; use an authenticated reverse proxy"
        );
    }
    let token = opts
        .bearer_token_file
        .as_deref()
        .map(auth::Token::load)
        .transpose()?;
    let document = opts
        .table_rules
        .as_ref()
        .map(|path| -> Result<_> {
            let bytes =
                std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
            input::parse(&bytes).context("invalid table rules JSON")
        })
        .transpose()?;
    let mut rules = rules::Rules::new(opts.key, document)?;
    rules.source_checkpoints = opts.source_checkpoints || opts.debezium_stream.is_some();
    if let Some(stream) = &opts.debezium_stream {
        anyhow::ensure!(
            stream.len() <= 256 && !stream.chars().any(char::is_control),
            "invalid Debezium topic prefix"
        );
    }
    rules.debezium_stream = opts.debezium_stream;
    if opts.validate_config {
        println!(
            "{}",
            serde_json::json!({"valid":true,"policy":rules.identity()})
        );
        return Ok(());
    }
    *operation = "warehouse_startup";
    let shutdown = Shutdown::register(opts.shutdown_timeout_ms)?;
    let mut catalog = sink::open_writer(
        &opts.warehouse,
        rules,
        opts.ordered,
        opts.initialize,
        opts.warehouse_id,
        opts.verify_on_start || maintenance,
        opts.require_mount.as_deref(),
    )
    .await?;
    if let Some(placeholder) = opts.unavailable_placeholder {
        catalog.placeholder = placeholder;
    }
    if let Some(bytes) = opts.min_free_bytes {
        catalog.min_free_bytes = bytes;
    }
    if let (Some(name), Some(keep)) = (opts.expire_snapshots, opts.retain_last) {
        *operation = "expiration";
        println!(
            "{}",
            sink::compact::expire(&catalog, name, keep as usize, opts.apply_expiration).await?
        );
        return Ok(());
    }
    if let Some(name) = opts.compact {
        *operation = "compaction";
        println!(
            "{}",
            sink::compact::run(&catalog, name, opts.apply_compaction).await?
        );
        return Ok(());
    }
    if opts.initialize {
        println!("{}", catalog.id);
        Event::Initialized.log();
        return Ok(());
    }
    if let Some(addr) = opts.listen {
        *operation = "http";
        let capacity = opts.http_max_requests.unwrap_or(4) as usize;
        let app = Router::new()
            .route("/events", post(post_events))
            .route("/livez", get(async || "live"))
            .route("/readyz", get(ready))
            .route("/stats", get(stats))
            .route("/metrics", get(metrics::scrape))
            .layer(DefaultBodyLimit::max(
                opts.http_max_bytes.unwrap_or(2 * 1024 * 1024) as usize,
            ))
            .with_state(Arc::new(HttpState {
                warehouse: catalog.warehouse_handle(),
                shutdown: shutdown.clone(),
                commits: catalog.commits.clone(),
                catalog: Mutex::new(catalog),
                slots: Semaphore::new(capacity),
                capacity,
                stats: HttpStats::default(),
                timeout: Duration::from_millis(opts.http_timeout_ms.unwrap_or(30000).into()),
            }));
        let app = match token {
            Some(secret) => app.layer(axum::middleware::from_fn_with_state(
                secret,
                auth::authorize,
            )),
            None => app,
        };
        let listener = tokio::net::TcpListener::bind(addr).await?;
        Event::Listening {
            address: listener.local_addr()?,
        }
        .log();
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.wait())
            .await?;
        Event::Stopped.log();
    } else {
        *operation = "stdin";
        let count = stdin_batch::run(&catalog, opts.batching, shutdown).await?;
        Event::StdinComplete { changes: count }.log();
        println!("Committed {count} changes");
    }
    Ok(())
}
