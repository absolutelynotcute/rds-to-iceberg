//! Closed event schema: never serialize requests, row values or error chains.
use clap::ValueEnum;
use serde::Serialize;
use std::{
    io::Write,
    net::SocketAddr,
    sync::OnceLock,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Default, ValueEnum)]
pub enum Format {
    #[default]
    Text,
    Json,
}

#[derive(Clone, Copy, Default, ValueEnum, Serialize, PartialOrd, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Level {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
}

#[derive(Clone, Copy, Default, clap::Args)]
#[group(id = "logging")]
pub struct Options {
    /// Application diagnostics on stderr; does not affect command output.
    #[arg(long, value_enum, default_value = "text")]
    pub log_format: Format,
    /// Most verbose application level to emit.
    #[arg(long, value_enum, default_value = "info")]
    log_level: Level,
}

static OPTIONS: OnceLock<Options> = OnceLock::new();

pub fn configure(options: Options) {
    OPTIONS
        .set(options)
        .unwrap_or_else(|_| panic!("logging already configured"));
}

#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event<'a> {
    Initialized,
    Listening {
        address: SocketAddr,
    },
    Delivery {
        batch_id: &'a str,
        status: u16,
    },
    Excluded {
        batch_id: &'a str,
        records: usize,
    },
    StdinBatch {
        batch_id: &'a str,
        records: usize,
        success: bool,
    },
    Transaction {
        batch_id: &'a str,
        transaction_id: &'a str,
        operation: &'static str,
        phase: &'static str,
    },
    StdinComplete {
        changes: usize,
    },
    Stopped,
    Failed {
        operation: &'static str,
    },
}

// These identify publication attempts, never source transactions or receipts.
pub async fn transaction<T, E>(
    batch_id: &str,
    operation: &'static str,
    work: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let transaction_id = uuid::Uuid::new_v4().to_string();
    let emit = |phase| {
        Event::Transaction {
            batch_id,
            transaction_id: &transaction_id,
            operation,
            phase,
        }
        .log()
    };
    emit("started");
    let result = work.await;
    emit(if result.is_ok() { "committed" } else { "error" });
    result
}

impl Event<'_> {
    pub fn log(self) {
        let options = OPTIONS.get().copied().unwrap_or_default();
        let level = match self {
            Self::Failed { .. } => Level::Error,
            Self::Transaction { phase: "error", .. }
            | Self::StdinBatch { success: false, .. }
            | Self::Delivery { status: 500, .. } => Level::Error,
            Self::Transaction { .. }
            | Self::StdinBatch { .. }
            | Self::Delivery {
                status: 200 | 202, ..
            } => Level::Debug,
            Self::Delivery { .. } => Level::Warn,
            _ => Level::Info,
        };
        if level > options.log_level {
            return;
        }
        let line = match options.log_format {
            Format::Json => {
                let mut record = serde_json::json!(self);
                record["level"] = serde_json::json!(level);
                record["timestamp_ms"] = serde_json::json!(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .ok()
                        .map(|d| d.as_millis())
                );
                record.to_string()
            }
            Format::Text => match self {
                Self::Initialized => "Initialized warehouse; restart without --initialize".into(),
                Self::Listening { address } => format!("Listening on {address}"),
                Self::Delivery { batch_id, status } => {
                    format!("POST /events: HTTP {status} batch_id={batch_id}")
                }
                Self::Excluded { batch_id, records } => {
                    format!("Excluded {records} events by table rules batch_id={batch_id}")
                }
                Self::StdinBatch {
                    batch_id,
                    records,
                    success,
                } => format!("stdin batch_id={batch_id} records={records} success={success}"),
                Self::Transaction {
                    batch_id,
                    transaction_id,
                    operation,
                    phase,
                } => format!(
                    "{operation} {phase} batch_id={batch_id} transaction_id={transaction_id}"
                ),
                Self::StdinComplete { .. } => return, // Already reported on stdout.
                Self::Stopped => "HTTP writer stopped".into(),
                Self::Failed { operation } => format!("{operation} failed"),
            },
        };
        // A closed log pipe must not panic a writer after a durable commit.
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    }
}
