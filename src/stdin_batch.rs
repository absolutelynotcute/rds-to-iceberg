//! Bound NDJSON input independently of HTTP delivery boundaries.
use crate::{
    input,
    sink::{self, Sink},
};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::io::{BufRead, Read};
use tokio::{
    sync::mpsc,
    time::{Duration, Instant, sleep_until},
};

#[derive(clap::Args, Default, PartialEq)]
#[group(id = "stdin_batch")]
pub struct Options {
    /// Stdin records per batch (default 1000).
    #[arg(long, conflicts_with_all=["listen", "initialize"], value_parser=clap::value_parser!(u32).range(1..))]
    batch_records: Option<u32>,
    /// Stdin batch and individual line byte limit, excluding delimiters (default 8388608).
    #[arg(long, conflicts_with_all=["listen", "initialize"], value_parser=clap::value_parser!(u32).range(1..=1073741824))]
    batch_bytes: Option<u32>,
    /// Maximum stdin batching delay from the first record, in ms (default 1000).
    #[arg(long, conflicts_with_all=["listen", "initialize"], value_parser=clap::value_parser!(u32).range(1..))]
    batch_latency_ms: Option<u32>,
}

struct Line {
    number: usize,
    bytes: Vec<u8>,
}

fn read_line(reader: &mut impl BufRead, number: usize, limit: usize) -> Result<Option<Line>> {
    let mut bytes = Vec::new();
    // Allow CRLF at exactly the limit, but never buffer an unbounded line.
    if reader
        .take(limit as u64 + 2)
        .read_until(b'\n', &mut bytes)?
        == 0
    {
        return Ok(None);
    }
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
    ensure!(
        bytes.len() <= limit,
        "line {number} exceeds --batch-bytes ({limit})"
    );
    Ok(Some(Line { number, bytes }))
}

async fn flush(
    catalog: &Sink,
    batch: &mut Vec<Value>,
    shutdown: &crate::Shutdown,
) -> Result<usize> {
    let batch_id = uuid::Uuid::new_v4().to_string();
    let records = batch.len();
    let result = async {
        let groups = catalog.decode(Value::Array(std::mem::take(batch)))?;
        ensure!(
            !shutdown.expired(),
            "stdin shutdown deadline reached before starting next batch; reconcile input before resuming"
        );
        sink::ingest_batch(catalog, groups, None, &batch_id).await
    }.await;
    crate::logging::Event::StdinBatch {
        batch_id: &batch_id,
        records,
        success: result.is_ok(),
    }
    .log();
    result
}

pub async fn run(catalog: &Sink, options: Options, shutdown: crate::Shutdown) -> Result<usize> {
    let stop = shutdown.clone().wait();
    tokio::pin!(stop);
    let records = options.batch_records.unwrap_or(1000) as usize;
    let limit = options.batch_bytes.unwrap_or(8 * 1024 * 1024) as usize;
    let delay = Duration::from_millis(options.batch_latency_ms.unwrap_or(1000).into());
    // A blocking stdin read cannot be cancelled safely. Keep it off the runtime
    // and signal EOF explicitly so reader failure never looks like clean EOF.
    let (tx, mut rx) = mpsc::channel(1);
    std::thread::Builder::new()
        .name("ndjson".into())
        .spawn(move || {
            let mut reader = std::io::stdin().lock();
            for number in 1.. {
                let line = read_line(&mut reader, number, limit);
                let done = !matches!(line, Ok(Some(_)));
                if tx.blocking_send(line).is_err() || done {
                    break;
                }
            }
        })?;
    let mut batch = Vec::new();
    let mut bytes = 0;
    let mut count = 0;
    let mut deadline = Instant::now();
    let mut stopping = false;
    let mut last_line = 0;
    loop {
        // Only interrupt input waits, never a publication. Closing the receiver
        // admits no more sends but preserves already queued records and errors.
        let message = tokio::select! {
            biased;
            _ = &mut stop, if !stopping => {
                stopping = true;
                rx.close();
                continue;
            }
            _ = sleep_until(deadline), if !batch.is_empty() => {
                count += flush(catalog, &mut batch, &shutdown).await?;
                bytes = 0;
                continue;
            }
            message = rx.recv() => message,
        };
        if stopping && message.is_none() {
            if !batch.is_empty() {
                count += flush(catalog, &mut batch, &shutdown).await?;
            }
            anyhow::bail!(
                "stdin interrupted before EOF: committed {count} changes through line {last_line}; reconcile remaining input before resuming"
            );
        }
        let Some(line) = message.context("stdin reader stopped before EOF")?? else {
            if !batch.is_empty() {
                count += flush(catalog, &mut batch, &shutdown).await?;
            }
            return Ok(count);
        };
        last_line = line.number;
        let text =
            std::str::from_utf8(&line.bytes).with_context(|| format!("line {}", line.number))?;
        if text.trim().is_empty() {
            continue;
        }
        if bytes + line.bytes.len() > limit {
            count += flush(catalog, &mut batch, &shutdown).await?;
            bytes = 0;
        }
        if batch.is_empty() {
            deadline = Instant::now() + delay;
        }
        let event =
            input::parse_events(&line.bytes).with_context(|| format!("line {}", line.number))?;
        bytes += line.bytes.len();
        batch.push(event);
        if batch.len() == records || bytes == limit {
            count += flush(catalog, &mut batch, &shutdown).await?;
            bytes = 0;
        }
    }
}
