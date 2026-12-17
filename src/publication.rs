//! Plan all participants before starting any irreversible catalog updates.
use super::{Cache, Request, Store, prepare};
use anyhow::{Context, Result, ensure};
use iceberg::spec::TableMetadata;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    io::{BufRead, Write},
};

#[derive(Deserialize)]
pub struct Group {
    owner: String,
    digest: String,
    batch: Batch,
    targets: Vec<Target>,
}
#[derive(Deserialize)]
struct Batch {
    generation: String,
    sequence: u64,
    cursor: Option<u64>,
    snapshot: Option<String>,
    #[serde(default)]
    transactions: Vec<Value>,
    events: Vec<Value>,
}
#[derive(Deserialize)]
struct Target {
    source: String,
    table: [String; 2],
    location: String,
    metadata: TableMetadata,
}

impl Group {
    fn plan(self) -> Result<Vec<Request>> {
        let batch = self.batch;
        let seq = batch.sequence;
        let cursor = batch.cursor.unwrap_or(seq);
        ensure!(
            seq > 0
                && !self.targets.is_empty()
                && !batch.events.is_empty()
                && self.digest.len() == 64
        );
        let mut routes = HashMap::new();
        let mut destinations = HashSet::new();
        for t in &self.targets {
            ensure!(
                routes.insert(t.source.clone(), Vec::new()).is_none()
                    && destinations.insert(t.table.clone()),
                "duplicate route"
            );
        }
        let standalone = self.targets.len() == 1 && self.targets[0].source.is_empty();
        if standalone {
            routes.insert(String::new(), batch.events);
        } else {
            for event in batch.events {
                let name = event["source"]["table"]
                    .as_str()
                    .context("missing source")?;
                routes.get_mut(name).context("unknown source")?.push(event);
            }
        }
        let mut requests = Vec::new();
        for t in self.targets {
            let props = t.metadata.properties();
            ensure!(
                props.get("ice1.owner") == Some(&self.owner)
                    && props.get("ice1.generation") == Some(&batch.generation),
                "wrong owner or generation"
            );
            let current = props
                .get("ice1.sequence")
                .context("missing sequence")?
                .parse::<u64>()?;
            if current == seq {
                // The canonical digest covers every event, including other participants.
                ensure!(
                    props.get("ice1.group") == Some(&self.digest)
                        && props.get("ice1.participant") == Some(&t.source)
                        && props.get("ice1.cursor") == Some(&cursor.to_string()),
                    "conflicting delivery"
                );
                continue;
            }
            ensure!(current == seq - 1, "out of order delivery");
            let previous = json!({
                "snapshot_id":t.metadata.current_snapshot().map(|s|s.snapshot_id()),
                "group":props.get("ice1.group"),
                "state":props.get("ice1.snapshot"),
                "participant":props.get("ice1.participant")
            });
            let digest = Sha256::new()
                .chain_update(&self.digest)
                .chain_update(t.source.as_bytes())
                .finalize();
            let properties = HashMap::from([
                ("ice1.sequence".into(), seq.to_string()),
                ("ice1.previous".into(), previous.to_string()),
                (
                    "ice1.group".into(),
                    if standalone {
                        String::new()
                    } else {
                        self.digest.clone()
                    },
                ),
                ("ice1.participant".into(), t.source.clone()),
                (
                    "ice1.count".into(),
                    batch.transactions.len().max(1).to_string(),
                ),
                (
                    "ice1.transactions".into(),
                    serde_json::to_string(&batch.transactions)?,
                ),
                (
                    "ice1.digest".into(),
                    if standalone {
                        self.digest.clone()
                    } else {
                        format!("{digest:x}")
                    },
                ),
                (
                    "ice1.snapshot".into(),
                    batch.snapshot.clone().unwrap_or_else(|| "complete".into()),
                ),
                ("ice1.cursor".into(), cursor.to_string()),
            ]);
            requests.push(Request {
                table: t.table,
                location: t.location,
                metadata: Some(t.metadata),
                properties,
                schema: None,
                expire: vec![],
                events: routes.remove(&t.source),
            });
        }
        Ok(requests)
    }

    pub async fn publish(
        self,
        store: &Store,
        cache: &mut Cache,
        input: &mut impl BufRead,
    ) -> Result<Value> {
        let requests = self.plan()?;
        let mut staged = Vec::new();
        let mut size = 0usize;
        for req in requests {
            let next = prepare(req, store, cache).await?;
            size += next.files.iter().map(|(_, data)| data.len()).sum::<usize>();
            ensure!(
                size <= 256 * 1024 * 1024,
                "group exceeds staged output limit"
            );
            staged.push(next);
        }
        for next in staged {
            let target = next.table.clone();
            let reply = next.commit(store, cache).await?;
            if reply.get("conflict").is_some() {
                return Ok(reply);
            }
            // If the parent dies, stop before the next table. Recovery reloads
            // catalog pointers and verifies the committed group digest first.
            let mut out = std::io::stdout().lock();
            writeln!(out, "{}", json!({"committed":target,"receipt":reply}))?;
            out.flush()?;
            let mut ack = String::new();
            input.read_line(&mut ack)?;
            ensure!(ack == "ok\n", "lost coordinator");
        }
        Ok(json!({"done":true,"reads":cache.reads,"parquet_reads":cache.parquet_reads}))
    }
}
