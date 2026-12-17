//! Consume ordered journal pages, stopping only at a snapshot cut or a complete END.
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;

const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_ROWS: usize = 10_000;

#[derive(Deserialize)]
pub struct Plan {
    generation: String,
    pg: bool,
    limit: usize,
    tables: HashMap<String, Frontier>,
}
#[derive(Deserialize)]
struct Frontier {
    sequence: u64,
    cursor: u64,
    partial: bool,
    count: usize,
}

pub type Page = Vec<(u64, Value)>;

fn pg_id(id: &str) -> Result<(u64, u64)> {
    let (xid, lsn) = id.split_once(':').context("missing LSN")?;
    Ok((xid.parse::<u64>()?, lsn.parse::<u64>()?))
}

impl Plan {
    pub fn assemble(&self, mut page: impl FnMut(u64, bool) -> Result<Page>) -> Result<Value> {
        let low = self
            .tables
            .values()
            .min_by_key(|t| t.sequence)
            .context("no routes")?;
        let high = self.tables.values().max_by_key(|t| t.sequence).unwrap();
        let replay = high.sequence != low.sequence;
        let limit = if replay { high.count } else { self.limit };
        ensure!((1..=128).contains(&self.limit) && (1..=128).contains(&limit));
        for t in self.tables.values() {
            let expected = if t.sequence == low.sequence {
                low
            } else {
                high
            };
            ensure!(
                t.sequence - low.sequence <= 1
                    && t.cursor == expected.cursor
                    && t.partial == expected.partial
                    && t.count == expected.count,
                "divergent frontiers"
            );
        }
        let snapshot = low.sequence == 0 || low.partial;
        let mut cursor = low.cursor;
        let mut tx: Option<String> = None;
        let mut last_lsn: Option<u64> = None;
        let mut events = Vec::new();
        let mut parts = Vec::new();
        let (mut size, mut total, mut rows) = (0, 0, 0);
        let mut committed = cursor;
        'pages: loop {
            let batch = page(cursor, parts.is_empty())?;
            if batch.is_empty() {
                break;
            }
            for (seq, msg) in batch {
                ensure!(seq > cursor, "unordered journal");
                cursor = seq;
                size += serde_json::to_vec(&msg)?.len();
                ensure!(size <= MAX_BYTES, "transaction exceeds staging limit");
                let mut partial = false;
                match msg["status"].as_str() {
                    Some("BEGIN") => {
                        ensure!(!snapshot && tx.is_none() && events.is_empty());
                        let id = msg["id"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .context("missing transaction")?;
                        if self.pg {
                            last_lsn = Some(pg_id(id)?.1);
                        }
                        tx = Some(id.into());
                        continue;
                    }
                    Some("END") => {
                        let id = tx.as_deref().context("END without BEGIN")?;
                        let end = msg["id"].as_str().context("missing END id")?;
                        ensure!(msg["event_count"].as_u64() == Some(events.len() as u64));
                        if self.pg {
                            let (xid, _) = pg_id(id)?;
                            let (end_xid, end_lsn) = pg_id(end)?;
                            ensure!(
                                end_xid == xid && last_lsn.is_some_and(|prev| end_lsn >= prev),
                                "invalid PostgreSQL END boundary"
                            );
                        } else {
                            ensure!(id == end);
                        }
                        if events.is_empty() {
                            tx = None;
                            last_lsn = None;
                            size = 0;
                            continue;
                        }
                    }
                    _ => {
                        let src = &msg["source"];
                        ensure!(
                            self.tables
                                .contains_key(src["table"].as_str().context("missing table")?)
                                && src["connector"] == if self.pg { "postgresql" } else { "mysql" }
                        );
                        ensure!(events.len() < MAX_ROWS, "transaction exceeds staging limit");
                        if snapshot {
                            ensure!(
                                msg["op"] == "r"
                                    && matches!(
                                        src["snapshot"].as_str(),
                                        Some(
                                            "first"
                                                | "true"
                                                | "first_in_data_collection"
                                                | "last_in_data_collection"
                                                | "last"
                                        )
                                    )
                            );
                            let last = src["snapshot"] == "last";
                            events.push(msg);
                            // A prior writer may have used a different byte estimator.
                            // The committed cursor fixes the exact snapshot cut.
                            if replay {
                                ensure!(cursor <= high.cursor && events.len() <= 1000);
                                if cursor < high.cursor {
                                    ensure!(!last);
                                    continue;
                                }
                                ensure!(high.partial != last);
                            } else if !last && events.len() < 1000 && size < MAX_BYTES / 2 {
                                continue;
                            }
                            partial = !last;
                        } else {
                            let id = tx.as_deref().context("row outside transaction")?;
                            let row = &msg["transaction"];
                            ensure!(
                                matches!(msg["op"].as_str(), Some("c" | "u" | "d"))
                                    && row["total_order"].as_u64() == Some(events.len() as u64 + 1)
                            );
                            if self.pg {
                                let (xid, _) = pg_id(id)?;
                                let lsn = src["lsn"].as_u64().context("missing row LSN")?;
                                ensure!(
                                    src["txId"].as_u64() == Some(xid)
                                        && last_lsn.is_some_and(|prev| lsn >= prev)
                                        && row["id"] == format!("{xid}:{lsn}")
                                );
                                last_lsn = Some(lsn);
                            } else {
                                ensure!(row["id"] == id)
                            }
                            events.push(msg);
                            continue;
                        }
                    }
                }
                rows += events.len();
                total += size;
                if !parts.is_empty() && (rows > MAX_ROWS || total > MAX_BYTES) {
                    break 'pages;
                }
                let mut part = json!({
                    "generation": self.generation,
                    "sequence": low.sequence.checked_add(1).context("sequence overflow")?,
                    "snapshot": if partial {"partial"}else{"complete"},
                    "cursor": cursor,
                    "transaction": tx.take()
                });
                part["events"] = Value::Array(std::mem::take(&mut events));
                parts.push(part);
                committed = cursor;
                last_lsn = None;
                size = 0;
                if snapshot || parts.len() == limit {
                    break 'pages;
                }
            }
        }
        ensure!(
            !replay || (parts.len() == limit && committed == high.cursor),
            "missing replay boundary"
        );
        Ok(Value::Array(parts))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan() -> Plan {
        serde_json::from_value(json!({"generation":"x","pg":false,"limit":1,
          "tables":{"orders":{"sequence":8,"cursor":0,"partial":false,"count":1}}
        }))
        .unwrap()
    }

    fn run(plan: &Plan, rows: Vec<Value>) -> Result<Value> {
        // Force one record per page to cover BEGIN and END across page boundaries.
        plan.assemble(|cursor, _| {
            Ok(rows
                .get(cursor as usize)
                .map(|v| vec![(cursor + 1, v.clone())])
                .unwrap_or_default())
        })
    }

    #[test]
    fn empty_transactions_never_advance_alone() {
        let begin = json!({"status":"BEGIN","id":"a"});
        let end = json!({"status":"END","id":"a","event_count":0});
        assert_eq!(
            run(&plan(), vec![begin.clone(), end.clone()]).unwrap(),
            json!([])
        );
        for bad in [
            json!({"id":"b","event_count":0}),
            json!({"id":"a","event_count":false}),
            json!({"id":"a","event_count":1}),
        ] {
            let mut invalid = bad;
            invalid["status"] = json!("END");
            assert!(run(&plan(), vec![begin.clone(), invalid]).is_err());
        }
        let row = json!({"source":{"table":"orders","connector":"mysql"},"op":"u","transaction":{"id":"b","total_order":1}});
        let mut rows = vec![begin, end, json!({"status":"BEGIN","id":"b"}), row.clone()];
        assert_eq!(run(&plan(), rows.clone()).unwrap(), json!([]));
        rows.push(json!({"status":"END","id":"b","event_count":1}));
        let part = &run(&plan(), rows).unwrap()[0];
        assert_eq!(part["sequence"], 9);
        assert_eq!(part["cursor"], 5);
        assert_eq!(part["events"], json!([row]));
    }

    #[test]
    fn snapshot_replay_pins_exact_boundary() {
        let mut p = plan();
        p.tables.get_mut("orders").unwrap().sequence = 0;
        p.tables.insert(
            "ledger".into(),
            Frontier {
                sequence: 1,
                cursor: 1,
                partial: true,
                count: 1,
            },
        );
        let row = |state: &str| json!({"op":"r","source":{"connector":"mysql","table":"orders","snapshot":state}});
        assert_eq!(
            run(&p, vec![row("first"), row("last")]).unwrap()[0]["cursor"],
            1
        );
        assert!(run(&p, vec![row("last")]).is_err());
    }

    #[test]
    fn pg_validates_lsn_order_and_transaction_identity() {
        let mut p = plan();
        p.pg = true;
        let rows = vec![
            json!({"status":"BEGIN","id":"5:10"}),
            json!({"source":{"connector":"postgresql","table":"orders","lsn":11,"txId":5},"op":"d","transaction":{"id":"5:11","total_order":1}}),
            json!({"status":"END","id":"5:12","event_count":1}),
        ];
        assert_eq!(run(&p, rows.clone()).unwrap()[0]["cursor"], 3);
        for (key, value) in [("lsn", 9), ("txId", 7)] {
            let mut bad = rows.clone();
            bad[1]["source"][key] = json!(value);
            assert!(run(&p, bad).is_err());
        }
        let mut bad = rows.clone();
        bad[1]["transaction"]["total_order"] = json!(2);
        assert!(run(&p, bad).is_err());
        for bad_end in ["5", "5:10", "6:12"] {
            let mut bad = rows.clone();
            bad[2]["id"] = json!(bad_end);
            assert!(run(&p, bad).is_err());
        }
    }
}
