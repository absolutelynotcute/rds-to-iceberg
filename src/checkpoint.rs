//! Opt-in ordered transaction protocol for a trusted capture producer.
//! Debezium Server's plain HTTP sink does not supply these boundaries.
use crate::publish::SequenceError;
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::SqliteConnection;

fn checksum(seq: i64, receipt: &[u8], text: &str) -> Vec<u8> {
    Sha256::new()
        .chain_update(seq.to_be_bytes())
        .chain_update(receipt)
        .chain_update(text.as_bytes())
        .finalize()
        .to_vec()
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "connector", rename_all = "lowercase", deny_unknown_fields)]
pub(crate) enum Offset {
    Postgresql {
        lsn: i64,
    },
    Mysql {
        file: String,
        pos: i64,
        gtid: Option<String>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Boundary {
    pub(crate) partition: String,
    pub(crate) transaction_id: String,
    pub(crate) event_count: usize,
    pub(crate) previous_sequence: i64,
    pub(crate) offset: Offset,
}

fn binlog(file: &str) -> Result<(&str, u64)> {
    let (prefix, number) = file.rsplit_once('.').context("missing binlog suffix")?;
    ensure!(
        !prefix.is_empty() && number.bytes().all(|c| c.is_ascii_digit()),
        "invalid binlog name"
    );
    Ok((prefix, number.parse()?))
}

impl Boundary {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            self.previous_sequence >= 0 && self.event_count > 0,
            "invalid source boundary"
        );
        for value in [&self.partition, &self.transaction_id] {
            ensure!(
                !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control),
                "invalid source identity"
            );
        }
        match &self.offset {
            Offset::Postgresql { lsn } => ensure!(*lsn > 0, "invalid commit LSN"),
            Offset::Mysql { file, pos, gtid } => {
                ensure!(
                    *pos >= 4
                        && file.len() <= 255
                        && gtid
                            .as_ref()
                            .is_none_or(|s| !s.is_empty() && s.len() <= 256),
                    "invalid binlog offset"
                );
                binlog(file)?;
            }
        }
        Ok(())
    }

    fn follows(&self, prior: &Self) -> Result<bool> {
        Ok(match (&prior.offset, &self.offset) {
            (Offset::Postgresql { lsn: a }, Offset::Postgresql { lsn: b }) => b > a,
            (
                Offset::Mysql {
                    file: a, pos: x, ..
                },
                Offset::Mysql {
                    file: b, pos: y, ..
                },
            ) => {
                let (p, i) = binlog(a)?;
                let (q, j) = binlog(b)?;
                p == q && (j, y) > (i, x)
            }
            _ => false,
        })
    }

    pub async fn record(
        &self,
        db: &mut SqliteConnection,
        sequence: i64,
        receipt: &[u8],
    ) -> Result<()> {
        let prior: Option<(i64, String)> = sqlx::query_as(
            "SELECT seq,boundary FROM ice1_source_log WHERE partition=? ORDER BY seq DESC LIMIT 1",
        )
        .bind(&self.partition)
        .fetch_optional(&mut *db)
        .await?;
        let valid = match prior {
            None => self.previous_sequence == 0,
            Some((seq, text)) => {
                self.previous_sequence == seq && self.follows(&serde_json::from_str(&text)?)?
            }
        };
        ensure!(
            valid,
            SequenceError("source predecessor or position mismatch")
        );
        let text = serde_json::to_string(self)?;
        let result = sqlx::query(
            "INSERT INTO ice1_source_log(seq,partition,txn,boundary,checksum) VALUES(?,?,?,?,?)
             ON CONFLICT(partition,txn) DO NOTHING",
        )
        .bind(sequence)
        .bind(&self.partition)
        .bind(&self.transaction_id)
        .bind(&text)
        .bind(checksum(sequence, receipt, &text))
        .execute(db)
        .await?;
        ensure!(
            result.rows_affected() == 1,
            SequenceError("transaction already published under another delivery")
        );
        Ok(())
    }
}

pub fn unpack(mut value: Value) -> Result<(Boundary, Value)> {
    let wrapper = value
        .as_object_mut()
        .context("expected source transaction")?;
    ensure!(wrapper.len() == 2, "expected checkpoint and events");
    let boundary: Boundary =
        serde_json::from_value(wrapper.remove("checkpoint").context("missing checkpoint")?)?;
    boundary.validate()?;
    let events = wrapper.remove("events").context("missing events")?;
    let array = events.as_array().context("expected event array")?;
    ensure!(
        array.len() == boundary.event_count,
        "incomplete source transaction"
    );
    let connector = match boundary.offset {
        Offset::Postgresql { .. } => "postgresql",
        Offset::Mysql { .. } => "mysql",
    };
    for (i, v) in array.iter().enumerate() {
        let event = v.get("payload").unwrap_or(v);
        ensure!(
            event["source"]["name"] == boundary.partition
                && event["source"]["connector"] == connector
                && event["transaction"]["id"] == boundary.transaction_id
                && event["transaction"]["total_order"].as_u64() == Some(i as u64 + 1)
                && matches!(event["op"].as_str(), Some("c" | "u" | "d")),
            "wrong partition, transaction identity or event order"
        );
    }
    Ok((boundary, events))
}

pub async fn create(db: &mut SqliteConnection) -> Result<()> {
    sqlx::query("CREATE TABLE ice1_source_log(seq INTEGER PRIMARY KEY CHECK(seq>0), partition TEXT NOT NULL, txn TEXT NOT NULL, boundary TEXT NOT NULL, checksum BLOB NOT NULL CHECK(length(checksum)=32), UNIQUE(partition,txn))").execute(&mut *db).await?;
    sqlx::query("CREATE INDEX ice1_source_latest ON ice1_source_log(partition,seq)")
        .execute(db)
        .await?;
    Ok(())
}

// Stream through the log so verification does not materialize every receipt.
pub async fn verify(db: &mut SqliteConnection, last: i64) -> Result<()> {
    use futures::TryStreamExt;
    type Entry = (
        i64,
        String,
        String,
        String,
        Vec<u8>,
        Vec<u8>,
        Option<i64>,
        Option<String>,
    );
    let mut rows = sqlx::query_as::<_, Entry>(
        "SELECT seq,partition,txn,boundary,checksum,digest,lag(seq) OVER w,lag(boundary) OVER w
         FROM ice1_source_log JOIN ice1_deliveries ON id=CAST(seq AS TEXT)
         WINDOW w AS (PARTITION BY partition ORDER BY seq)",
    )
    .fetch(db);
    let mut count = 0;
    while let Some((seq, partition, txn, text, hash, receipt, prior_seq, prior)) =
        rows.try_next().await?
    {
        ensure!(
            hash == checksum(seq, &receipt, &text),
            "source boundary checksum mismatch"
        );
        let boundary: Boundary = serde_json::from_str(&text)?;
        boundary.validate()?;
        ensure!(
            seq > 0
                && seq <= last
                && boundary.partition == partition
                && boundary.transaction_id == txn
                && boundary.previous_sequence == prior_seq.unwrap_or(0),
            "source ledger mismatch"
        );
        if let Some(prior) = prior {
            ensure!(
                boundary.follows(&serde_json::from_str(&prior)?)?,
                "source offset regression"
            );
        }
        count += 1i64;
    }
    ensure!(count == last, "source ledger incomplete");
    Ok(())
}
