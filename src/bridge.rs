//! Serial, single-partition Debezium HTTP handoff. Intermediate 202 responses
//! acknowledge a durable inbox entry. Only a terminal response publishes rows.
use crate::{
    checkpoint::{Boundary, Offset},
    event::{self, Groups},
    sink::Sink,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::SqliteConnection;

const MAX_MESSAGES: i64 = 10_002;
const MAX_BYTES: i64 = 16 * 1024 * 1024;

#[derive(Debug)]
pub struct Invalid;
impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid Debezium transaction fragment")
    }
}
impl std::error::Error for Invalid {}

pub enum Action {
    Queued,
    Replay,
    Publish(Box<Groups>, String),
}

#[derive(Clone)]
pub struct Terminal {
    key: Vec<u8>,
    hash: Vec<u8>,
    pending: i64,
    head: Vec<u8>,
}

// Bind message identities, order and normalized contents. The singleton also
// detects loss of the final buffered fragment, which gap checks cannot see.
fn extend(head: &[u8], seq: i64, ord: i64, key: &[u8], digest: &[u8]) -> Vec<u8> {
    Sha256::new()
        .chain_update(head)
        .chain_update(seq.to_be_bytes())
        .chain_update(ord.to_be_bytes())
        .chain_update(key)
        .chain_update(digest)
        .finalize()
        .to_vec()
}

async fn advance(
    db: &mut SqliteConnection,
    head: &[u8],
    next: Vec<u8>,
    count: i64,
    bytes: i64,
) -> Result<()> {
    let result = sqlx::query(
        "UPDATE ice1_handoff SET head=?,pending=?,bytes=? WHERE singleton=1 AND head=?",
    )
    .bind(next)
    .bind(count)
    .bind(bytes)
    .bind(head)
    .execute(db)
    .await?;
    ensure!(result.rows_affected() == 1, "inbox changed during handoff");
    Ok(())
}

impl Terminal {
    pub async fn finish(self, db: &mut SqliteConnection, seq: i64) -> Result<()> {
        let next = extend(&self.head, seq, self.pending, &self.key, &self.hash);
        advance(db, &self.head, next, 0, 0).await?;
        let changed =
            sqlx::query("UPDATE ice1_inbox SET body=NULL WHERE seq=? AND body IS NOT NULL")
                .bind(seq)
                .execute(&mut *db)
                .await?;
        ensure!(
            changed.rows_affected() == self.pending as u64,
            "inbox changed during publication"
        );
        sqlx::query("INSERT INTO ice1_inbox(k,digest,seq,ordinal) VALUES(?,?,?,?)")
            .bind(self.key)
            .bind(self.hash)
            .bind(seq)
            .bind(self.pending)
            .execute(db)
            .await?;
        Ok(())
    }
}

pub async fn create(db: &mut SqliteConnection) -> Result<()> {
    sqlx::query("CREATE TABLE ice1_handoff(singleton INTEGER PRIMARY KEY CHECK(singleton=1),head BLOB NOT NULL CHECK(length(head)=32),pending INTEGER NOT NULL CHECK(pending>=0),bytes INTEGER NOT NULL CHECK(bytes>=0))").execute(&mut *db).await?;
    sqlx::query("INSERT INTO ice1_handoff VALUES(1,zeroblob(32),0,0)")
        .execute(&mut *db)
        .await?;
    sqlx::query("CREATE TABLE ice1_inbox(k BLOB PRIMARY KEY NOT NULL CHECK(length(k)=32),digest BLOB NOT NULL CHECK(length(digest)=32),seq INTEGER NOT NULL CHECK(seq>0),ordinal INTEGER NOT NULL CHECK(ordinal>=0),body BLOB, UNIQUE(seq,ordinal))").execute(db).await?;
    Ok(())
}

pub async fn verify(db: &mut SqliteConnection, last: i64) -> Result<i64> {
    use futures::TryStreamExt;
    let (expected, count, size): (Vec<u8>, i64, i64) =
        sqlx::query_as("SELECT head,pending,bytes FROM ice1_handoff WHERE singleton=1")
            .fetch_one(&mut *db)
            .await?;
    let mut head = vec![0; 32];
    let mut rows = sqlx::query_as::<_, (i64, i64, Vec<u8>, Vec<u8>, Option<Vec<u8>>)>(
        "SELECT seq,ordinal,k,digest,body FROM ice1_inbox ORDER BY seq,ordinal",
    )
    .fetch(db);
    let (mut seq, mut n, mut bytes) = (0i64, 0i64, 0usize);
    while let Some((s, i, key, digest, body)) = rows.try_next().await? {
        head = extend(&head, s, i, &key, &digest);
        if s != seq {
            ensure!(seq.checked_add(1) == Some(s), "inbox sequence gap");
            seq = s;
            n = 0;
        }
        ensure!(
            i == n && n < MAX_MESSAGES && digest.len() == 32,
            "invalid inbox order"
        );
        n += 1;
        if let Some(data) = body {
            bytes += data.len();
            ensure!(
                last.checked_add(1) == Some(seq)
                    && bytes <= MAX_BYTES as usize
                    && Sha256::digest(&data).as_slice() == digest,
                "invalid pending inbox entry"
            );
        } else {
            ensure!(seq <= last, "inbox data missing");
        }
    }
    ensure!(seq >= last, "missing inbox history");
    let pending = if seq > last { n } else { 0 };
    ensure!(
        head == expected && count == pending && size == bytes as i64,
        "inbox integrity mismatch"
    );
    Ok(pending)
}

fn payload(v: &Value) -> &Value {
    v.get("payload").unwrap_or(v)
}
fn pg_id(text: &str) -> Result<(i64, i64)> {
    let (x, l) = text.split_once(':').ok_or(Invalid)?;
    Ok((x.parse().context(Invalid)?, l.parse().context(Invalid)?))
}

fn mysql_id(text: &str) -> Result<(&str, i64)> {
    let (file, pos) = text
        .strip_prefix("file=")
        .and_then(|s| s.split_once(",pos="))
        .ok_or(Invalid)?;
    let pos = pos.parse().context(Invalid)?;
    ensure!(pos>=4 && !file.is_empty() && file.len()<=255 &&
        file.rsplit_once('.').is_some_and(|(prefix,suffix)| !prefix.is_empty() && suffix.parse::<u64>().is_ok()), Invalid);
    Ok((file, pos))
}

fn position(source: &Value) -> Result<Offset> {
    match source["connector"].as_str() {
        Some("postgresql") => Ok(Offset::Postgresql {
            lsn: source["lsn"].as_i64().ok_or(Invalid)?,
        }),
        Some("mysql") => Ok(Offset::Mysql {
            file: source["file"].as_str().ok_or(Invalid)?.to_owned(),
            pos: source["pos"].as_i64().ok_or(Invalid)?,
            gtid: source["gtid"].as_str().map(str::to_owned),
        }),
        _ => Err(Invalid.into()),
    }
}

fn snapshot_key(sink: &Sink, input: &Value) -> Result<Value> {
    let groups =
        event::group_rows(input.clone(), &sink.rules, &sink.placeholder, None).context(Invalid)?;
    let (name, rows) = groups.rows.first_key_value().ok_or(Invalid)?;
    let keys = sink
        .rules
        .keys(name)
        .filter(|k| !k.is_empty())
        .ok_or(Invalid)?;
    let row = rows.first().ok_or(Invalid)?;
    let mut identity = vec![];
    for k in keys {
        let v = row.get(k).ok_or(Invalid)?;
        ensure!(v.is_i64() || v.is_boolean() || v.is_string(), Invalid);
        identity.push(v);
    }
    Ok(json!(["snapshot", name, identity]))
}

pub async fn accept(sink: &Sink, stream: &str, mut input: Value) -> Result<Action> {
    sink.check_space(0)?;
    // Processing timestamps change on redelivery. Keep all business values and source coordinates.
    let p = if input.get("payload").is_some() {
        ensure!(
            input
                .as_object()
                .is_some_and(|o| o.keys().all(|k| matches!(k.as_str(), "schema" | "payload"))),
            Invalid
        );
        &mut input["payload"]
    } else {
        &mut input
    };
    let obj = p.as_object_mut().ok_or(Invalid)?;
    for k in ["ts_ms", "ts_us", "ts_ns"] {
        obj.remove(k);
    }
    let v = payload(&input);
    let snapshot = v["op"] == "r";
    let status = v["status"].as_str();
    let begin = status == Some("BEGIN");
    let end = status == Some("END");
    let control = begin || end;
    let src = &v["source"];
    let marker = src["snapshot"].as_str();
    let id = if control {
        v["id"].as_str().ok_or(Invalid)?
    } else if snapshot {
        "snapshot"
    } else {
        v["transaction"]["id"].as_str().ok_or(Invalid)?
    };
    ensure!(!id.is_empty() && id.len() <= 256, Invalid);
    let identity = if control {
        ensure!(
            v.get("op").is_none()
                && v.get("source").is_none()
                && v.get("after").is_none()
                && v.get("before").is_none(),
            Invalid
        );
        json!([status, id])
    } else {
        ensure!(v.get("status").is_none() && src["name"] == stream, Invalid);
        if snapshot {
            ensure!(
                matches!(marker, Some("first" | "true" | "last")) && v["transaction"].is_null(),
                Invalid
            );
            if let Offset::Mysql { gtid, .. } = position(src)? {
                ensure!(gtid.is_none(), Invalid);
            }
            snapshot_key(sink, &input)?
        } else {
            ensure!(
                matches!(v["op"].as_str(), Some("c" | "u" | "d")) && marker == Some("false"),
                Invalid
            );
            event::group_rows(input.clone(), &sink.rules, &sink.placeholder, None)
                .context(Invalid)?;
            json!([
                "row",
                id,
                v["transaction"]["total_order"].as_i64().ok_or(Invalid)?
            ])
        }
    };
    let data = serde_json::to_vec(&input)?;
    let key = Sha256::digest(serde_json::to_vec(&identity)?).to_vec();
    let hash = Sha256::digest(&data).to_vec();
    let mut tx = crate::durability::begin(&sink.db).await?;
    let last: i64 =
        sqlx::query_scalar("SELECT last_seq FROM ice1_stream WHERE singleton=1 AND ordered=1")
            .fetch_one(&mut *tx)
            .await?;
    let seq = last.checked_add(1).context("delivery sequence exhausted")?;
    if let Some((seen, digest)) =
        sqlx::query_as::<_, (i64, Vec<u8>)>("SELECT seq,digest FROM ice1_inbox WHERE k=?")
            .bind(&key)
            .fetch_optional(&mut *tx)
            .await?
    {
        // Debezium MySQL can repeat the previous END after restarting at
        // its binlog position with an empty transaction counter. Require
        // an already published, matching MySQL boundary, never pending data.
        if digest != hash
            && end
            && seen <= last
            && id.starts_with("file=")
            && v["event_count"].as_i64() == Some(0)
            && v["data_collections"].as_array().is_some_and(Vec::is_empty)
        {
            let boundary: String = sqlx::query_scalar(
                "SELECT boundary FROM ice1_source_log WHERE seq=? AND partition=? AND txn=?",
            )
            .bind(seen)
            .bind(stream)
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
            ensure!(
                matches!(
                    serde_json::from_str::<Boundary>(&boundary)?.offset,
                    Offset::Mysql { .. }
                ),
                Invalid
            );
        } else {
            ensure!(digest == hash && seen <= seq, Invalid);
        }
        tx.commit().await?;
        return Ok(if seen == seq {
            Action::Queued
        } else {
            Action::Replay
        });
    }
    let (head, n, bytes): (Vec<u8>, i64, i64) =
        sqlx::query_as("SELECT head,pending,bytes FROM ice1_handoff WHERE singleton=1")
            .fetch_one(&mut *tx)
            .await?;
    ensure!(
        n < MAX_MESSAGES && bytes <= MAX_BYTES - data.len() as i64,
        Invalid
    );
    let first: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT body FROM ice1_inbox WHERE seq=? AND ordinal=0")
            .bind(seq)
            .fetch_optional(&mut *tx)
            .await?;
    let first: Value = first
        .map(|b| serde_json::from_slice(&b))
        .transpose()?
        .unwrap_or_default();
    let start = payload(&first);
    if snapshot {
        ensure!(
            last == 0
                && ((n == 0 && marker != Some("true"))
                    || (n > 0
                        && marker != Some("first")
                        && start["op"] == "r"
                        && serde_json::to_value(position(&start["source"])?)?
                            == serde_json::to_value(position(src)?)?)),
            Invalid
        );
    } else if begin {
        ensure!(n == 0 && v["event_count"].is_null(), Invalid);
        if id.starts_with("file=") {
            mysql_id(id)?;
        } else {
            let (txid, lsn) = pg_id(id)?;
            ensure!(txid > 0 && lsn > 0, Invalid);
        }
    } else {
        ensure!(start["status"] == "BEGIN", Invalid);
        let start_id = start["id"].as_str().ok_or(Invalid)?;
        if end {
            ensure!(n > 1 && v["event_count"].as_i64() == Some(n - 1), Invalid);
            if id != start_id {
                ensure!(pg_id(id)?.0 == pg_id(start_id)?.0, Invalid);
            }
        } else {
            ensure!(v["transaction"]["total_order"].as_i64() == Some(n), Invalid);
            match position(src)? {
                Offset::Postgresql { lsn } => {
                    let (x, first_lsn) = pg_id(start_id)?;
                    ensure!(
                        src["txId"].as_i64() == Some(x)
                            && pg_id(id)? == (x, lsn)
                            && lsn >= first_lsn,
                        Invalid
                    );
                }
                Offset::Mysql { file, pos, gtid } => {
                    let (start_file, start_pos) = mysql_id(start_id)?;
                    ensure!(
                        id == start_id && start_file == file && start_pos <= pos && gtid.is_none(),
                        Invalid
                    );
                }
            }
        }
    }
    if !end && !(snapshot && marker == Some("last")) {
        ensure!(n + 1 < MAX_MESSAGES, Invalid);
        sink.check_space(data.len() as u64)?;
        let pending_bytes = bytes + data.len() as i64;
        let next = extend(&head, seq, n, &key, &hash);
        advance(&mut tx, &head, next, n + 1, pending_bytes).await?;
        sqlx::query("INSERT INTO ice1_inbox(k,digest,seq,ordinal,body) VALUES(?,?,?,?,?)")
            .bind(key)
            .bind(hash)
            .bind(seq)
            .bind(n)
            .bind(data)
            .execute(&mut *tx)
            .await?;
        #[cfg(test)]
        crate::tests::crash_point("before_inbox_commit");
        tx.commit().await?;
        #[cfg(test)]
        crate::tests::crash_point("after_inbox_commit");
        sink.commits.inbox(n + 1, pending_bytes);
        sink.check_space(0)?;
        return Ok(Action::Queued);
    }
    let mut events = Vec::new();
    let mut offset = None;
    let fragments = sqlx::query_as::<_, (i64, Vec<u8>, Vec<u8>)>(
        "SELECT ordinal,digest,body FROM ice1_inbox WHERE seq=? ORDER BY ordinal",
    )
    .bind(seq)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    ensure!(fragments.len() as i64 == n, "missing inbox fragments");
    for (i, (ord, digest, body)) in fragments.into_iter().enumerate() {
        ensure!(
            ord == i as i64 && Sha256::digest(&body).as_slice() == digest,
            "damaged inbox fragment"
        );
        if !snapshot && i == 0 {
            continue;
        }
        let item: Value = serde_json::from_slice(&body)?;
        let source = &payload(&item)["source"];
        let pos = position(source)?;
        if !snapshot {
            match &pos {
                Offset::Postgresql { lsn } => ensure!(pg_id(id)?.1 >= *lsn, Invalid),
                Offset::Mysql { .. } => {
                    ensure!(start["id"] == id && id.starts_with("file="), Invalid)
                }
            }
        }
        if let Some(old) = &offset {
            ensure!(
                std::mem::discriminant(old) == std::mem::discriminant(&pos),
                Invalid
            );
        }
        offset = Some(pos);
        events.push(item);
    }
    let offset = if snapshot {
        let pos = position(src)?;
        events.push(input.clone());
        pos
    } else {
        match offset.ok_or(Invalid)? {
            Offset::Postgresql { .. } => Offset::Postgresql { lsn: pg_id(id)?.1 },
            mysql => mysql,
        }
    };
    let boundary = Boundary {
        partition: stream.to_owned(),
        transaction_id: id.to_owned(),
        event_count: events.len(),
        previous_sequence: last,
        offset,
    };
    boundary.validate().context(Invalid)?;
    let mut groups = event::group_rows(
        Value::Array(events),
        &sink.rules,
        &sink.placeholder,
        Some(boundary),
    )
    .context(Invalid)?;
    groups.terminal = Some(Terminal {
        key,
        hash,
        pending: n,
        head,
    });
    Ok(Action::Publish(Box::new(groups), seq.to_string()))
}
