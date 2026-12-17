//! Iceberg v3 row deltas for the local SQL catalog. Files are immutable; only
//! the catalog pointer switch and delivery receipt need a SQL transaction.
use crate::event::Groups;
use crate::integrity::{Fingerprint, fingerprint};
use anyhow::{Result, ensure};
use iceberg::{
    MetadataLocation,
    spec::{DataContentType, DataFile, ManifestWriterBuilder, Operation, Summary},
    table::Table,
};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::{collections::HashMap, str::FromStr};
use uuid::Uuid;

#[derive(Debug)]
pub struct ReusedId;
impl std::fmt::Display for ReusedId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("delivery ID already used for different changes")
    }
}
impl std::error::Error for ReusedId {}

pub struct Token {
    id: String,
    digest: Vec<u8>,
    sequence: Option<i64>,
    boundary: Option<crate::checkpoint::Boundary>,
    terminal: Option<crate::bridge::Terminal>,
}

// With unique canonical text IDs, count and bounds prove continuity.
pub async fn check_ledger(db: &mut sqlx::SqliteConnection, last: i64, receipts: i64) -> Result<()> {
    let invalid: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM ice1_deliveries
        WHERE typeof(id) != 'text' OR id != CAST(CAST(id AS INTEGER) AS TEXT)
        OR CAST(id AS INTEGER) NOT BETWEEN 1 AND ?
        OR typeof(digest) != 'blob' OR length(digest) != 32)",
    )
    .bind(last)
    .fetch_one(db)
    .await?;
    ensure!(
        last == receipts && !invalid,
        "delivery ledger and checkpoint disagree; restore from backup"
    );
    Ok(())
}

// A single ordered producer owns the warehouse. Never infer ordering from
// Debezium timestamps: distinct transactions can have identical timestamps.
pub async fn configure(
    db: &SqlitePool,
    ordered: bool,
    policy: &serde_json::Value,
    existing: bool,
) -> Result<Option<i64>> {
    let bridge = policy.get("debezium_stream").is_some();
    let source = policy.get("source_checkpoints").is_some();
    ensure!(
        !source || ordered,
        "source checkpoints require ordered mode"
    );
    let mut checkpoint = ordered.then_some(0);
    let mut tx = crate::durability::begin(db).await?;
    let config = serde_json::to_string(policy)?;
    if existing {
        sqlx::query("SELECT path,bytes,sha256 FROM ice1_checksums LIMIT 0")
            .execute(&mut *tx)
            .await?;
        let (was_ordered, old_keys, last): (i64, String, i64) =
            sqlx::query_as("SELECT ordered,keys_json,last_seq FROM ice1_stream WHERE singleton=1")
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| {
                    anyhow::anyhow!("warehouse stream configuration missing or invalid: {e}")
                })?;
        ensure!(
            was_ordered == i64::from(ordered),
            "warehouse delivery mode mismatch; check --ordered"
        );
        if policy.is_object() || old_keys.starts_with('{') {
            ensure!(
                old_keys == config,
                "warehouse table rules mismatch; use a new warehouse and replay"
            );
        } else {
            ensure!(
                !ordered || old_keys == config,
                "ordered warehouse key mismatch"
            );
        }
        let n: i64 = sqlx::query_scalar("SELECT count(*) FROM ice1_deliveries")
            .fetch_one(&mut *tx)
            .await?;
        if ordered {
            check_ledger(&mut tx, last, n).await?;
            if source {
                crate::checkpoint::verify(&mut tx, last).await?;
            }
            if bridge {
                crate::bridge::verify(&mut tx, last).await?;
            }
            checkpoint = Some(last);
        } else {
            ensure!(last == 0, "unexpected unordered checkpoint");
        }
    } else {
        if bridge {
            crate::bridge::create(&mut tx).await?;
        }
        if source {
            crate::checkpoint::create(&mut tx).await?;
        }
        sqlx::query("CREATE TABLE ice1_checksums (path TEXT PRIMARY KEY, bytes INTEGER NOT NULL CHECK(bytes>0), sha256 BLOB NOT NULL CHECK(length(sha256)=32))").execute(&mut *tx).await?;
        sqlx::query("CREATE TABLE ice1_stream (singleton INTEGER PRIMARY KEY CHECK(singleton=1), ordered INTEGER NOT NULL, keys_json TEXT NOT NULL, last_seq INTEGER NOT NULL CHECK(last_seq>=0))").execute(&mut *tx).await?;
        sqlx::query(
            "CREATE TABLE ice1_deliveries (id TEXT PRIMARY KEY NOT NULL, digest BLOB NOT NULL)",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("INSERT INTO ice1_stream VALUES(1,?,?,0)")
            .bind(ordered)
            .bind(config)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(checkpoint)
}

#[derive(Debug)]
pub struct SequenceError(pub &'static str);
impl std::fmt::Display for SequenceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for SequenceError {}

pub fn require_sequence(token: &mut Option<Token>) -> Result<()> {
    let t = token
        .as_mut()
        .ok_or(SequenceError("ordered mode requires Idempotency-Key"))?;
    let seq =
        t.id.parse::<i64>()
            .ok()
            .filter(|n| *n > 0 && n.to_string() == t.id)
            .ok_or(SequenceError("expected canonical positive delivery number"))?;
    t.sequence = Some(seq);
    Ok(())
}

pub fn token(
    id: Option<&str>,
    policy: &serde_json::Value,
    groups: &Groups,
) -> Result<Option<Token>> {
    let Some(id) = id else { return Ok(None) };
    let mut hash = Sha256::new();
    hash.update(serde_json::to_vec(&(policy, &groups.rows))?);
    if let Some(skipped) = groups.skipped_digest {
        hash.update(skipped);
    }
    if let Some(boundary) = &groups.boundary {
        hash.update(serde_json::to_vec(boundary)?);
    }
    let digest = hash.finalize().to_vec();
    Ok(Some(Token {
        id: id.to_owned(),
        digest,
        sequence: None,
        boundary: groups.boundary.clone(),
        terminal: groups.terminal.clone(),
    }))
}

pub async fn seen(db: &SqlitePool, token: &Option<Token>) -> Result<bool> {
    let Some(token) = token else { return Ok(false) };
    let existing: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT digest FROM ice1_deliveries WHERE id=?")
            .bind(&token.id)
            .fetch_optional(db)
            .await?;
    if let Some(existing) = existing {
        ensure!(existing == token.digest, ReusedId);
        return Ok(true);
    }
    if let Some(seq) = token.sequence {
        let last: i64 =
            sqlx::query_scalar("SELECT last_seq FROM ice1_stream WHERE singleton=1 AND ordered=1")
                .fetch_one(db)
                .await?;
        ensure!(
            last == seq - 1,
            SequenceError("delivery gap or stale sequence")
        );
    }
    Ok(false)
}

pub struct Pending {
    pub name: String,
    pub old: Option<String>,
    pub new: String,
}

pub async fn commit(
    db: &SqlitePool,
    changes: Vec<Pending>,
    token: Option<Token>,
    fingerprints: Vec<Fingerprint>,
) -> Result<Option<i64>> {
    let sequence = token.as_ref().and_then(|t| t.sequence);
    let mut tx = crate::durability::begin(db).await?;
    for file in fingerprints {
        sqlx::query("INSERT INTO ice1_checksums(path,bytes,sha256) VALUES(?,?,?)")
            .bind(file.path)
            .bind(file.bytes)
            .bind(file.digest)
            .execute(&mut *tx)
            .await?;
    }
    if let Some(t) = token {
        if let Some(seq) = t.sequence {
            if let Some(boundary) = t.boundary {
                boundary.record(&mut tx, seq, &t.digest).await?;
            }
            if let Some(end) = t.terminal {
                end.finish(&mut tx, seq).await?;
            }
            let updated = sqlx::query(
                "UPDATE ice1_stream SET last_seq=? WHERE singleton=1 AND ordered=1 AND last_seq=?",
            )
            .bind(seq)
            .bind(seq - 1)
            .execute(&mut *tx)
            .await?;
            ensure!(
                updated.rows_affected() == 1,
                SequenceError("checkpoint changed during publication")
            );
            #[cfg(test)]
            crate::tests::crash_point("after_checkpoint");
        }
        sqlx::query("INSERT INTO ice1_deliveries(id,digest) VALUES(?,?)")
            .bind(t.id)
            .bind(t.digest)
            .execute(&mut *tx)
            .await?;
    }
    #[cfg(test)]
    let multi_table = changes.len() > 1;
    for p in changes {
        let result = if let Some(old) = p.old {
            sqlx::query("UPDATE iceberg_tables SET previous_metadata_location=metadata_location, metadata_location=? WHERE catalog_name='ice1' AND table_namespace='cdc' AND table_name=? AND metadata_location=? AND (iceberg_type='TABLE' OR iceberg_type IS NULL)")
            .bind(p.new).bind(&p.name).bind(old).execute(&mut *tx).await?
        } else {
            sqlx::query("INSERT INTO iceberg_tables(catalog_name,table_namespace,table_name,metadata_location,iceberg_type) VALUES('ice1','cdc',?,?,'TABLE')")
                .bind(&p.name).bind(p.new).execute(&mut *tx).await?
        };
        ensure!(
            result.rows_affected() == 1,
            "concurrent catalog change for {}",
            p.name
        );
        #[cfg(test)]
        if multi_table {
            crate::tests::crash_point("between_tables");
        }
    }
    #[cfg(test)]
    if multi_table {
        crate::tests::crash_point("after_pointers");
    }
    #[cfg(test)]
    if sequence.is_some() {
        crate::tests::crash_point("before_commit");
    }
    tx.commit().await?;
    #[cfg(test)]
    if sequence.is_some() {
        crate::tests::crash_point("after_commit");
    }
    Ok(sequence)
}

// Equality deletes apply only to lower data sequence numbers. Write the new
// rows and their key deletes at the same sequence number, never two commits.
pub async fn stage(
    table: &Table,
    files: Vec<DataFile>,
    replaced: Option<Vec<iceberg::spec::ManifestEntry>>,
    fingerprints: &mut Vec<Fingerprint>,
) -> Result<Pending> {
    let meta = table.metadata();
    let io = table.file_io();
    let uuid = Uuid::new_v4();
    let id = (uuid.as_u128() as i64) & i64::MAX;
    let seq = meta.next_sequence_number();
    let prefix = format!("{}/metadata/{uuid}", meta.location());
    let mut manifests = vec![];
    let mut props = HashMap::new();
    let mut delta = [0u64; 5];
    let (data, deletes): (Vec<_>, Vec<_>) = files
        .into_iter()
        .partition(|f| f.content_type() == DataContentType::Data);
    let rewrite = replaced.is_some();
    let op = if rewrite {
        Operation::Replace
    } else if deletes.is_empty() {
        Operation::Append
    } else if data.is_empty() {
        Operation::Delete
    } else {
        Operation::Overwrite
    };
    for (is_delete, files) in [(false, data), (true, deletes)] {
        if files.is_empty() {
            continue;
        }
        let builder = ManifestWriterBuilder::new(
            io.new_output(format!("{prefix}-{}.avro", manifests.len()))?,
            Some(id),
            meta.current_schema().clone(),
            meta.default_partition_spec().as_ref().clone(),
        );
        let mut writer = if is_delete {
            builder.build_v3_deletes()
        } else {
            builder.build_v3_data()
        };
        for file in files {
            let check = fingerprint(file.file_path()).await?;
            ensure!(
                check.bytes as u64 == file.file_size_in_bytes(),
                "incomplete data file: {}",
                file.file_path()
            );
            fingerprints.push(check);
            delta[if is_delete { 1 } else { 0 }] += 1;
            delta[if is_delete { 3 } else { 2 }] += file.record_count();
            delta[4] += file.file_size_in_bytes();
            writer.add_file(file, seq)?;
        }
        #[cfg(test)]
        crate::tests::limit_file(if is_delete {
            "delete_manifest"
        } else {
            "data_manifest"
        })?;
        let manifest = writer.write_manifest_file().await?;
        fingerprints.push(fingerprint(&manifest.manifest_path).await?);
        manifests.push(manifest);
    }
    if let Some(entries) = replaced {
        let (data, deletes): (Vec<_>, Vec<_>) = entries
            .into_iter()
            .partition(|e| e.content_type() == DataContentType::Data);
        let mut removed = [0u64; 5];
        for (is_delete, entries) in [(false, data), (true, deletes)] {
            if entries.is_empty() {
                continue;
            }
            let builder = ManifestWriterBuilder::new(
                io.new_output(format!("{prefix}-{}.avro", manifests.len()))?,
                Some(id),
                meta.current_schema().clone(),
                meta.default_partition_spec().as_ref().clone(),
            );
            let mut writer = if is_delete {
                builder.build_v3_deletes()
            } else {
                builder.build_v3_data()
            };
            for entry in entries {
                removed[usize::from(is_delete)] += 1;
                removed[2 + usize::from(is_delete)] += entry.record_count();
                removed[4] += entry.file_size_in_bytes();
                writer.add_delete_file(
                    entry.data_file,
                    entry
                        .sequence_number
                        .ok_or_else(|| anyhow::anyhow!("missing data sequence"))?,
                    entry.file_sequence_number,
                )?;
            }
            let manifest = writer.write_manifest_file().await?;
            fingerprints.push(fingerprint(&manifest.manifest_path).await?);
            manifests.push(manifest);
        }
        for (metric, n) in [
            "deleted-data-files",
            "removed-delete-files",
            "deleted-records",
            "removed-equality-deletes",
            "removed-files-size",
        ]
        .into_iter()
        .zip(removed)
        {
            props.insert(metric.into(), n.to_string());
        }
    } else if let Some(previous) = meta.current_snapshot() {
        manifests.extend(
            table
                .manifest_list_reader(previous)
                .load()
                .await?
                .consume_entries(),
        );
    }
    for (metric, n) in [
        "data-files",
        "delete-files",
        "records",
        "equality-deletes",
        "files-size",
    ]
    .into_iter()
    .zip(delta)
    {
        let total = format!("total-{metric}");
        let previous = meta
            .current_snapshot()
            .filter(|_| !rewrite)
            .and_then(|s| s.summary().additional_properties.get(&total))
            .map(|v| v.parse::<u64>())
            .transpose()?
            .unwrap_or(0);
        props.insert(total, (previous + n).to_string());
        if n > 0 {
            props.insert(format!("added-{metric}"), n.to_string());
        }
    }
    let list = format!("{prefix}-list.avro");
    #[cfg(test)]
    crate::tests::limit_file("manifest_list")?;
    let snapshot = crate::v3::snapshot(
        meta,
        io,
        list.clone(),
        id,
        manifests,
        delta[2],
        Summary {
            operation: op,
            additional_properties: props,
        },
    )
    .await?;
    fingerprints.push(fingerprint(&list).await?);
    let metadata = meta
        .clone()
        .into_builder(table.metadata_location().map(str::to_owned))
        .set_branch_snapshot(snapshot, "main")?
        .build()?
        .metadata;
    stage_metadata(table, &metadata, fingerprints).await
}

pub async fn stage_metadata(
    table: &Table,
    metadata: &iceberg::spec::TableMetadata,
    fingerprints: &mut Vec<Fingerprint>,
) -> Result<Pending> {
    let old = table.metadata_location().map(str::to_owned);
    let next = match &old {
        Some(path) => MetadataLocation::from_str(path)?.with_next_version(),
        None => MetadataLocation::new_with_metadata(metadata.location().to_owned(), metadata),
    };
    metadata.write_to(table.file_io(), &next).await?;
    // LocalFsStorage's whole-file path need not sync like its streaming writer.
    // Do not publish the pointer until the immutable JSON is flushed too.
    let new = next.to_string();
    tokio::fs::File::open(new.strip_prefix("file://").unwrap_or(&new))
        .await?
        .sync_all()
        .await?;
    fingerprints.push(fingerprint(&new).await?);
    #[cfg(test)]
    crate::tests::crash_point("after_metadata");
    Ok(Pending {
        name: table.identifier().name.clone(),
        old,
        new,
    })
}
