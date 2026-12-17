//! Offline commands never open the writable Iceberg catalog or initialize state.
use crate::integrity::Verifier;
use anyhow::{Context, Result, ensure};
use iceberg::{TableIdent, io::FileIO, table::StaticTable};
use serde_json::{Value, json};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use std::path::{Path, PathBuf};
use uuid::Uuid;

#[derive(clap::Subcommand)]
pub enum Command {
    /// Show delivery mode, committed batch number and receipt count.
    Checkpoint,
    /// Verify the warehouse and compare an ordered HTTP body with its receipt.
    Reconcile {
        #[arg(value_parser = clap::value_parser!(i64).range(1..))]
        sequence: i64,
        body: PathBuf,
        #[arg(long, value_delimiter = ',')]
        key: Vec<String>,
        #[arg(long)]
        table_rules: Option<PathBuf>,
        #[arg(long)]
        unavailable_placeholder: Option<String>,
    },
    /// List destination tables and current snapshot IDs.
    Tables,
    /// Inspect a destination's current schema, key and metadata location.
    Table { name: String },
    /// List a destination's retained snapshots in sequence order.
    Snapshots { name: String },
    /// Verify SQLite, delivery progress and retained Iceberg file digests.
    Verify,
    /// Copy a stopped, verified warehouse to a new directory.
    Backup { destination: PathBuf },
    /// Verify a backup independently of the original warehouse.
    VerifyBackup {
        directory: PathBuf,
        #[arg(long)]
        sha256: String,
    },
    /// Restore to the original, currently absent warehouse path only.
    Restore {
        directory: PathBuf,
        #[arg(long)]
        sha256: String,
    },
}

pub async fn run(path: &Path, expected: Option<Uuid>, command: &Command) -> Result<()> {
    if let Command::VerifyBackup { directory, sha256 } | Command::Restore { directory, sha256 } =
        command
    {
        let target = matches!(command, Command::Restore { .. }).then_some(path);
        let result = crate::backup::validate(directory, sha256, expected, target).await?;
        println!("{}", serde_json::to_string_pretty(&result)?);
        return Ok(());
    }
    let root = path.canonicalize()?;
    let lock = std::fs::File::open(&root)?;
    lock.try_lock_shared()
        .context("stop the warehouse writer before offline inspection")?;
    if let Command::Backup { destination } = command {
        let result = crate::backup::create(&root, destination, expected).await?;
        println!("{}", serde_json::to_string_pretty(&result)?);
        return Ok(());
    }
    let db = readonly(&root).await?;
    let mut output = report(&db, &root, expected, command).await?;
    if let Command::Reconcile {
        sequence,
        body,
        key,
        table_rules,
        unavailable_placeholder,
    } = command
    {
        use tokio::io::AsyncReadExt;
        ensure!(
            expected.is_some(),
            "pin the expected --warehouse-id for reconciliation"
        );
        ensure!(
            output["checkpoint"]["ordered"] == true,
            "reconciliation requires an ordered warehouse"
        );
        let document = match table_rules {
            Some(path) => Some(crate::input::parse(&tokio::fs::read(path).await?)?),
            None => None,
        };
        let mut rules = crate::rules::Rules::new(key.clone(), document)?;
        let stored: String =
            sqlx::query_scalar("SELECT keys_json FROM ice1_stream WHERE singleton=1")
                .fetch_one(&db)
                .await?;
        rules.source_checkpoints = serde_json::from_str::<Value>(&stored)?
            .get("source_checkpoints")
            .is_some();
        ensure!(
            serde_json::from_str::<Value>(&stored)?
                .get("debezium_stream")
                .is_none(),
            "use checkpoint for Debezium stream mode"
        );
        let policy = rules.identity();
        ensure!(
            stored == serde_json::to_string(&policy)?,
            "warehouse key or table rules mismatch"
        );
        const LIMIT: u64 = 64 * 1024 * 1024;
        let mut bytes = Vec::new();
        tokio::fs::File::open(body)
            .await?
            .take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .await?;
        ensure!(bytes.len() as u64 <= LIMIT, "body exceeds HTTP maximum");
        let groups = crate::event::group(
            crate::input::parse_events(&bytes)?,
            &rules,
            unavailable_placeholder
                .as_deref()
                .unwrap_or(crate::event::UNAVAILABLE),
        )?;
        let mut token = crate::publish::token(Some(&sequence.to_string()), &policy, &groups)?;
        crate::publish::require_sequence(&mut token)?;
        let committed = crate::publish::seen(&db, &token).await?;
        output["delivery"] = json!({"sequence":sequence,"committed":committed});
    }
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

pub(crate) async fn pointers(
    db: &SqlitePool,
    filter: Option<&str>,
) -> Result<Vec<(String, String)>> {
    Ok(sqlx::query_as("SELECT table_name, metadata_location FROM iceberg_tables WHERE catalog_name='ice1' AND table_namespace='cdc' AND (iceberg_type='TABLE' OR iceberg_type IS NULL) AND (? IS NULL OR table_name=?) ORDER BY table_name")
        .bind(filter).bind(filter).fetch_all(db).await?)
}

pub(crate) async fn readonly(root: &Path) -> Result<SqlitePool> {
    let options = SqliteConnectOptions::new()
        .filename(root.join("catalog.db"))
        .read_only(true)
        .create_if_missing(false);
    Ok(SqlitePool::connect_with(options).await?)
}

pub async fn report(
    db: &SqlitePool,
    root: &Path,
    expected: Option<Uuid>,
    command: &Command,
) -> Result<Value> {
    let stored: String = sqlx::query_scalar("SELECT uuid FROM ice1_identity WHERE singleton=1")
        .fetch_one(db)
        .await?;
    let id = Uuid::parse_str(&stored)?;
    ensure!(
        id.get_version_num() == 4 && id.to_string() == stored,
        "invalid warehouse identity"
    );
    ensure!(
        expected.is_none_or(|wanted| wanted == id),
        "warehouse identity mismatch"
    );
    let verify = matches!(command, Command::Verify | Command::Reconcile { .. });
    if verify {
        let status: String = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_one(db)
            .await?;
        ensure!(status == "ok", "catalog integrity check failed: {status}");
    }
    let (ordered,last,receipts):(bool,i64,i64)=sqlx::query_as("SELECT ordered,last_seq,(SELECT count(*) FROM ice1_deliveries) FROM ice1_stream WHERE singleton=1").fetch_one(db).await?;
    let mut progress = json!({"warehouse_id":stored,"ordered":ordered,"last_sequence":ordered.then_some(last),"receipts":receipts});
    let policy: String = sqlx::query_scalar("SELECT keys_json FROM ice1_stream WHERE singleton=1")
        .fetch_one(db)
        .await?;
    if serde_json::from_str::<Value>(&policy)?
        .get("source_checkpoints")
        .is_some()
    {
        ensure!(ordered, "invalid source checkpoint mode");
        if verify || matches!(command, Command::Checkpoint) {
            crate::checkpoint::verify(&mut *db.acquire().await?, last).await?;
            let rows:Vec<(i64,String)>=sqlx::query_as("SELECT seq,boundary FROM ice1_source_log WHERE seq IN (SELECT max(seq) FROM ice1_source_log GROUP BY partition) ORDER BY partition").fetch_all(db).await?;
            let mut positions = Vec::new();
            for (seq, text) in rows {
                positions.push(
                    json!({"sequence":seq,"checkpoint":serde_json::from_str::<Value>(&text)?}),
                );
            }
            progress["sources"] = json!(positions);
        }
    }
    if serde_json::from_str::<Value>(&policy)?
        .get("debezium_stream")
        .is_some()
        && (verify || matches!(command, Command::Checkpoint))
    {
        progress["pending_fragments"] =
            json!(crate::bridge::verify(&mut *db.acquire().await?, last).await?);
    }
    if matches!(command, Command::Checkpoint) {
        return Ok(progress);
    }
    if verify && ordered {
        crate::publish::check_ledger(&mut *db.acquire().await?, last, receipts).await?;
    }
    let filter = match command {
        Command::Table { name } | Command::Snapshots { name } => Some(name.as_str()),
        _ => None,
    };
    let tables = pointers(db, filter).await?;
    ensure!(
        filter.is_none() || !tables.is_empty(),
        "unknown destination table"
    );
    let mut verifier = Verifier::new(db, root);
    let mut summaries = Vec::new();
    for (name, location) in tables {
        let path = location.strip_prefix("file://").unwrap_or(&location);
        ensure!(
            tokio::fs::canonicalize(path).await?.starts_with(root),
            "metadata outside warehouse"
        );
        if verify {
            verifier.check(&location).await?;
        }
        let table = StaticTable::from_metadata_file(
            &location,
            TableIdent::from_strs(["cdc", name.as_str()])?,
            FileIO::new_with_fs(),
        )
        .await?
        .into_table();
        let meta = table.metadata();
        if verify {
            verifier.history(&table).await?;
        }
        let mut summary = json!({"name":name,"current_snapshot_id":meta.current_snapshot_id(),"snapshot_count":meta.snapshots().len()});
        match command {
            Command::Table { .. } => {
                summary["metadata_location"] = json!(location);
                summary["schema"] = serde_json::to_value(meta.current_schema().as_ref())?;
                summary["keys"] = json!(meta.properties().get("ice1.keys"));
                return Ok(summary);
            }
            Command::Snapshots { .. } => {
                let mut snapshots: Vec<_> = meta.snapshots().collect();
                snapshots.sort_by_key(|s| s.sequence_number());
                summary["snapshots"]=Value::Array(snapshots.into_iter().map(|s|json!({"id":s.snapshot_id(),"parent_id":s.parent_snapshot_id(),"sequence":s.sequence_number(),"timestamp_ms":s.timestamp_ms(),"schema_id":s.schema_id(),"summary":s.summary()})).collect());
                return Ok(summary);
            }
            _ => summaries.push(summary),
        }
    }
    if verify {
        return Ok(
            json!({"checkpoint":progress,"tables":summaries.len(),"verified_files":verifier.count(),"verified_bytes":verifier.bytes}),
        );
    }
    Ok(json!({"warehouse_id":stored,"tables":summaries}))
}
