#[path = "compact.rs"]
pub mod compact;
use crate::rules::Rules;
use crate::{event::Groups, publish};
use anyhow::{Context, Result, bail, ensure};
use iceberg::spec::DataFile;
use iceberg::spec::TableMetadataBuilder;
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::writer::base_writer::equality_delete_writer::{
    EqualityDeleteFileWriterBuilder, EqualityDeleteWriterConfig,
};
use iceberg::writer::{
    IcebergWriter, IcebergWriterBuilder,
    base_writer::data_file_writer::DataFileWriterBuilder,
    file_writer::{
        ParquetWriterBuilder,
        location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
        rolling_writer::RollingFileWriterBuilder,
    },
};
use iceberg::{
    Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent,
    arrow::schema_to_arrow_schema, io::LocalFsStorageFactory, table::Table,
};
use iceberg_catalog_sql::{
    SQL_CATALOG_PROP_BIND_STYLE, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE, SqlBindStyle,
    SqlCatalog, SqlCatalogBuilder,
};
use serde_json::{Map, Value};
use sqlx::SqlitePool;
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    sync::Arc,
};

pub struct Sink {
    pub min_free_bytes: u64,
    pub commits: Arc<crate::metrics::Commits>,
    pub id: uuid::Uuid,
    pub placeholder: String,
    pub catalog: SqlCatalog,
    pub db: SqlitePool,
    pub(crate) rules: Rules,
    policy: Value,
    ordered: bool,
    storage: crate::storage::Guard,
    // Keep this last: hold the advisory lock for the lifetime of the writer.
    lock: Arc<std::fs::File>,
}

impl Sink {
    pub fn warehouse_handle(&self) -> Arc<std::fs::File> {
        self.lock.clone()
    }

    pub(crate) fn check_space(&self, planned: u64) -> Result<()> {
        self.storage.check()?;
        // Use the locked directory, not free blocks reserved for the superuser.
        let stat =
            rustix::fs::fstatvfs(self.lock.as_ref()).context("checking warehouse free space")?;
        let available = stat
            .f_bavail
            .checked_mul(stat.f_frsize)
            .context("invalid warehouse free space")?;
        let required = self
            .min_free_bytes
            .checked_add(planned)
            .context("warehouse space requirement overflow")?;
        ensure!(
            available >= required,
            "insufficient warehouse space: {available} bytes available, need {required} including {} reserve; free space and retry the same delivery",
            self.min_free_bytes
        );
        Ok(())
    }

    pub fn decode(&self, input: Value) -> Result<Groups> {
        crate::event::group(input, &self.rules, &self.placeholder)
    }
}

#[cfg(test)]
pub async fn open(path: &Path, keys: Vec<String>) -> Result<Sink> {
    open_with_mode(
        path,
        Rules::new(keys, None)?,
        false,
        !path.join("catalog.db").try_exists()?,
        None,
        false,
    )
    .await
}

#[cfg(test)]
pub async fn open_with_mode(
    path: &Path,
    rules: Rules,
    ordered: bool,
    initialize: bool,
    expected_id: Option<uuid::Uuid>,
    verify_on_start: bool,
) -> Result<Sink> {
    open_writer(
        path,
        rules,
        ordered,
        initialize,
        expected_id,
        verify_on_start,
        None,
    )
    .await
}

pub async fn open_writer(
    path: &Path,
    rules: Rules,
    ordered: bool,
    initialize: bool,
    expected_id: Option<uuid::Uuid>,
    verify_on_start: bool,
    required_mount: Option<&Path>,
) -> Result<Sink> {
    let mount = required_mount
        .map(|m| crate::storage::require_mount(m, path))
        .transpose()?;
    let policy = rules.identity();
    if initialize {
        ensure!(
            !verify_on_start && expected_id.is_none(),
            "initialization cannot verify an existing warehouse"
        );
        std::fs::create_dir_all(path)?;
    }
    let root = path
        .canonicalize()
        .context("cannot open warehouse directory; check mount and path before initialization")?;
    let lock = std::fs::File::open(&root)?;
    lock.try_lock()
        .context("warehouse lock unavailable; another writer may be running")?;
    crate::backup::require_complete(&root)?;
    let catalog_path = root.join("catalog.db");
    let existing = catalog_path.try_exists()?;
    if existing {
        ensure!(
            catalog_path.symlink_metadata()?.is_file(),
            "catalog.db must be a regular file, not a symlink"
        );
    }
    ensure!(
        !verify_on_start || existing,
        "cannot verify an absent warehouse"
    );
    ensure!(
        expected_id.is_none() || existing,
        "pinned warehouse missing catalog.db"
    );
    ensure!(
        existing || root.read_dir()?.next().is_none(),
        "nonempty warehouse without catalog.db; refusing to initialize"
    );
    ensure!(
        !initialize || !existing,
        "refusing to reinitialize existing warehouse"
    );
    ensure!(
        initialize || existing,
        "{} warehouse absent; verify mount and restore before starting; use --initialize only for a new warehouse",
        if ordered { "ordered" } else { "unordered" }
    );
    let root = root.to_str().context("warehouse path must be UTF-8")?;
    ensure!(
        !root.contains(['?', '#', '%']),
        "unsupported warehouse path"
    );
    let storage = crate::storage::Guard::pin(Path::new(root), &lock, mount, initialize)?;
    let url = format!("sqlite:{root}/catalog.db?mode=rw");
    crate::durability::preflight(&url).await?;
    let options = url
        .parse::<sqlx::sqlite::SqliteConnectOptions>()?
        .synchronous(sqlx::sqlite::SqliteSynchronous::Full);
    let db = SqlitePool::connect_with(options).await?;
    let health: String = sqlx::query_scalar("PRAGMA quick_check")
        .fetch_one(&db)
        .await?;
    ensure!(health == "ok", "SQLite quick_check failed: {health}");
    if existing {
        let _: i64 = sqlx::query_scalar("SELECT count(*) FROM iceberg_tables")
            .fetch_one(&db)
            .await
            .context("existing catalog is not initialized")?;
    }
    if verify_on_start {
        crate::inspect::report(
            &db,
            Path::new(root),
            expected_id,
            &crate::inspect::Command::Verify,
        )
        .await?;
    } else if existing {
        let mut verifier = crate::integrity::Verifier::new(&db, storage.root());
        for (_, location) in crate::inspect::pointers(&db, None).await? {
            verifier.check(&location).await?;
        }
    }
    storage.check()?;
    let id = warehouse_id(&db, expected_id, initialize).await?;
    let checkpoint = publish::configure(&db, ordered, &policy, existing).await?;
    let catalog = SqlCatalogBuilder::default()
        .with_pool_options(crate::durability::catalog_options())
        .with_storage_factory(Arc::new(LocalFsStorageFactory))
        .load(
            "ice1",
            HashMap::from([
                (SQL_CATALOG_PROP_URI.into(), url),
                (SQL_CATALOG_PROP_WAREHOUSE.into(), root.to_owned()),
                (
                    SQL_CATALOG_PROP_BIND_STYLE.into(),
                    SqlBindStyle::QMark.to_string(),
                ),
            ]),
        )
        .await?;
    let ns = NamespaceIdent::new("cdc".into());
    if !catalog.namespace_exists(&ns).await? {
        catalog.create_namespace(&ns, HashMap::new()).await?;
    }
    if ordered {
        for ident in catalog.list_tables(&ns).await? {
            let table = catalog.load_table(&ident).await?;
            verify_snapshot(&table)
                .await
                .with_context(|| format!("invalid live snapshot for {ident}"))?;
        }
    }
    storage.check()?;
    lock.sync_all()?;
    if let Some(parent) = Path::new(root).parent() {
        std::fs::File::open(parent)?.sync_all()?;
    }
    let commits = Arc::new(crate::metrics::Commits::new(checkpoint));
    if rules.debezium_stream.is_some() {
        let (count, bytes) =
            sqlx::query_as("SELECT pending,bytes FROM ice1_handoff WHERE singleton=1")
                .fetch_one(&db)
                .await?;
        commits.inbox(count, bytes);
    }
    Ok(Sink {
        min_free_bytes: 64 * 1024 * 1024,
        commits,
        id,
        placeholder: crate::event::UNAVAILABLE.to_owned(),
        catalog,
        db,
        rules,
        policy,
        ordered,
        storage,
        lock: Arc::new(lock),
    })
}

// Only explicit initialization may provision an identity.
// An existing but damaged identity must never be silently regenerated.
async fn warehouse_id(
    db: &SqlitePool,
    expected: Option<uuid::Uuid>,
    initialize: bool,
) -> Result<uuid::Uuid> {
    let mut tx = crate::durability::begin(db).await?;
    if initialize {
        sqlx::query("CREATE TABLE ice1_identity (singleton INTEGER PRIMARY KEY CHECK(singleton=1), uuid TEXT NOT NULL)").execute(&mut *tx).await?;
        sqlx::query("INSERT INTO ice1_identity VALUES(1,?)")
            .bind(uuid::Uuid::new_v4().to_string())
            .execute(&mut *tx)
            .await?;
    }
    let stored: String = sqlx::query_scalar("SELECT uuid FROM ice1_identity WHERE singleton=1")
        .fetch_one(&mut *tx)
        .await
        .context("warehouse identity missing")?;
    let id = uuid::Uuid::parse_str(&stored).context("invalid warehouse identity")?;
    ensure!(
        id.get_version_num() == 4 && id.to_string() == stored,
        "invalid warehouse identity"
    );
    ensure!(
        expected.is_none_or(|wanted| wanted == id),
        "warehouse identity mismatch"
    );
    tx.commit().await?;
    Ok(id)
}

async fn verify_snapshot(table: &Table) -> Result<()> {
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(());
    };
    let list = table.manifest_list_reader(snapshot).load().await?;
    for file in list.entries() {
        let manifest = file.load_manifest(table.file_io()).await?;
        for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
            let path = entry.file_path();
            let stat = tokio::fs::metadata(path.strip_prefix("file://").unwrap_or(path))
                .await
                .with_context(|| format!("missing file {path}"))?;
            ensure!(
                stat.is_file() && stat.len() == entry.file_size_in_bytes(),
                "data file size mismatch: {path}"
            );
        }
    }
    Ok(())
}

// This sink owns flat, additive-only tables. A reused field ID would make
// older data or equality deletes refer to a different business column.
pub(crate) fn validate_transition(old: &Schema, next: &Schema) -> Result<()> {
    for field in old.as_struct().fields() {
        ensure!(
            next.field_by_id(field.id) == Some(field),
            "field {} (ID {}) changed or disappeared",
            field.name,
            field.id
        );
    }
    for field in next.as_struct().fields() {
        if old.field_by_id(field.id).is_none() {
            ensure!(
                !field.required && field.id > old.highest_field_id(),
                "invalid additive field {} (ID {})",
                field.name,
                field.id
            );
        }
    }
    Ok(())
}

fn validate_history(table: &Table, additions: usize) -> Result<()> {
    let meta = table.metadata();
    let mut versions: Vec<_> = meta.schemas_iter().collect();
    versions.sort_unstable_by_key(|schema| schema.schema_id());
    ensure!(
        versions
            .last()
            .is_some_and(|s| s.schema_id() == meta.current_schema_id()),
        "current schema is not the latest retained schema"
    );
    for pair in versions.windows(2) {
        validate_transition(pair[0], pair[1])?;
    }
    ensure!(
        meta.last_column_id() >= meta.current_schema().highest_field_id(),
        "catalog last column ID is behind the current schema"
    );
    ensure!(
        meta.last_column_id()
            .checked_add(i32::try_from(additions)?)
            .is_some(),
        "Iceberg field IDs exhausted"
    );
    Ok(())
}

// Defer null-only fields until a concrete value arrives. Missing optional
// fields in older files then naturally read back as null.
fn additions(rows: &[Map<String, Value>], table: Option<&Table>) -> Result<BTreeMap<String, Type>> {
    let mut fields = BTreeMap::new();
    for row in rows {
        for (name, value) in row {
            let kind = match value {
                Value::Null if name == "__source_ts_ms" => PrimitiveType::Long,
                Value::Null => continue,
                Value::Bool(_) => PrimitiveType::Boolean,
                Value::String(_) => PrimitiveType::String,
                Value::Number(n) if n.is_i64() => PrimitiveType::Long,
                Value::Number(n) if n.is_f64() => PrimitiveType::Double,
                _ => bail!("unsupported value for {name}"),
            };
            let ty = Type::Primitive(kind);
            if let Some(field) =
                table.and_then(|t| t.metadata().current_schema().field_by_name(name))
            {
                ensure!(*field.field_type == ty, "type changed for {name}");
            } else if let Some(previous) = fields.insert(name.clone(), ty.clone()) {
                ensure!(previous == ty, "mixed types for {name}");
            }
        }
    }
    Ok(fields)
}

type Row = Map<String, Value>;

#[derive(Debug)]
pub struct PartialImage(String);

impl std::fmt::Display for PartialImage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "partial after image: missing column {}", self.0)
    }
}
impl std::error::Error for PartialImage {}

// An equality delete followed by an incomplete replacement would erase
// omitted values. Grow the required set in arrival order so an additive
// schema change does not invalidate earlier events in the same batch.
fn validate_replacements(
    rows: &[Row],
    table: Option<&Table>,
    keep_deletes: bool,
) -> Result<Option<String>> {
    let prior = table.and_then(|t| t.metadata().properties().get("ice1.image-fields-v1"));
    let persisted = prior
        .map(|s| serde_json::from_str::<Vec<String>>(s))
        .transpose()?
        .unwrap_or_default();
    let mut required = std::collections::BTreeSet::new();
    required.extend(persisted.iter().map(String::as_str));
    if let Some(table) = table {
        for field in table.metadata().current_schema().as_struct().fields() {
            if !field.name.starts_with("__") {
                required.insert(field.name.as_str());
            }
        }
    }
    for row in rows {
        if keep_deletes || row.get("__op").and_then(Value::as_str) != Some("d") {
            for column in &required {
                ensure!(
                    row.contains_key(*column),
                    PartialImage((*column).to_owned())
                );
            }
        }
        required.extend(
            row.keys()
                .filter(|k| !k.starts_with("__"))
                .map(String::as_str),
        );
    }
    let next = serde_json::to_string(&required)?;
    Ok((Some(&next) != prior).then_some(next))
}

fn retain_last(rows: Vec<Row>, keys: &[String]) -> Result<Vec<Row>> {
    if keys.is_empty() {
        return Ok(rows);
    }
    let mut seen = std::collections::HashSet::new();
    let mut latest = Vec::new();
    for row in rows.into_iter().rev() {
        let mut key = Vec::new();
        for name in keys {
            let value = row
                .get(name)
                .with_context(|| format!("missing key {name}"))?;
            ensure!(
                value.is_i64() || value.is_string() || value.is_boolean(),
                "invalid or null key {name}"
            );
            key.push(value.clone());
        }
        if seen.insert(key) {
            latest.push(row);
        }
    }
    latest.reverse();
    Ok(latest)
}

#[cfg(test)]
pub async fn ingest(sink: &Sink, groups: Groups, delivery: Option<&str>) -> Result<usize> {
    ingest_batch(sink, groups, delivery, &uuid::Uuid::new_v4().to_string()).await
}

pub async fn ingest_batch(
    sink: &Sink,
    groups: Groups,
    delivery: Option<&str>,
    batch_id: &str,
) -> Result<usize> {
    use crate::logging::transaction;
    sink.storage.check()?;
    let catalog = &sink.catalog;
    let mut token = publish::token(delivery, &sink.policy, &groups)?;
    if sink.ordered {
        publish::require_sequence(&mut token)?;
    }
    if publish::seen(&sink.db, &token).await? {
        sink.storage.check()?;
        sink.commits.replayed(groups.records);
        return Ok(0);
    }
    // Estimate the uncompressed scalar payload without serializing another copy.
    // File overhead, compression, other processes and quotas can change actual needs.
    let planned = groups
        .rows
        .values()
        .flatten()
        .flat_map(|row| row.values())
        .try_fold(0u64, |sum, value| {
            let bytes = match value {
                Value::String(s) => s.len() as u64,
                Value::Bool(_) | Value::Null => 1,
                _ => 8,
            };
            sum.checked_add(bytes).context("batch size overflow")
        })?;
    sink.check_space(planned)?;
    let source_times = crate::metrics::SourceTimes::from_groups(&groups);
    let mut plans = Vec::new();
    for (name, rows) in groups.rows {
        let keys = sink
            .rules
            .keys(&name)
            .context("excluded table in ingestion plan")?;
        let config = keys.join(",");
        let ident = TableIdent::new(NamespaceIdent::new("cdc".into()), name);
        let pointers = crate::inspect::pointers(&sink.db, Some(&ident.name)).await?;
        let table = match pointers.as_slice() {
            [] => None,
            [(_, location)] => {
                crate::integrity::Verifier::new(&sink.db, sink.storage.root())
                    .check(location)
                    .await?;
                let table = catalog.load_table(&ident).await?;
                ensure!(
                    table.metadata_location_result()? == location,
                    "metadata changed while loading {ident}"
                );
                Some(table)
            }
            _ => anyhow::bail!("ambiguous catalog pointer for {ident}"),
        };
        let new = additions(&rows, table.as_ref()).with_context(|| ident.to_string())?;
        if let Some(t) = &table {
            validate_history(t, new.len())
                .with_context(|| format!("unsafe schema history for {ident}"))?;
            ensure!(
                t.metadata()
                    .properties()
                    .get("ice1.keys")
                    .map(String::as_str)
                    .unwrap_or("")
                    == config,
                "key configuration mismatch for {ident}"
            );
            ensure!(
                t.metadata().format_version() == iceberg::spec::FormatVersion::V3
                    && t.metadata().default_partition_spec().fields().is_empty(),
                "only unpartitioned v3 tables supported"
            );
        }
        let mut properties = HashMap::new();
        if !keys.is_empty()
            && let Some(contract) =
                validate_replacements(&rows, table.as_ref(), sink.rules.keep_deletes(&ident.name))
                    .with_context(|| ident.to_string())?
        {
            properties.insert("ice1.image-fields-v1".to_owned(), contract);
        }
        if table.is_none() {
            properties.insert("ice1.keys".to_owned(), config);
        }
        let rows = retain_last(rows, keys)?;
        plans.push((ident, rows, table, new, keys, properties));
    }
    let mut count = 0;
    let mut pending = Vec::new();
    let mut fingerprints = Vec::new();
    for (ident, rows, existing, new, keys, properties) in plans {
        sink.check_space(0)?;
        let wrote_metadata = existing.is_none() || !new.is_empty() || !properties.is_empty();
        let table = match existing {
            None => {
                let fields = new.into_iter().enumerate().map(|(i, (name, ty))| {
                    Arc::new(if keys.contains(&name) {
                        NestedField::required(i as i32 + 1, name, ty)
                    } else {
                        NestedField::optional(i as i32 + 1, name, ty)
                    })
                });
                let schema = Schema::builder().with_fields(fields).build()?;
                let root = sink.storage.root().join("cdc").join(&ident.name);
                let creation = TableCreation::builder()
                    .format_version(iceberg::spec::FormatVersion::V3)
                    .name(ident.name.clone())
                    .location(root.to_str().context("invalid warehouse path")?.to_owned())
                    .schema(schema)
                    .properties(properties)
                    .build();
                let metadata = TableMetadataBuilder::from_table_creation(creation)?
                    .build()?
                    .metadata;
                Table::builder()
                    .identifier(ident.clone())
                    .metadata(metadata)
                    .file_io(iceberg::io::FileIO::new_with_fs())
                    .runtime(iceberg::Runtime::try_current()?)
                    .build()?
            }
            Some(table) if wrote_metadata => {
                let prior = table.metadata().current_schema().clone();
                let mut fields = prior.as_struct().fields().to_vec();
                let mut id = table.metadata().last_column_id();
                for (name, ty) in &new {
                    id = id.checked_add(1).context("field ID overflow")?;
                    fields.push(Arc::new(NestedField::optional(id, name, ty.clone())));
                }
                let schema = Schema::builder().with_fields(fields).build()?;
                // Only the final metadata file goes into the history log.
                let metadata = table
                    .metadata()
                    .clone()
                    .into_builder(None)
                    .set_properties(properties)?
                    .add_current_schema(schema)?
                    .build()?
                    .metadata;
                let updated = Table::builder()
                    .identifier(ident.clone())
                    .metadata(metadata)
                    .metadata_location(table.metadata_location_result()?)
                    .file_io(table.file_io().clone())
                    .runtime(iceberg::Runtime::try_current()?)
                    .build()?;
                let current = updated.metadata().current_schema();
                validate_transition(&prior, current)
                    .with_context(|| format!("unsafe schema update for {ident}"))?;
                ensure!(
                    current.as_struct().fields().len()
                        == prior.as_struct().fields().len() + new.len()
                        && new.iter().all(|(name, ty)| current
                            .field_by_name(name)
                            .is_some_and(|f| f.field_type.as_ref() == ty)),
                    "published schema does not match planned additions for {ident}"
                );
                updated
            }
            Some(table) => table,
        };
        sink.storage.check()?;
        #[cfg(test)]
        if wrote_metadata {
            crate::tests::crash_point("schema_planned");
        }
        #[cfg(test)]
        crate::tests::crash_point("before_files");
        let mut files = vec![];
        if !keys.is_empty() && table.metadata().current_snapshot().is_some() {
            files.extend(write_files(&table, &rows, keys).await?);
        }
        let mut rows = rows;
        count += rows.len();
        if !keys.is_empty() && !sink.rules.keep_deletes(&ident.name) {
            rows.retain(|r| r["__op"] != "d");
        }
        if !rows.is_empty() {
            files.extend(write_files(&table, &rows, &[]).await?);
        }
        #[cfg(test)]
        crate::tests::crash_point("after_files");
        let mut directories = std::collections::BTreeSet::new();
        for file in &files {
            let p = file.file_path();
            let path = Path::new(p.strip_prefix("file://").unwrap_or(p));
            directories.insert(path.parent().context("invalid data path")?.to_owned());
        }
        if !files.is_empty() {
            sink.storage.check()?;
            pending.push(
                publish::stage(&table, files, None, &mut fingerprints)
                    .await
                    .with_context(|| ident.to_string())?,
            );
        } else if wrote_metadata {
            let metadata = table
                .metadata()
                .clone()
                .into_builder(table.metadata_location().map(str::to_owned))
                .build()?
                .metadata;
            pending.push(publish::stage_metadata(&table, &metadata, &mut fingerprints).await?);
        }
        let location = table.metadata().location();
        let root = Path::new(location.strip_prefix("file://").unwrap_or(location));
        directories.insert(root.join("metadata"));
        for dir in directories {
            tokio::fs::File::open(dir).await?.sync_all().await?;
        }
        for dir in root.ancestors().take(3) {
            tokio::fs::File::open(dir).await?.sync_all().await?;
        }
    }
    sink.check_space(0)?;
    let started = std::time::Instant::now();
    let checkpoint = transaction(
        batch_id,
        "publish",
        publish::commit(&sink.db, pending, token, fingerprints),
    )
    .await?;
    let ignored = groups.skipped + groups.tombstones;
    sink.commits.observe(
        started.elapsed(),
        checkpoint,
        source_times,
        groups.records - ignored,
        ignored,
    );
    sink.storage.check()?;
    if groups.skipped > 0 {
        crate::logging::Event::Excluded {
            batch_id,
            records: groups.skipped,
        }
        .log();
    }
    Ok(count)
}

async fn write_files(table: &Table, rows: &[Row], delete_keys: &[String]) -> Result<Vec<DataFile>> {
    let schema = table.metadata().current_schema().clone();
    let arrow = schema_to_arrow_schema(&schema)?;
    let mut decoder = arrow_json::ReaderBuilder::new(Arc::new(arrow))
        .with_batch_size(rows.len())
        .build_decoder()?;
    decoder.serialize(rows)?;
    let batch = decoder.flush()?.context("empty Arrow batch")?;
    ensure!(batch.num_rows() == rows.len(), "incomplete Arrow batch");
    let delete = if delete_keys.is_empty() {
        None
    } else {
        let ids = delete_keys
            .iter()
            .map(|key| {
                schema
                    .field_by_name(key)
                    .map(|f| f.id)
                    .context("missing equality column")
            })
            .collect::<Result<Vec<_>>>()?;
        Some(EqualityDeleteWriterConfig::new(ids, schema.clone())?)
    };
    let schema = match &delete {
        Some(cfg) => Arc::new(iceberg::arrow::arrow_schema_to_schema(
            cfg.projected_arrow_schema_ref(),
        )?),
        None => schema,
    };
    let files = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(
            parquet::file::properties::WriterProperties::default(),
            schema,
        ),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new(
            uuid::Uuid::new_v4().to_string(),
            None,
            DataFileFormat::Parquet,
        ),
    );
    if let Some(cfg) = delete {
        #[cfg(test)]
        crate::tests::limit_file("delete_parquet")?;
        let mut writer = EqualityDeleteFileWriterBuilder::new(files, cfg)
            .build(None)
            .await?;
        writer.write(batch).await?;
        return Ok(writer.close().await?);
    }
    #[cfg(test)]
    crate::tests::limit_file("data_parquet")?;
    let mut writer = DataFileWriterBuilder::new(files).build(None).await?;
    writer.write(batch).await?;
    Ok(writer.close().await?)
}
