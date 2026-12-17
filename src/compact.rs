//! Full-table rewrite for small, verified local v3 tables. Old files are retained.
use super::*;
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray,
};
use futures::TryStreamExt;
use iceberg::{spec::DataContentType, table::StaticTable};
use serde_json::json;
use sha2::{Digest, Sha256};

const MAX_ROWS: usize = 1_000_000;
const MAX_BYTES: u64 = 256 * 1024 * 1024;
const MAX_FILES: usize = 4096;

// Compare multisets, including duplicate rows, nulls and the exact float bits.
// Each scan must have the same Iceberg schema and column order.
fn collect(batch: &RecordBatch, hashes: &mut Vec<[u8; 32]>) -> Result<()> {
    ensure!(
        batch.num_rows() <= MAX_ROWS - hashes.len(),
        "compaction row limit exceeded"
    );
    for i in 0..batch.num_rows() {
        let mut h = Sha256::new();
        for array in batch.columns() {
            if array.is_null(i) {
                h.update([0]);
                continue;
            }
            h.update([1]);
            let any = array.as_any();
            if let Some(v) = any.downcast_ref::<Int64Array>() {
                h.update(v.value(i).to_le_bytes());
            } else if let Some(v) = any.downcast_ref::<BooleanArray>() {
                h.update([u8::from(v.value(i))]);
            } else if let Some(v) = any.downcast_ref::<Float64Array>() {
                h.update(v.value(i).to_bits().to_le_bytes());
            } else {
                let text = if let Some(v) = any.downcast_ref::<StringArray>() {
                    v.value(i)
                } else if let Some(v) = any.downcast_ref::<LargeStringArray>() {
                    v.value(i)
                } else if let Some(v) = any.downcast_ref::<StringViewArray>() {
                    v.value(i)
                } else {
                    bail!("unsupported compaction column type")
                };
                h.update((text.len() as u64).to_le_bytes());
                h.update(text.as_bytes());
            }
        }
        hashes.push(h.finalize().into());
    }
    Ok(())
}

// This writer has only append files and equality deletes. For a keyed row,
// the newest physical occurrence of a complete image is the only one that
// can survive. In append mode identical occurrences all survive.
type Lineage = HashMap<[u8; 32], Vec<(i64, i64)>>;

fn index_file(
    entry: &iceberg::spec::ManifestEntry,
    first: u64,
    schema: &Schema,
    index: &mut Lineage,
) -> Result<()> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let path = entry.file_path();
    let file = std::fs::File::open(path.strip_prefix("file://").unwrap_or(path))?;
    let arrow = Arc::new(schema_to_arrow_schema(schema)?);
    let mut offset = 0u64;
    let sequence = entry.sequence_number().context("missing data sequence")?;
    for batch in ParquetRecordBatchReaderBuilder::try_new(file)?.build()? {
        let batch = batch?;
        let columns = arrow
            .fields()
            .iter()
            .map(|field| {
                batch
                    .column_by_name(field.name())
                    .cloned()
                    .unwrap_or_else(|| {
                        arrow_array::new_null_array(field.data_type(), batch.num_rows())
                    })
            })
            .collect();
        let visible = RecordBatch::try_new(arrow.clone(), columns)?;
        let mut hashes = vec![];
        collect(&visible, &mut hashes)?;
        for (i, hash) in hashes.into_iter().enumerate() {
            let value = |name: &str| -> Result<Option<i64>> {
                let Some(col) = batch.column_by_name(name) else {
                    return Ok(None);
                };
                let array = col
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .context("invalid lineage type")?;
                Ok((!array.is_null(i)).then(|| array.value(i)))
            };
            let id = value("_row_id")?.unwrap_or(i64::try_from(
                first.checked_add(offset).context("row ID overflow")?,
            )?);
            let seq = value("_last_updated_sequence_number")?.unwrap_or(sequence);
            index.entry(hash).or_default().push((seq, id));
            offset += 1;
        }
    }
    ensure!(
        entry.record_count() == offset,
        "unexpected physical row count"
    );
    Ok(())
}

fn lineage_schema(schema: &Schema) -> Result<Arc<Schema>> {
    let mut fields = schema.as_struct().fields().to_vec();
    for (id, name) in [
        (2147483540, "_row_id"),
        (2147483539, "_last_updated_sequence_number"),
    ] {
        fields.push(Arc::new(NestedField::optional(
            id,
            name,
            Type::Primitive(PrimitiveType::Long),
        )));
    }
    Ok(Arc::new(Schema::builder().with_fields(fields).build()?))
}

pub async fn run(sink: &Sink, name: String, apply: bool) -> Result<Value> {
    let table = load(sink, &name).await?;
    let ident = table.identifier().clone();
    let meta = table.metadata();
    let snapshot = meta
        .current_snapshot()
        .context("table has no current snapshot")?;
    let mut prior = Vec::new();
    let mut starts = Vec::new();
    let mut bytes = 0u64;
    let mut rows = 0u64;
    let mut deletes = 0usize;
    for file in table.manifest_list_reader(snapshot).load().await?.entries() {
        let mut start = file.first_row_id;
        let manifest = file.load_manifest(table.file_io()).await?;
        for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
            ensure!(prior.len() < MAX_FILES, "compaction file limit exceeded");
            bytes = bytes
                .checked_add(entry.file_size_in_bytes())
                .context("file size overflow")?;
            match entry.content_type() {
                DataContentType::Data => {
                    let first = match entry.data_file().first_row_id() {
                        Some(id) => u64::try_from(id)?,
                        None => start.context("missing manifest lineage")?,
                    };
                    starts.push(first);
                    start = first.checked_add(entry.record_count());
                    rows = rows
                        .checked_add(entry.record_count())
                        .context("row count overflow")?
                }
                DataContentType::EqualityDeletes => deletes += 1,
                _ => bail!("position delete compaction unsupported"),
            }
            prior.push(entry.as_ref().clone());
        }
    }
    let mut report = json!({"table":name,"snapshot":snapshot.snapshot_id(),"data_files":prior.len()-deletes,"delete_files":deletes,"input_bytes":bytes,"physical_rows":rows,"published":false});
    if !apply || prior.len() < 2 {
        return Ok(report);
    }
    ensure!(
        bytes <= MAX_BYTES && rows <= MAX_ROWS as u64,
        "compaction input exceeds 256 MiB or one million physical rows"
    );
    sink.check_space(bytes)?;
    let mut lineage = Lineage::new();
    for (entry, first) in prior
        .iter()
        .filter(|e| e.content_type() == DataContentType::Data)
        .zip(starts)
    {
        index_file(entry, first, meta.current_schema(), &mut lineage)?;
    }
    for versions in lineage.values_mut() {
        versions.sort_unstable();
    }
    let output_schema = lineage_schema(meta.current_schema())?;
    let output_arrow = Arc::new(schema_to_arrow_schema(&output_schema)?);
    let builder = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(
            parquet::file::properties::WriterProperties::builder()
                .set_max_row_group_row_count(Some(8192))
                .build(),
            output_schema,
        ),
        128 * 1024 * 1024,
        table.file_io().clone(),
        DefaultLocationGenerator::new(meta)?,
        DefaultFileNameGenerator::new(
            uuid::Uuid::new_v4().to_string(),
            None,
            DataFileFormat::Parquet,
        ),
    );
    let mut writer = DataFileWriterBuilder::new(builder).build(None).await?;
    let mut expected = Vec::new();
    let mut scan = table
        .scan()
        .with_concurrency_limit(2)
        .with_batch_size(Some(4096))
        .build()?
        .to_arrow()
        .await?;
    while let Some(batch) = scan.try_next().await? {
        collect(&batch, &mut expected)?;
        sink.check_space(0)?;
        if batch.num_rows() > 0 {
            let mut ids = Vec::new();
            let mut seqs = Vec::new();
            for hash in &expected[expected.len() - batch.num_rows()..] {
                let (seq, id) = lineage
                    .get_mut(hash)
                    .and_then(Vec::pop)
                    .context("missing live row lineage")?;
                ids.push(id);
                seqs.push(seq);
            }
            let mut cols = batch.columns().to_vec();
            cols.push(Arc::new(Int64Array::from(ids)));
            cols.push(Arc::new(Int64Array::from(seqs)));
            writer
                .write(RecordBatch::try_new(output_arrow.clone(), cols)?)
                .await?;
        }
    }
    let files = writer.close().await?;
    ensure!(!expected.is_empty(), "empty table rewrite refused");
    report["output_files"] = json!(files.len());
    report["logical_rows"] = json!(expected.len());
    let mut directories = std::collections::BTreeSet::new();
    for file in &files {
        let path = file.file_path();
        directories.insert(
            Path::new(path.strip_prefix("file://").unwrap_or(path))
                .parent()
                .context("missing file parent")?
                .to_owned(),
        );
    }
    let mut fingerprints = vec![];
    let pending = publish::stage(&table, files, Some(prior), &mut fingerprints).await?;
    let root = Path::new(
        meta.location()
            .strip_prefix("file://")
            .unwrap_or(meta.location()),
    );
    directories.insert(root.join("metadata"));
    directories.insert(root.to_owned());
    for dir in directories {
        tokio::fs::File::open(dir).await?.sync_all().await?;
    }
    #[cfg(test)]
    crate::tests::crash_point("compact_staged");
    let staged = StaticTable::from_metadata_file(&pending.new, ident, table.file_io().clone())
        .await?
        .into_table();
    ensure!(
        staged.metadata().current_schema() == meta.current_schema(),
        "compaction changed schema"
    );
    let mut actual = Vec::new();
    let mut scan = staged
        .scan()
        .with_concurrency_limit(2)
        .with_batch_size(Some(4096))
        .build()?
        .to_arrow()
        .await?;
    while let Some(batch) = scan.try_next().await? {
        collect(&batch, &mut actual)?;
    }
    expected.sort_unstable();
    actual.sort_unstable();
    ensure!(expected == actual, "compaction changed logical rows");
    sink.check_space(0)?;
    publish::commit(&sink.db, vec![pending], None, fingerprints).await?;
    #[cfg(test)]
    crate::tests::crash_point("compact_committed");
    sink.storage.check()?;
    report["published"] = json!(true);
    Ok(report)
}

async fn load(sink: &Sink, name: &str) -> Result<Table> {
    let pointers = crate::inspect::pointers(&sink.db, Some(name)).await?;
    let [(_, location)] = pointers.as_slice() else {
        bail!("unknown or ambiguous table")
    };
    let ident = TableIdent::new(NamespaceIdent::new("cdc".into()), name.to_owned());
    let table = sink.catalog.load_table(&ident).await?;
    ensure!(
        table.metadata_location_result()? == location,
        "catalog pointer changed"
    );
    validate_history(&table, 0)?;
    let meta = table.metadata();
    ensure!(
        meta.format_version() == iceberg::spec::FormatVersion::V3
            && meta.default_partition_spec().fields().is_empty(),
        "maintenance requires unpartitioned v3"
    );
    let keys = sink.rules.keys(name).context("table excluded by rules")?;
    ensure!(
        meta.properties().get("ice1.keys") == Some(&keys.join(",")),
        "key configuration mismatch"
    );

    Ok(table)
}

pub async fn expire(sink: &Sink, name: String, keep: usize, apply: bool) -> Result<Value> {
    ensure!(keep > 0, "must retain current snapshot");
    let table = load(sink, &name).await?;
    let meta = table.metadata();
    // The pinned crate does not expose a public reference iterator. Refuse
    // non-main references before remove_snapshots can prune tags or branches.
    let encoded = serde_json::to_value(meta)?;
    ensure!(
        encoded["refs"]
            .as_object()
            .is_some_and(|refs| refs.len() == 1 && refs.contains_key("main")),
        "expiration requires a single main branch"
    );
    let mut history = meta.snapshots().collect::<Vec<_>>();
    history.sort_unstable_by_key(|s| std::cmp::Reverse(s.sequence_number()));
    ensure!(
        history.first().map(|s| s.snapshot_id()) == meta.current_snapshot_id()
            && history
                .windows(2)
                .all(|p| p[0].parent_snapshot_id() == Some(p[1].snapshot_id())
                    && p[0].sequence_number() > p[1].sequence_number()),
        "expiration requires a linear snapshot history"
    );
    let ids = history
        .iter()
        .skip(keep)
        .map(|s| s.snapshot_id())
        .collect::<Vec<_>>();
    let mut report = json!({"table":name,"published":false,"expire_snapshot_ids":ids,"retained":history.len()-ids.len(),"files_deleted":0});
    if !apply || ids.is_empty() {
        return Ok(report);
    }
    sink.check_space(0)?;
    let prior = table.metadata_location_result()?;
    let updated = meta
        .clone()
        .into_builder(Some(prior.to_owned()))
        .remove_snapshots(&ids)
        .build()?
        .metadata;
    ensure!(
        updated.current_snapshot_id() == meta.current_snapshot_id()
            && updated.snapshots().len() == keep
            && history
                .iter()
                .take(keep)
                .all(|s| updated.snapshot_by_id(s.snapshot_id()) == Some(*s)),
        "expiration changed retained snapshots"
    );
    let mut fingerprints = Vec::new();
    let pending = publish::stage_metadata(&table, &updated, &mut fingerprints).await?;
    let path = Path::new(pending.new.strip_prefix("file://").unwrap_or(&pending.new));
    tokio::fs::File::open(path.parent().context("missing metadata directory")?)
        .await?
        .sync_all()
        .await?;
    #[cfg(test)]
    crate::tests::crash_point("expire_staged");
    sink.check_space(0)?;
    publish::commit(&sink.db, vec![pending], None, fingerprints).await?;
    #[cfg(test)]
    crate::tests::crash_point("expire_committed");
    sink.storage.check()?;
    report["published"] = json!(true);
    Ok(report)
}
