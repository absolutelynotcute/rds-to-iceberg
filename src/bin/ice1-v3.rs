//! One JSON request and one receipt per commit. File bytes stay in Rust.
#[path = "../cloud_store.rs"]
mod cloud_store;
#[path = "../publication.rs"]
mod publication;
#[path = "../transactions.rs"]
mod transactions;
use cloud_store::Store;
use iceberg::MetadataLocation;
use std::str::FromStr;
#[path = "../cloud_rows.rs"]
mod cloud_rows;
use cloud_rows::Rows;
#[path = "../v3.rs"]
mod v3;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use iceberg::{TableCreation, io::FileIO, spec::*};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    io::{BufRead, Write},
};

#[derive(Deserialize)]
struct Request {
    table: [String; 2],
    metadata: Option<TableMetadata>,
    location: String,
    properties: HashMap<String, String>,
    schema: Option<Schema>,
    #[serde(default)]
    expire: Vec<i64>,
    events: Option<Vec<Value>>,
    #[serde(default)]
    compact: bool,
    #[serde(default)]
    target_rows: Option<usize>,
}

// Object paths are unique for every write and never reused.
// Never cache catalog pointers, table metadata or the result of a commit.
#[derive(Default)]
struct Cache {
    objects: HashMap<String, Bytes>,
    fifo: VecDeque<String>,
    bytes: usize,
    reads: usize,
    parquet_reads: usize,
}

impl Cache {
    fn insert(&mut self, path: &str, data: Bytes) {
        if data.len() > 4 * 1024 * 1024 || self.objects.contains_key(path) {
            return;
        }
        while self.bytes + data.len() > 32 * 1024 * 1024 || self.fifo.len() >= 2048 {
            let victim = self.fifo.pop_front().expect("nonempty cache");
            self.bytes -= self.objects.remove(&victim).expect("tracked object").len();
        }
        self.bytes += data.len();
        self.fifo.push_back(path.into());
        self.objects.insert(path.into(), data);
    }

    async fn fetch(&mut self, input: &Store, root: &str, path: &str) -> Result<Bytes> {
        let relative = path.strip_prefix(root).context("object outside table")?;
        ensure!(
            (relative.starts_with("/data/") || relative.starts_with("/metadata/"))
                && !relative.split('/').any(|s| s == ".."),
            "unexpected object path"
        );
        if let Some(bytes) = self.objects.get(path) {
            return Ok(bytes.clone());
        }
        let data = input.get(path).await?;
        self.reads += 1;
        self.parquet_reads += usize::from(path.ends_with(".parquet"));
        self.insert(path, data.clone());
        Ok(data)
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let store = Store::connect().await?;
    let mut input = std::io::stdin().lock();
    let mut cache = Cache::default();
    loop {
        let mut line = String::new();
        if input.read_line(&mut line)? == 0 {
            return Ok(());
        }
        if let Some(payload) = line.strip_prefix("reclaim ") {
            let cleanup: cloud_store::Cleanup = serde_json::from_str(payload)?;
            let report = store.reclaim(cleanup).await?;
            cache = Cache::default();
            println!("{report}");
            continue;
        }
        if let Some(plan) = line.strip_prefix("assemble ") {
            let plan: transactions::Plan = serde_json::from_str(plan)?;
            let mut out = std::io::stdout().lock();
            let parts = plan.assemble(|cursor, wait| {
                writeln!(out, "{}", json!({"after":cursor,"wait":wait}))?;
                out.flush()?;
                let mut page = String::new();
                input.read_line(&mut page)?;
                Ok(serde_json::from_str(&page)?)
            })?;
            writeln!(out, "{parts}")?;
            out.flush()?;
            continue;
        }
        cache.reads = 0;
        cache.parquet_reads = 0;
        let reply = if let Some(payload) = line.strip_prefix("group ") {
            let group: publication::Group = serde_json::from_str(payload)?;
            drop(line);
            group.publish(&store, &mut cache, &mut input).await?
        } else {
            let req: Request = serde_json::from_str(&line)?;
            drop(line);
            prepare(req, &store, &mut cache)
                .await?
                .commit(&store, &mut cache)
                .await?
        };
        let mut out = std::io::stdout().lock();
        writeln!(out, "{reply}")?;
        out.flush()?;
    }
}
struct Prepared {
    table: [String; 2],
    prior: Option<String>,
    next: String,
    metadata: TableMetadata,
    files: Vec<(String, Bytes)>,
}

fn with_first_row_id(df: &DataFile, first_row_id: i64) -> Result<DataFile> {
    if df.first_row_id() == Some(first_row_id) {
        return Ok(df.clone());
    }
    let mut builder = DataFileBuilder::default();
    builder
        .content(df.content_type())
        .file_path(df.file_path().to_owned())
        .file_format(df.file_format())
        .partition(df.partition().clone())
        .record_count(df.record_count())
        .file_size_in_bytes(df.file_size_in_bytes())
        .column_sizes(df.column_sizes().clone())
        .value_counts(df.value_counts().clone())
        .null_value_counts(df.null_value_counts().clone())
        .nan_value_counts(df.nan_value_counts().clone())
        .lower_bounds(df.lower_bounds().clone())
        .upper_bounds(df.upper_bounds().clone())
        .key_metadata(df.key_metadata().map(|k| k.to_vec()))
        .split_offsets(df.split_offsets().map(|s| s.to_vec()))
        .equality_ids(df.equality_ids())
        .first_row_id(Some(first_row_id));
    if let Some(id) = df.sort_order_id() {
        builder.sort_order_id(id);
    }
    Ok(builder.build()?)
}
async fn prepare(req: Request, input: &Store, cache: &mut Cache) -> Result<Prepared> {
    let prior = req.metadata.as_ref().map(|_| req.location.clone());
    let io = FileIO::new_with_memory();
    let mut files: Vec<(String, Bytes)> = vec![];
    let metadata = if let Some(meta) = req.metadata {
        ensure!(
            meta.format_version() == FormatVersion::V3
                && meta.default_partition_spec().fields().is_empty(),
            "expected unpartitioned v3"
        );
        let mut builder = meta
            .clone()
            .into_builder(Some(req.location))
            .set_properties(req.properties)?;
        if let Some(schema) = req.schema {
            builder = builder.add_current_schema(schema)?;
        }
        if !req.expire.is_empty() {
            builder = builder.remove_snapshots(&req.expire);
        }
        // An unchanged participant needs a new receipt, but can pin its
        // existing snapshot. Empty first publications still need a snapshot.
        let compact = req.compact;
        if let Some(events) = if compact {
            ensure!(
                req.events.as_ref().is_none_or(Vec::is_empty),
                "compact cannot be combined with events"
            );
            meta.current_snapshot().map(|_| Vec::new())
        } else {
            req.events
                .filter(|events| !events.is_empty() || meta.current_snapshot().is_none())
        } {
            let mut rows = Rows::new(&meta, &events)?;
            let (uuid, id) = v3::new_snapshot_id(&meta);
            let prefix = format!("{}/metadata/{uuid}", meta.location());
            let list = format!("{prefix}-list.avro");
            let path = format!("{prefix}.avro");
            let mut writer = ManifestWriterBuilder::new(
                io.new_output(&path)?,
                Some(id),
                meta.current_schema().clone(),
                meta.default_partition_spec().as_ref().clone(),
            )
            .build_v3_data();
            let mut manifests = vec![];
            let mut deleted = 0;
            let mut count = 0;
            let mut retained = 0;
            let mut existing_rows = 0u64;
            if let Some(head) = meta.current_snapshot() {
                let list_bytes = cache
                    .fetch(input, meta.location(), head.manifest_list())
                    .await?;
                for m in ManifestList::parse_with_version(&list_bytes, FormatVersion::V3)?
                    .consume_entries()
                {
                    if !m.has_added_files() && !m.has_existing_files() {
                        continue;
                    }
                    if !compact && events.is_empty() {
                        retained += m.added_rows_count.unwrap_or(0)
                            + m.existing_rows_count.unwrap_or(0);
                        manifests.push(m);
                        continue;
                    }
                    let raw = cache
                        .fetch(input, meta.location(), &m.manifest_path)
                        .await?;
                    let source = FileIO::new_with_memory();
                    source.new_output(&m.manifest_path)?.write(raw).await?;
                    let manifest = m.load_manifest(&source).await?;
                    let mut live_entries = Vec::new();
                    let mut added_offset = 0u64;
                    let mut manifest_rows = 0u64;
                    let mut any_touched = false;
                    for e in manifest.entries() {
                        if !e.is_alive() {
                            continue;
                        }
                        ensure!(
                            e.content_type() == DataContentType::Data,
                            "unexpected file layout"
                        );
                        let first = match e.data_file.first_row_id() {
                            Some(id) => u64::try_from(id)?,
                            None => {
                                ensure!(
                                    e.status == ManifestStatus::Added,
                                    "existing entry missing first_row_id"
                                );
                                let base = m.first_row_id.context("missing row ID")?;
                                let id = base
                                    .checked_add(added_offset)
                                    .context("row ID overflow")?;
                                added_offset = added_offset
                                    .checked_add(e.record_count())
                                    .context("row ID overflow")?;
                                id
                            }
                        };
                        let touched = compact || rows.needs_file(&e.data_file);
                        any_touched |= touched;
                        manifest_rows += e.record_count();
                        live_entries.push((e.clone(), first, touched));
                    }
                    if !any_touched {
                        retained += manifest_rows;
                        manifests.push(m);
                        continue;
                    }
                    for (e, first, touched) in live_entries {
                        let seq = e.sequence_number.context("missing sequence")?;
                        if touched {
                            let raw = cache.fetch(input, meta.location(), e.file_path()).await?;
                            ensure!(
                                raw.len() as u64 == e.file_size_in_bytes(),
                                "truncated parquet"
                            );
                            rows.read(raw, first, seq, e.record_count())?;
                            deleted += e.record_count();
                            writer.add_delete_file(
                                e.data_file.clone(),
                                seq,
                                e.file_sequence_number,
                            )?;
                        } else {
                            let df = with_first_row_id(&e.data_file, i64::try_from(first)?)?;
                            let snap_id = e
                                .snapshot_id
                                .unwrap_or(m.added_snapshot_id);
                            writer.add_existing_file(df, snap_id, seq, e.file_sequence_number)?;
                            retained += e.record_count();
                            existing_rows += e.record_count();
                        }
                    }
                }
            }
            rows.apply()?;
            let outputs = if compact {
                rows.batches(req.target_rows.unwrap_or(4096))?
            } else {
                match rows.batch()? {
                    Some(batch) => vec![(batch, rows.bounds())],
                    None => vec![],
                }
            };
            for (batch, bounds) in outputs {
                let file_uuid = uuid::Uuid::new_v4();
                let data_path = format!("{}/data/{file_uuid}.parquet", meta.location());
                let mut parquet = Vec::new();
                let props = parquet::file::properties::WriterProperties::builder()
                    .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
                    .build();
                let mut out = parquet::arrow::ArrowWriter::try_new(
                    &mut parquet,
                    batch.schema(),
                    Some(props),
                )?;
                let n = batch.num_rows() as u64;
                count += n;
                out.write(&batch)?;
                out.close()?;
                let mut data = DataFileBuilder::default();
                data.content(DataContentType::Data)
                    .file_path(data_path.clone())
                    .file_format(DataFileFormat::Parquet)
                    .record_count(n)
                    .file_size_in_bytes(parquet.len() as u64);
                if let Some((k, min, max)) = bounds {
                    data.lower_bounds(HashMap::from([(k, min)]));
                    data.upper_bounds(HashMap::from([(k, max)]));
                }
                writer.add_file(data.build()?, meta.next_sequence_number())?;
                files.push((data_path, parquet.into()));
            }
            if count + deleted + existing_rows > 0 {
                manifests.push(writer.write_manifest_file().await?);
                files.push((path.clone(), io.new_input(path)?.read().await?));
            }
            let operation = if compact {
                Operation::Replace
            } else if deleted == 0 {
                Operation::Append
            } else if count == 0 {
                Operation::Delete
            } else {
                Operation::Overwrite
            };
            let summary = Summary {
                operation,
                additional_properties: HashMap::from([
                    ("added-records".into(), count.to_string()),
                    ("deleted-records".into(), deleted.to_string()),
                    ("total-records".into(), (retained + count).to_string()),
                ]),
            };
            let snap = v3::snapshot(
                &meta,
                &io,
                list.clone(),
                id,
                manifests,
                count + existing_rows,
                summary,
            )
            .await?;
            files.push((list.clone(), io.new_input(list)?.read().await?));
            builder = builder.set_branch_snapshot(snap, "main")?;
        }
        builder.build()?.metadata
    } else {
        let creation = TableCreation::builder()
            .name("ice1".to_string())
            .format_version(FormatVersion::V3)
            .location(req.location)
            .schema(req.schema.context("missing schema")?)
            .properties(req.properties)
            .build();
        TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata
    };
    let next = match &prior {
        Some(old) => {
            ensure!(
                old.strip_prefix(metadata.location())
                    .is_some_and(|s| s.starts_with("/metadata/")),
                "unexpected prior location"
            );
            MetadataLocation::from_str(old)?.with_next_version()
        }
        None => MetadataLocation::new_with_metadata(metadata.location().to_owned(), &metadata),
    }
    .to_string();
    Ok(Prepared {
        table: req.table,
        prior,
        next,
        metadata,
        files,
    })
}
impl Prepared {
    async fn commit(self, input: &Store, cache: &mut Cache) -> Result<Value> {
        let Prepared {
            table,
            prior,
            next,
            metadata,
            files,
        } = self;
        let json = Bytes::from(serde_json::to_vec(&metadata)?);
        futures::future::try_join_all(
            files
                .iter()
                .map(|(path, data)| input.put(path, data.clone()))
                .chain([input.put(&next, json)]),
        )
        .await?;
        let [db, name] = table;
        if !input
            .publish(&db, &name, prior.as_deref(), &next, &metadata)
            .await?
        {
            return Ok(json!({"conflict":true}));
        }
        for (path, data) in files {
            cache.insert(&path, data);
        }
        Ok(
            json!({"location":next,"metadata":metadata,"reads":cache.reads,"parquet_reads":cache.parquet_reads}),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immutable_cache_is_bounded_by_bytes_and_entries() {
        let mut cache = Cache::default();
        let data = Bytes::from(vec![0; 4 * 1024 * 1024]);
        for i in 0..9 {
            cache.insert(&i.to_string(), data.clone());
        }
        assert_eq!(cache.bytes, 32 * 1024 * 1024);
        assert_eq!(cache.objects.len(), 8);
        assert!(!cache.objects.contains_key("0"));
        cache.insert("8", Bytes::from_static(b"other"));
        assert_eq!(cache.objects["8"], data);
        for i in 0..3000 {
            cache.insert(&format!("m{i}"), Bytes::from_static(b"test"));
        }
        assert_eq!(cache.bytes, 2048 * 4);
        assert_eq!(cache.objects.len(), 2048);
    }
}
