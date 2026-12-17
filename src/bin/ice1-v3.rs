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
use futures::{StreamExt, TryStreamExt};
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

#[derive(Default, serde::Serialize)]
struct PublicationIo {
    rewrite_us: u64,
    metadata_us: u64,
    upload_us: u64,
    catalog_us: u64,
    logical_bytes: usize,
    parquet_read_bytes: usize,
    parquet_write_bytes: usize,
    parquet_files_written: usize,
    metadata_write_bytes: usize,
    table_metadata_write_bytes: usize,
    hot_splits: usize,
    cold_merges: usize,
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
    io: PublicationIo,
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

    fn lookup(&self, root: &str, path: &str) -> Result<Option<Bytes>> {
        let relative = path.strip_prefix(root).context("object outside table")?;
        ensure!(
            (relative.starts_with("/data/") || relative.starts_with("/metadata/"))
                && !relative.split('/').any(|s| s == ".."),
            "unexpected object path"
        );
        Ok(self.objects.get(path).cloned())
    }

    async fn fetch(&mut self, input: &Store, root: &str, path: &str) -> Result<Bytes> {
        if let Some(bytes) = self.lookup(root, path)? {
            return Ok(bytes);
        }
        let data = input.get(path).await?;
        self.reads += 1;
        if path.ends_with(".parquet") {
            self.parquet_reads += 1;
            self.io.parquet_read_bytes += data.len();
        }
        self.insert(path, data.clone());
        Ok(data)
    }
}

const REWRITE_WINDOW: usize = 2;
const EXTRA_DECODED_BYTES: usize = 48 * 1024 * 1024;

struct Encoded {
    bytes: Bytes,
    count: u64,
    bounds: Option<cloud_rows::Bounds>,
}

fn encode(
    (batch, bounds): (arrow_array::RecordBatch, Option<cloud_rows::Bounds>),
    heat: Option<&str>,
) -> Result<Encoded> {
    let props = parquet::file::properties::WriterProperties::builder()
        .set_key_value_metadata(heat.map(|history| {
            vec![parquet::file::metadata::KeyValue {
                key: cloud_rows::HEAT.into(),
                value: Some(history.into()),
            }]
        }))
        .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
        .build();
    let mut bytes = Vec::new();
    let mut out = parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props))?;
    out.write(&batch)?;
    out.close()?;
    Ok(Encoded {
        bytes: bytes.into(),
        count: batch.num_rows() as u64,
        bounds,
    })
}

struct SourceFile {
    path: String,
    size: u64,
    first: u64,
    seq: i64,
    count: u64,
}

async fn load_window(
    sources: &[SourceFile],
    rows: &Rows,
    cache: &mut Cache,
    input: &Store,
    root: &str,
) -> Result<Vec<Rows>> {
    let decoded = futures::future::try_join_all(sources.iter().map(|source| {
        let cached = cache.lookup(root, &source.path);
        let mut file = rows.empty_file();
        async move {
            let (raw, fetched) = match cached? {
                Some(raw) => (raw, false),
                None => (input.get(&source.path).await?, true),
            };
            ensure!(raw.len() as u64 == source.size, "truncated parquet");
            let bytes = raw.clone();
            let (first, seq, count) = (source.first, source.seq, source.count);
            let file = tokio::task::spawn_blocking(move || {
                file.read(bytes, first, seq, count)?;
                Ok::<_, anyhow::Error>(file)
            })
            .await??;
            Ok::<_, anyhow::Error>((file, fetched.then_some(raw)))
        }
    }))
    .await?;
    Ok(decoded
        .into_iter()
        .zip(sources)
        .map(|((file, raw), source)| {
            if let Some(raw) = raw {
                cache.reads += 1;
                cache.parquet_reads += 1;
                cache.io.parquet_read_bytes += raw.len();
                cache.insert(&source.path, raw);
            }
            file
        })
        .collect())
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
        cache.io = PublicationIo::default();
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
    encoded: Bytes,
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
            let mut sources = Vec::new();
            let next_seq = meta.next_sequence_number();
            let adaptive = !compact
                && rows.supports_sizing()
                && meta
                    .properties()
                    .get("ice1.adaptive-sizing")
                    .is_some_and(|s| s == "true")
                && events.iter().any(|e| e["op"] != "r");
            let cooling = adaptive && next_seq >= 33 && next_seq % 8 == 0;
            let mut cold = rows.empty_file();
            let planning = std::time::Instant::now();
            if let Some(head) = meta.current_snapshot() {
                let mut pending = Vec::new();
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
                        retained +=
                            m.added_rows_count.unwrap_or(0) + m.existing_rows_count.unwrap_or(0);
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
                                let id =
                                    base.checked_add(added_offset).context("row ID overflow")?;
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
                    if !any_touched && !cooling {
                        retained += manifest_rows;
                        manifests.push(m);
                        continue;
                    }
                    pending.push((m, live_entries, any_touched, manifest_rows));
                }
                let pair = if cooling {
                    rows.cold_pair(
                        pending.iter().flat_map(|(_, entries, _, _)| {
                            entries.iter().map(|(e, _, _)| {
                                (
                                    &e.data_file,
                                    e.file_sequence_number
                                        .or(e.sequence_number)
                                        .unwrap_or(next_seq),
                                )
                            })
                        }),
                        next_seq,
                    )
                } else {
                    None
                };
                let merging =
                    |path: &str| pair.as_ref().is_some_and(|p| p.iter().any(|s| s == path));
                for (m, live_entries, any_touched, manifest_rows) in pending {
                    if !any_touched && !live_entries.iter().any(|(e, _, _)| merging(e.file_path()))
                    {
                        retained += manifest_rows;
                        manifests.push(m);
                        continue;
                    }
                    for (e, first, touched) in live_entries {
                        let seq = e.sequence_number.context("missing sequence")?;
                        let merge = merging(e.file_path());
                        if touched || merge {
                            if compact || merge {
                                let raw =
                                    cache.fetch(input, meta.location(), e.file_path()).await?;
                                ensure!(
                                    raw.len() as u64 == e.file_size_in_bytes(),
                                    "truncated parquet"
                                );
                                let target = if merge { &mut cold } else { &mut rows };
                                target.read(raw, first, seq, e.record_count())?;
                            } else {
                                sources.push(SourceFile {
                                    path: e.file_path().into(),
                                    size: e.file_size_in_bytes(),
                                    first,
                                    seq,
                                    count: e.record_count(),
                                });
                            }
                            deleted += e.record_count();
                            writer.add_delete_file(
                                e.data_file.clone(),
                                seq,
                                e.file_sequence_number,
                            )?;
                        } else {
                            let df = with_first_row_id(&e.data_file, i64::try_from(first)?)?;
                            let snap_id = e.snapshot_id.unwrap_or(m.added_snapshot_id);
                            writer.add_existing_file(df, snap_id, seq, e.file_sequence_number)?;
                            retained += e.record_count();
                            existing_rows += e.record_count();
                        }
                    }
                }
            }
            cache.io.metadata_us += planning.elapsed().as_micros() as u64;
            let rewrite = std::time::Instant::now();
            // Always keep the final window. Retain earlier windows only within
            // this table's temporary budget, falling back to immutable rereads.
            let mut retained_windows = HashMap::new();
            let mut remaining = EXTRA_DECODED_BYTES;
            for (window, chunk) in sources.chunks(REWRITE_WINDOW).enumerate() {
                let mut decoded = load_window(chunk, &rows, cache, input, meta.location()).await?;
                for (i, file) in decoded.iter_mut().enumerate() {
                    rows.extract(window * REWRITE_WINDOW + i, file)?;
                }
                if (window + 1) * REWRITE_WINDOW >= sources.len() {
                    retained_windows.insert(window, decoded);
                } else if retained_windows.len() < 4 {
                    let size = decoded.iter().map(Rows::decoded_bytes).sum::<usize>();
                    if size <= remaining {
                        remaining -= size;
                        retained_windows.insert(window, decoded);
                    }
                }
            }
            rows.apply()?;
            let mut staged_bytes = 0usize;
            let mut emit = |Encoded {
                                bytes: parquet,
                                count: n,
                                bounds,
                            }: Encoded|
             -> Result<()> {
                let file_uuid = uuid::Uuid::new_v4();
                let data_path = format!("{}/data/{file_uuid}.parquet", meta.location());
                count += n;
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
                staged_bytes += parquet.len();
                ensure!(
                    staged_bytes <= 256 * 1024 * 1024,
                    "group exceeds staged output limit"
                );
                files.push((data_path, parquet));
                Ok(())
            };
            for output in cold.batches(8192)? {
                cache.io.cold_merges += 1;
                emit(encode(output, None)?)?;
            }
            drop(cold);
            for (window, chunk) in sources.chunks(REWRITE_WINDOW).enumerate().rev() {
                let decoded = match retained_windows.remove(&window) {
                    Some(files) => files,
                    None => load_window(chunk, &rows, cache, input, meta.location()).await?,
                };
                let mut jobs = Vec::with_capacity(decoded.len());
                for (i, mut file) in decoded.into_iter().enumerate() {
                    let changed = rows.replace(window * REWRITE_WINDOW + i, &mut file);
                    let (target, heat) = if adaptive {
                        file.sizing(next_seq, chunk[i].size, changed)
                    } else {
                        (cloud_rows::LIMIT, None)
                    };
                    jobs.push(tokio::task::spawn_blocking(move || {
                        let outputs = file.batches(target)?;
                        let split = outputs.len() > 1 && target < cloud_rows::LIMIT;
                        let encoded = outputs
                            .into_iter()
                            .map(|output| encode(output, heat.as_deref()))
                            .collect::<Result<Vec<_>>>()?;
                        Ok::<_, anyhow::Error>((split, encoded))
                    }));
                }
                // Join the entire window even on error. Manifest order determines
                // inherited row IDs and must not depend on task completion order.
                for result in futures::future::join_all(jobs).await {
                    let (split, outputs) = result??;
                    if split {
                        cache.io.hot_splits += 1;
                    }
                    for output in outputs {
                        emit(output)?;
                    }
                }
            }
            let outputs = if compact {
                rows.batches(req.target_rows.unwrap_or(4096))?
            } else {
                rows.inserts()?
            };
            for output in outputs {
                emit(encode(output, None)?)?;
            }
            cache.io.rewrite_us += rewrite.elapsed().as_micros() as u64;
            let manifests_start = std::time::Instant::now();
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
            cache.io.metadata_us += manifests_start.elapsed().as_micros() as u64;
        }
        let build = std::time::Instant::now();
        let metadata = builder.build()?.metadata;
        cache.io.metadata_us += build.elapsed().as_micros() as u64;
        metadata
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
            MetadataLocation::from_str(old)?
                .with_next_version()
                .with_new_metadata(&metadata)
        }
        None => MetadataLocation::new_with_metadata(metadata.location().to_owned(), &metadata),
    };
    // Let Iceberg match the filename suffix and codec. Encode before any
    // participant uploads so an invalid property fails the entire plan.
    let encode = std::time::Instant::now();
    metadata.write_to(&io, &next).await?;
    let next = next.to_string();
    let encoded = io.new_input(&next)?.read().await?;
    cache.io.metadata_us += encode.elapsed().as_micros() as u64;
    Ok(Prepared {
        table: req.table,
        prior,
        next,
        encoded,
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
            encoded,
            metadata,
            files,
        } = self;
        cache.io.metadata_write_bytes += encoded.len();
        cache.io.table_metadata_write_bytes += encoded.len();
        let upload = std::time::Instant::now();
        futures::stream::iter(
            files
                .iter()
                .map(|(path, data)| input.put(path, data.clone()))
                .chain([input.put(&next, encoded)]),
        )
        .buffer_unordered(8)
        .try_collect::<Vec<_>>()
        .await?;
        cache.io.upload_us += upload.elapsed().as_micros() as u64;
        let catalog = std::time::Instant::now();
        let [db, name] = table;
        if !input
            .publish(&db, &name, prior.as_deref(), &next, &metadata)
            .await?
        {
            return Ok(json!({"conflict":true}));
        }
        cache.io.catalog_us += catalog.elapsed().as_micros() as u64;
        for (path, data) in files {
            if path.ends_with(".parquet") {
                cache.io.parquet_files_written += 1;
                cache.io.parquet_write_bytes += data.len();
            } else {
                cache.io.metadata_write_bytes += data.len();
            }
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
