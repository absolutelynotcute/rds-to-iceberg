//! Apply complete CDC images in source order. Only files selected by the
//! manifest bounds enter this bounded copy-on-write set.
use anyhow::{Context, Result, bail, ensure};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Int64Array,
    LargeBinaryArray, LargeStringArray, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use iceberg::{
    arrow::schema_to_arrow_schema,
    spec::{DataFile, Datum, TableMetadata},
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

pub const LIMIT: usize = 20_000;
pub const HEAT: &str = "ice1.recent-rewrites";
const RID: &str = "_row_id";
const SEQ: &str = "_last_updated_sequence_number";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Cell {
    Null,
    Long(i64),
    Text(String),
    Bool(bool),
    Bytes(Vec<u8>),
    Decimal(i128),
}

fn decimal(s: &str, precision: u8, scale: u8) -> Result<i128> {
    let unsigned = s.strip_prefix('-').unwrap_or(s);
    let (whole, fraction) = match unsigned.split_once('.') {
        Some((a, b)) if !b.is_empty() => (a, b),
        Some(_) => bail!("missing fractional digits"),
        None => (unsigned, ""),
    };
    ensure!(
        !whole.is_empty()
            && whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit()),
        "expected decimal string"
    );
    ensure!(
        fraction.len() <= usize::from(scale)
            && whole.trim_start_matches('0').len() <= usize::from(precision - scale),
        "decimal out of bounds"
    );
    let mut unscaled = format!("{whole}{fraction}");
    unscaled.extend(std::iter::repeat_n(
        '0',
        usize::from(scale) - fraction.len(),
    ));
    let n = unscaled.parse::<i128>()?;
    Ok(if s.starts_with('-') { -n } else { n })
}

fn timestamp(s: &str) -> Result<i64> {
    let b = s.as_bytes();
    ensure!(
        b.get(10) == Some(&b'T')
            && b.get(16) == Some(&b':')
            && (s.ends_with('Z') || (b.len() >= 25 && matches!(b[b.len() - 6], b'+' | b'-'))),
        "expected zoned UTC timestamp"
    );
    let end = if s.ends_with('Z') {
        b.len() - 1
    } else {
        b.len() - 6
    };
    ensure!(
        end == 19 || ((21..=26).contains(&end) && b[19] == b'.'),
        "invalid fractional precision"
    );
    let dt = chrono::DateTime::parse_from_rfc3339(s)?;
    ensure!(
        dt.timestamp_subsec_nanos() < 1_000_000_000
            && (-62135596800..=253402300799).contains(&dt.timestamp()),
        "timestamp out of bounds"
    );
    Ok(dt.timestamp_micros())
}

#[derive(Clone)]
struct Column {
    name: String,
    spec: String,
    kind: DataType,
}
impl Column {
    fn parse(&self, v: &Value) -> Result<Cell> {
        if v.is_null() {
            return Ok(Cell::Null);
        }
        ensure!(
            v != "__debezium_unavailable_value",
            "unavailable source value"
        );
        let string = || v.as_str().context("expected string");
        Ok(match self.spec.as_str() {
            "int" => Cell::Long(v.as_i64().context("expected signed integer")?),
            "boolean" => Cell::Bool(v.as_bool().context("expected boolean")?),
            "text" => Cell::Text(string()?.into()),
            "json" => {
                let s = string()?;
                serde_json::from_str::<serde::de::IgnoredAny>(s)?;
                Cell::Text(s.into())
            }
            "bytes" => Cell::Bytes(STANDARD.decode(string()?)?),
            "date" => {
                let days = v.as_i64().context("expected epoch days")?;
                ensure!((-719162..=2932896).contains(&days), "date out of bounds");
                Cell::Long(days)
            }
            "utc" => Cell::Long(timestamp(string()?)?),
            "uint64" => {
                let s = string()?;
                ensure!(!s.starts_with('-'), "unsigned overflow");
                let n = decimal(s, 20, 0)?;
                ensure!(u64::try_from(n).is_ok(), "unsigned overflow");
                Cell::Decimal(n)
            }
            _ => {
                let DataType::Decimal128(p, s) = self.kind else {
                    bail!("unknown scalar type")
                };
                Cell::Decimal(decimal(string()?, p, s.try_into()?)?)
            }
        })
    }
}

fn cell(array: &dyn Array, i: usize) -> Result<Cell> {
    if array.is_null(i) {
        return Ok(Cell::Null);
    }
    macro_rules! read {
        ($t:ty) => {
            array
                .as_any()
                .downcast_ref::<$t>()
                .context("unexpected physical type")?
                .value(i)
        };
    }
    Ok(match array.data_type() {
        DataType::Int64 => Cell::Long(read!(Int64Array)),
        DataType::Boolean => Cell::Bool(read!(BooleanArray)),
        DataType::Date32 => Cell::Long(read!(Date32Array).into()),
        DataType::Timestamp(_, _) => Cell::Long(read!(TimestampMicrosecondArray)),
        DataType::Utf8 => Cell::Text(read!(StringArray).into()),
        DataType::LargeUtf8 => Cell::Text(read!(LargeStringArray).into()),
        DataType::Binary => Cell::Bytes(read!(BinaryArray).into()),
        DataType::LargeBinary => Cell::Bytes(read!(LargeBinaryArray).into()),
        DataType::Decimal128(_, _) => Cell::Decimal(read!(Decimal128Array)),
        _ => bail!("unsupported physical column"),
    })
}

type Key = Vec<Cell>;
pub type Bounds = (i32, Datum, Datum);
struct Row {
    values: Vec<Cell>,
    rid: Option<i64>,
    seq: Option<i64>,
}
struct Change {
    old: Option<Key>,
    after: Option<Vec<Cell>>,
}

#[derive(Default)]
struct Replacement {
    changed_keys: usize,
    images: BTreeMap<Key, Row>,
}

pub struct Rows {
    schema: Schema,
    cols: Vec<Column>,
    keys: Vec<usize>,
    head_id: i32,
    touched: BTreeSet<Cell>,
    // Full keys, not just the leading column used for manifest pruning.
    owners: BTreeMap<Key, Option<usize>>,
    replacements: HashMap<usize, Replacement>,
    boundaries: BTreeSet<Cell>,
    changes: Vec<Change>,
    live: BTreeMap<Key, Row>,
    recent: Vec<i64>,
}

impl Rows {
    pub fn new(meta: &TableMetadata, events: &[Value]) -> Result<Self> {
        let spec: HashMap<String, String> = serde_json::from_str(
            meta.properties()
                .get("ice1.fields")
                .context("missing fields")?,
        )?;
        let names: Vec<String> =
            serde_json::from_str(meta.properties().get("ice1.keys").context("missing keys")?)?;
        let schema = schema_to_arrow_schema(meta.current_schema())?;
        let keys = names
            .iter()
            .map(|k| schema.index_of(k))
            .collect::<Result<Vec<_>, _>>()?;
        let head = *keys.first().context("empty key")?;
        let head_id = meta.current_schema().as_struct().fields()[head].id;
        let cols = schema
            .fields()
            .iter()
            .map(|f| {
                Ok(Column {
                    name: f.name().clone(),
                    spec: spec.get(f.name()).context("unknown field")?.clone(),
                    kind: f.data_type().clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(cols.len() == spec.len(), "inconsistent schema");
        let mut result = Self {
            schema,
            cols,
            keys,
            head_id,
            touched: BTreeSet::new(),
            owners: BTreeMap::new(),
            replacements: HashMap::new(),
            boundaries: BTreeSet::new(),
            changes: Vec::new(),
            live: BTreeMap::new(),
            recent: Vec::new(),
        };
        for event in events {
            result.prepare(event)?;
        }
        Ok(result)
    }

    fn key(&self, values: &[Cell]) -> Result<Key> {
        self.keys
            .iter()
            .map(|&i| {
                ensure!(values[i] != Cell::Null, "null primary key");
                Ok(values[i].clone())
            })
            .collect()
    }

    fn prepare(&mut self, event: &Value) -> Result<()> {
        let op = event["op"].as_str().context("missing operation")?;
        let after = &event["after"];
        let old = match op {
            "u" | "d" => {
                let before = if op == "u" && event["before"].is_null() {
                    after
                } else {
                    &event["before"]
                };
                let key = self
                    .keys
                    .iter()
                    .map(|&i| {
                        let col = &self.cols[i];
                        let v = col.parse(&before[&col.name])?;
                        ensure!(v != Cell::Null, "missing prior key");
                        Ok(v)
                    })
                    .collect::<Result<Key>>()?;
                self.touched.insert(key[0].clone());
                self.owners.insert(key.clone(), None);
                Some(key)
            }
            "r" | "c" => None,
            _ => bail!("invalid operation"),
        };
        let after = if op == "d" {
            ensure!(after.is_null(), "delete with after image");
            None
        } else {
            let image = after.as_object().context("missing after image")?;
            ensure!(image.len() == self.cols.len(), "schema drift");
            let values = self
                .cols
                .iter()
                .map(|c| c.parse(image.get(&c.name).context("missing field")?))
                .collect::<Result<Vec<_>>>()?;
            let key = self.key(&values)?;
            self.touched.insert(key[0].clone());
            self.owners.insert(key, None);
            Some(values)
        };
        self.changes.push(Change { old, after });
        Ok(())
    }

    fn file_range(&self, file: &DataFile) -> Option<(Cell, Cell)> {
        let lo = file.lower_bounds().get(&self.head_id)?;
        let hi = file.upper_bounds().get(&self.head_id)?;
        use iceberg::spec::PrimitiveLiteral;
        let head_spec = self.cols[self.keys[0]].spec.as_str();
        Some(match (head_spec, lo.literal(), hi.literal()) {
            ("int", PrimitiveLiteral::Long(a), PrimitiveLiteral::Long(b)) => {
                (Cell::Long(*a), Cell::Long(*b))
            }
            ("text" | "json", PrimitiveLiteral::String(a), PrimitiveLiteral::String(b)) => {
                (Cell::Text(a.clone()), Cell::Text(b.clone()))
            }
            _ => return None,
        })
    }

    pub fn needs_file(&mut self, file: &DataFile) -> bool {
        if self.touched.is_empty() {
            return false;
        }
        let Some((a, b)) = self.file_range(file) else {
            return true;
        };
        // Split new keys at existing range edges, including untouched files.
        self.boundaries.insert(a.clone());
        self.boundaries.insert(b.clone());
        a > b || self.touched.range(a..=b).next().is_some()
    }

    pub fn supports_sizing(&self) -> bool {
        self.keys.len() == 1 && matches!(self.cols[self.keys[0]].spec.as_str(), "int" | "text")
    }

    // Check the complete layout, including manifests we would otherwise reuse.
    // Never bridge a live range, an insertion in a gap, or ambiguous legacy bounds.
    pub fn cold_pair<'a>(
        &self,
        files: impl Iterator<Item = (&'a DataFile, i64)>,
        next: i64,
    ) -> Option<[String; 2]> {
        let mut ranges = Vec::new();
        for (file, seq) in files {
            let (lo, hi) = self.file_range(file)?;
            if lo > hi {
                return None;
            }
            ranges.push((lo, hi, file, seq));
        }
        ranges.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        if ranges.windows(2).any(|w| w[0].1 >= w[1].0) {
            return None;
        }
        ranges.windows(2).find_map(|w| {
            let (lo, _, left, a) = &w[0];
            let (_, hi, right, b) = &w[1];
            (*a <= next - 32
                && *b <= next - 32
                && left.record_count().checked_add(right.record_count())? <= 8192
                && left
                    .file_size_in_bytes()
                    .checked_add(right.file_size_in_bytes())?
                    <= 8 * 1024 * 1024
                && self.touched.range(lo..=hi).next().is_none())
            .then(|| [left.file_path().into(), right.file_path().into()])
        })
    }

    pub fn empty_file(&self) -> Self {
        Self {
            schema: self.schema.clone(),
            cols: self.cols.clone(),
            keys: self.keys.clone(),
            head_id: self.head_id,
            touched: BTreeSet::new(),
            owners: BTreeMap::new(),
            replacements: HashMap::new(),
            boundaries: BTreeSet::new(),
            changes: Vec::new(),
            live: BTreeMap::new(),
            recent: Vec::new(),
        }
    }

    // Budget retained windows by decoded capacity, not compressed file size.
    pub fn decoded_bytes(&self) -> usize {
        fn cells(values: &Vec<Cell>) -> usize {
            values.capacity() * size_of::<Cell>()
                + values
                    .iter()
                    .map(|cell| match cell {
                        Cell::Text(s) => s.capacity(),
                        Cell::Bytes(b) => b.capacity(),
                        _ => 0,
                    })
                    .sum::<usize>()
        }
        self.live
            .iter()
            .map(|(key, row)| {
                // Allow slack for partially filled B-tree nodes.
                2 * size_of::<(Key, Row)>() + cells(key) + cells(&row.values)
            })
            .sum()
    }

    // Retain only the preimages needed by the ordered transaction simulation.
    pub fn extract(&mut self, index: usize, file: &mut Self) -> Result<()> {
        // Give gap inserts a home without widening the existing file. An
        // exact match below wins even for legacy overlapping ranges.
        if let (Some((lo, _)), Some((hi, _))) =
            (file.live.first_key_value(), file.live.last_key_value())
        {
            for (_, owner) in self.owners.range_mut(lo.clone()..=hi.clone()) {
                owner.get_or_insert(index);
            }
        }
        for (key, row) in file.live.extract_if(.., |key, _| {
            if let Some(owner) = self.owners.get_mut(key) {
                *owner = Some(index);
                true
            } else {
                false
            }
        }) {
            ensure!(self.live.insert(key, row).is_none(), "duplicate stored key");
        }
        Ok(())
    }

    pub fn replace(&mut self, index: usize, file: &mut Self) -> usize {
        file.live.retain(|key, _| !self.owners.contains_key(key));
        let mut changes = self.replacements.remove(&index).unwrap_or_default();
        file.live.append(&mut changes.images);
        changes.changed_keys
    }

    pub fn inserts(&self) -> Result<Vec<(RecordBatch, Option<Bounds>)>> {
        let entries: Vec<_> = self.live.iter().collect();
        let mut outputs = Vec::new();
        for group in entries.chunk_by(|(left, _), (right, _)| {
            left[0] == right[0] || self.boundaries.range(&left[0]..=&right[0]).next().is_none()
        }) {
            let rows: Vec<_> = group.iter().map(|(_, row)| *row).collect();
            outputs.push((
                self.build_batch(&rows)?,
                self.range_bounds(group[0].0, group[group.len() - 1].0),
            ));
        }
        Ok(outputs)
    }

    pub fn read(&mut self, raw: Bytes, first: u64, seq: i64, count: u64) -> Result<()> {
        ensure!(
            count <= (LIMIT - self.live.len()) as u64,
            "oversized affected files"
        );
        let mut offset = 0u64;
        let reader = ParquetRecordBatchReaderBuilder::try_new(raw)?;
        self.recent = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|fields| fields.iter().find(|kv| kv.key == HEAT))
            .and_then(|kv| kv.value.as_deref())
            .and_then(|value| serde_json::from_str::<Vec<i64>>(value).ok())
            .filter(|v| v.len() <= 2 && v.windows(2).all(|w| w[0] < w[1]))
            .unwrap_or_default();
        for batch in reader.build()? {
            let batch = batch?;
            ensure!(
                offset + batch.num_rows() as u64 <= count,
                "incorrect file count"
            );
            let columns = self
                .cols
                .iter()
                .map(|c| batch.column_by_name(&c.name))
                .collect::<Vec<_>>();
            for i in 0..batch.num_rows() {
                let values = columns
                    .iter()
                    .map(|c| match c {
                        Some(a) => cell(a.as_ref(), i),
                        None => Ok(Cell::Null),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let inherit = |name: &str, default: i64| -> Result<i64> {
                    let Some(a) = batch.column_by_name(name) else {
                        return Ok(default);
                    };
                    match cell(a.as_ref(), i)? {
                        Cell::Null => Ok(default),
                        Cell::Long(n) => Ok(n),
                        _ => bail!("invalid lineage"),
                    }
                };
                let rid = inherit(
                    RID,
                    i64::try_from(first.checked_add(offset).context("row ID overflow")?)?,
                )?;
                let row_seq = inherit(SEQ, seq)?;
                let k = self.key(&values)?;
                ensure!(
                    self.live
                        .insert(
                            k,
                            Row {
                                values,
                                rid: Some(rid),
                                seq: Some(row_seq)
                            }
                        )
                        .is_none(),
                    "duplicate stored key"
                );
                offset += 1;
            }
        }
        ensure!(offset == count, "incorrect record count");
        Ok(())
    }

    pub fn apply(&mut self) -> Result<()> {
        for change in std::mem::take(&mut self.changes) {
            let rid = match change.old {
                None => None,
                Some(k) => self.live.remove(&k).context("missing prior row")?.rid,
            };
            if let Some(values) = change.after {
                let key = self.key(&values)?;
                ensure!(
                    self.live
                        .insert(
                            key,
                            Row {
                                values,
                                rid,
                                seq: None
                            }
                        )
                        .is_none(),
                    "duplicate key"
                );
                ensure!(self.live.len() <= LIMIT, "affected range too large");
            }
        }
        // Route only final images, after validating every intermediate change.
        for (key, owner) in &self.owners {
            if let Some(index) = owner {
                let changes = self.replacements.entry(*index).or_default();
                changes.changed_keys += 1;
                if let Some((key, row)) = self.live.remove_entry(key) {
                    changes.images.insert(key, row);
                }
            }
        }
        Ok(())
    }

    // Heat is advisory only. Reset it after a split, dense update or compaction.
    pub fn sizing(
        &mut self,
        next: i64,
        compressed_bytes: u64,
        changed_keys: usize,
    ) -> (usize, Option<String>) {
        let n = self.live.len();
        if n < 128
            || (n <= 512 && compressed_bytes <= 8 * 1024 * 1024)
            || changed_keys == 0
            || changed_keys > n / 4
        {
            return (LIMIT, None);
        }
        self.recent.retain(|&seq| seq > next - 5 && seq < next);
        if self.recent.len() == 2 {
            return (n.div_ceil(2).min(LIMIT), None);
        }
        self.recent.push(next);
        (LIMIT, Some(serde_json::json!(self.recent).to_string()))
    }

    fn range_bounds(&self, first: &Key, last: &Key) -> Option<Bounds> {
        let head_spec = self.cols[self.keys[0]].spec.as_str();
        let datum = |k: &Key| match (head_spec, &k[0]) {
            ("int", Cell::Long(n)) => Some(Datum::long(*n)),
            ("text" | "json", Cell::Text(s)) => Some(Datum::string(s)),
            _ => None,
        };
        Some((self.head_id, datum(first)?, datum(last)?))
    }

    pub fn batches(&self, max_rows: usize) -> Result<Vec<(RecordBatch, Option<Bounds>)>> {
        if self.live.is_empty() {
            return Ok(vec![]);
        }
        let chunk_size = max_rows.max(1);
        let entries: Vec<(&Key, &Row)> = self.live.iter().collect();
        let mut out = Vec::new();
        for chunk in entries.chunks(chunk_size) {
            let rows: Vec<&Row> = chunk.iter().map(|(_, r)| *r).collect();
            let bounds = self.range_bounds(chunk.first().unwrap().0, chunk.last().unwrap().0);
            out.push((self.build_batch(&rows)?, bounds));
        }
        Ok(out)
    }

    fn build_batch(&self, rows: &[&Row]) -> Result<RecordBatch> {
        let mut fields = self.schema.fields().to_vec();
        let mut arrays: Vec<ArrayRef> = vec![];
        for (i, c) in self.cols.iter().enumerate() {
            macro_rules! col {
                ($variant:ident,$var:ident,$value:expr,$type:ty) => {{
                    let iter = rows.iter().map(|row| match &row.values[i] {
                        Cell::Null => Ok(None),
                        Cell::$variant($var) => Ok(Some($value)),
                        _ => bail!("incompatible column value"),
                    });
                    iter.collect::<Result<$type>>()?
                }};
            }
            let array: ArrayRef = match &c.kind {
                DataType::Int64 => Arc::new(col!(Long, n, *n, Int64Array)),
                DataType::Date32 => Arc::new(col!(Long, n, i32::try_from(*n)?, Date32Array)),
                DataType::Timestamp(_, zone) => Arc::new(
                    col!(Long, n, *n, TimestampMicrosecondArray).with_timezone_opt(zone.clone()),
                ),
                DataType::Boolean => Arc::new(col!(Bool, b, *b, BooleanArray)),
                DataType::Utf8 => Arc::new(col!(Text, s, s.as_str(), StringArray)),
                DataType::LargeBinary => Arc::new(col!(Bytes, b, b.as_slice(), LargeBinaryArray)),
                DataType::Decimal128(p, s) => Arc::new(
                    col!(Decimal, n, *n, Decimal128Array).with_precision_and_scale(*p, *s)?,
                ),
                _ => bail!("unsupported output type"),
            };
            arrays.push(array);
        }
        for (name, id) in [(RID, "2147483540"), (SEQ, "2147483539")] {
            fields.push(Arc::new(
                Field::new(name, DataType::Int64, true)
                    .with_metadata(HashMap::from([("PARQUET:field_id".into(), id.into())])),
            ));
            arrays.push(Arc::new(Int64Array::from_iter(
                rows.iter()
                    .map(|row| if name == RID { row.rid } else { row.seq }),
            )));
        }
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_decimal_contract() {
        assert_eq!(decimal("-0001.20", 5, 3).unwrap(), -1200);
        assert_eq!(decimal("0.0001", 4, 4).unwrap(), 1);
        assert_eq!(
            decimal("99999999999999999999999999999999999999", 38, 0).unwrap(),
            10_i128.pow(38) - 1
        );
        for invalid in [
            "1e2", "-", "123.456", "1234", ".1", "5.", "+2", " 2", "1.2.3",
        ] {
            assert!(decimal(invalid, 5, 2).is_err());
        }
    }

    #[test]
    fn timestamp_requires_zone_and_exact_microseconds() {
        assert_eq!(timestamp("1970-01-01T00:30:00.000001+00:30").unwrap(), 1);
        assert_eq!(timestamp("1969-12-31T23:59:59.999999Z").unwrap(), -1);
        for invalid in [
            "1970-01-01T00:00:00",
            "2026-02-30T01:10:10Z",
            "1970-01-01T00:00:00.1234567Z",
            "2024-01-01T00:00:60Z",
        ] {
            assert!(timestamp(invalid).is_err());
        }
    }

    #[test]
    fn uint64_rejects_negative_zero() {
        let col = Column {
            name: "id".into(),
            spec: "uint64".into(),
            kind: DataType::Decimal128(20, 0),
        };
        assert!(col.parse(&serde_json::json!("-0")).is_err());
        assert!(col.parse(&serde_json::json!("-1")).is_err());
        assert_eq!(
            col.parse(&serde_json::json!("0")).unwrap(),
            Cell::Decimal(0)
        );
    }
}
