use crate::rules::Rules;
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Default, Clone)]
pub struct Groups {
    pub boundary: Option<crate::checkpoint::Boundary>,
    pub terminal: Option<crate::bridge::Terminal>,
    pub records: usize,
    pub tombstones: usize,
    pub rows: BTreeMap<String, Vec<Map<String, Value>>>,
    pub skipped: usize,
    pub skipped_digest: Option<[u8; 32]>,
}

// Escaping underscores too keeps the double-underscore separator unambiguous.
pub(crate) fn destination(source: &Value) -> Result<String> {
    let mut parts = Vec::new();
    for key in ["name", "db", "schema", "table"] {
        let text = match &source[key] {
            Value::String(s) if !s.is_empty() => s.as_str(),
            Value::Null if key != "table" => "",
            _ => bail!("invalid or missing source.{key}"),
        };
        let mut part = String::new();
        for b in text.bytes() {
            if b.is_ascii_alphanumeric() {
                part.push(b as char);
            } else {
                part.push_str(&format!("_{b:02x}"));
            }
        }
        parts.push(part);
    }
    let name = format!("cdc_{}", parts.join("__"));
    ensure!(name.len() <= 240, "source identifier too long");
    Ok(name)
}

pub const UNAVAILABLE: &str = "__debezium_unavailable_value";

pub fn group(input: Value, rules: &Rules, placeholder: &str) -> Result<Groups> {
    let (boundary, input) = if rules.source_checkpoints {
        let (boundary, events) = crate::checkpoint::unpack(input)?;
        (Some(boundary), events)
    } else {
        (None, input)
    };
    group_rows(input, rules, placeholder, boundary)
}

pub fn group_rows(
    input: Value,
    rules: &Rules,
    placeholder: &str,
    boundary: Option<crate::checkpoint::Boundary>,
) -> Result<Groups> {
    let unavailable = |value: &Value| {
        value
            .as_str()
            .is_some_and(|s| s == UNAVAILABLE || s == placeholder)
    };
    let events = match input {
        Value::Array(a) => a,
        v => vec![v],
    };
    let mut groups = Groups {
        records: events.len(),
        boundary,
        ..Groups::default()
    };
    // Bind ordered source receipts to the complete original event sequence,
    // including coordinates and cross-table order lost when grouping.
    let mut filtered = if rules.source_checkpoints {
        let mut hash = Sha256::new();
        serde_json::to_writer(&mut hash, &events)?;
        Some(hash)
    } else {
        None
    };
    for mut event in events {
        let mut schema = Value::Null;
        if let Some(wrapper) = event.as_object_mut().filter(|o| o.contains_key("payload")) {
            ensure!(
                wrapper
                    .keys()
                    .all(|k| matches!(k.as_str(), "schema" | "payload")),
                "ambiguous payload wrapper"
            );
            schema = wrapper.remove("schema").unwrap_or_default();
            event = wrapper.remove("payload").context("missing payload")?;
        }
        if event.is_null() {
            groups.tombstones += 1;
            continue;
        }
        ensure!(event.get("payload").is_none(), "nested payload wrapper");
        let image = match event["op"].as_str() {
            Some("r" | "c") => {
                ensure!(event["before"].is_null(), "unexpected before image");
                "after"
            }
            Some("u") => {
                ensure!(
                    event["before"].is_null() || event["before"].is_object(),
                    "invalid before image"
                );
                "after"
            }
            Some("d") => {
                ensure!(event["after"].is_null(), "unexpected after image on delete");
                "before"
            }
            _ => bail!("missing or unsupported Debezium op"),
        };
        let name = destination(&event["source"])?;
        let keys = rules.keys(&name);
        let columns = rules.columns(&name);
        let keep_deletes = rules.keep_deletes(&name);
        // Bind receipts to the original contents even when projection removes fields.
        if keys.is_none() || columns.is_some() {
            let excluded = filtered.get_or_insert_with(Sha256::new);
            let bytes = serde_json::to_vec(&event)?;
            excluded.update((bytes.len() as u64).to_be_bytes());
            excluded.update(bytes);
        }
        let Some(keys) = keys else {
            groups.skipped += 1;
            continue;
        };
        if let Some(columns) = columns {
            for side in ["before", "after"] {
                if let Some(row) = event.get_mut(side).and_then(Value::as_object_mut) {
                    columns
                        .project(row)
                        .with_context(|| format!("projecting {name} {side}"))?;
                }
            }
        }
        let Value::Object(mut row) = event[image].take() else {
            bail!("expected object in {image}");
        };
        // Validate after projection so intentionally excluded columns can be absent.
        if !keys.is_empty()
            && (image == "after" || keep_deletes)
            && !schema.is_null()
            && schema != serde_json::json!({})
        {
            let fields = schema["fields"]
                .as_array()
                .context("invalid Connect envelope fields")?;
            let mut declared_images = fields.iter().filter(|f| f["field"] == image);
            let declared = declared_images
                .next()
                .context("missing Connect image schema")?;
            ensure!(
                declared_images.next().is_none(),
                "duplicate Connect image schema"
            );
            let mut expected = Map::new();
            for field in declared["fields"]
                .as_array()
                .context("invalid Connect image fields")?
            {
                let column = field["field"]
                    .as_str()
                    .context("missing Connect field name")?;
                ensure!(
                    !column.is_empty() && expected.insert(column.to_owned(), Value::Null).is_none(),
                    "invalid or duplicate Connect field"
                );
            }
            if let Some(columns) = columns {
                columns.project(&mut expected)?;
            }
            ensure!(
                expected.keys().eq(row.keys()),
                "projected {image} image disagrees with Connect schema for {name}"
            );
        }
        ensure!(!row.is_empty(), "empty row image");
        // A keyed delete writes only equality columns. Unavailable non-key
        // values in its before image must not participate in type inference.
        if image == "before" && !keys.is_empty() && !keep_deletes {
            row.retain(|column, value| keys.contains(column) || !unavailable(value));
        }
        for (key, value) in &row {
            ensure!(
                !unavailable(value),
                "unavailable value in column {key}; supply a complete row image"
            );
            ensure!(
                !key.is_empty() && !key.starts_with("__"),
                "invalid or reserved column: {key}"
            );
            ensure!(
                !value.is_array() && !value.is_object(),
                "nested column: {key}"
            );
        }
        let ts = event["source"]["ts_ms"].take();
        ensure!(ts.is_i64() || ts.is_null(), "invalid source.ts_ms");
        let rows = groups.rows.entry(name).or_default();
        // A single UPDATE may move the row. Represent that as two ordered
        // mutations before hashing or retain-last, so chains and key reuse
        // have the same semantics as explicit delete/create pairs.
        if !keys.is_empty()
            && event["op"] == "u"
            && let Some(before) = event["before"].as_object()
        {
            for column in before.keys() {
                ensure!(
                    row.contains_key(column),
                    "partial after image: missing column {column}"
                );
            }
            let mut old = Map::new();
            let mut moved = false;
            for key in keys {
                let value = before
                    .get(key)
                    .with_context(|| format!("incomplete old key: {key}"))?;
                ensure!(
                    !unavailable(value) && !value.is_null(),
                    "unavailable or null old key: {key}"
                );
                moved |= row.get(key) != Some(value);
                old.insert(key.clone(), value.clone());
            }
            if moved {
                if keep_deletes {
                    ensure!(
                        before.keys().eq(row.keys()) && before.values().all(|v| !unavailable(v)),
                        "retained key move requires complete available before image"
                    );
                    old = before.clone();
                }
                old.insert("__op".into(), Value::String("d".into()));
                old.insert("__source_ts_ms".into(), ts.clone());
                rows.push(old);
            }
        }
        row.insert("__source_ts_ms".into(), ts);
        row.insert("__op".into(), event["op"].take());
        rows.push(row);
    }
    groups.skipped_digest = filtered.map(|hash| hash.finalize().into());
    Ok(groups)
}
