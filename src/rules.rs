//! Match a source using exactly the identity used for destination routing.
use crate::event::destination;
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub struct Rules {
    pub source_checkpoints: bool,
    pub debezium_stream: Option<String>,
    defaults: Vec<String>,
    exclude_unlisted: bool,
    keep_deletes: BTreeSet<String>,
    // None means excluded; Some([]) is explicit append-only history.
    tables: BTreeMap<String, Option<Vec<String>>>,
    columns: BTreeMap<String, Columns>,
}

pub struct Columns {
    include: Option<BTreeSet<String>>,
    exclude: BTreeSet<String>,
    rename: BTreeMap<String, String>,
    targets: BTreeSet<String>,
}

impl Columns {
    fn parse(value: &Value, keys: &mut [String]) -> Result<Self> {
        let fields = value.as_object().context("expected columns object")?;
        ensure!(
            !fields.is_empty()
                && fields
                    .keys()
                    .all(|k| matches!(k.as_str(), "include" | "exclude" | "rename")),
            "empty or unknown columns option"
        );
        ensure!(
            !(fields.contains_key("include") && fields.contains_key("exclude")),
            "choose columns.include or columns.exclude, not both"
        );
        let list = |field: &str| -> Result<BTreeSet<String>> {
            let names: Vec<String> = serde_json::from_value(value[field].clone())?;
            ensure!(!names.is_empty(), "empty columns.{field}");
            validate_keys(&names)?;
            Ok(names.into_iter().collect())
        };
        let include = fields.get("include").map(|_| list("include")).transpose()?;
        let exclude = fields
            .get("exclude")
            .map(|_| list("exclude"))
            .transpose()?
            .unwrap_or_default();
        let rename: BTreeMap<String, String> = match fields.get("rename") {
            Some(v) => {
                ensure!(
                    v.as_object().is_some_and(|m| !m.is_empty()),
                    "expected nonempty columns.rename object"
                );
                serde_json::from_value(v.clone())?
            }
            None => BTreeMap::new(),
        };
        let targets = rename.values().cloned().collect::<BTreeSet<_>>();
        ensure!(targets.len() == rename.len(), "duplicate rename target");
        let policy = Self {
            include,
            exclude,
            rename,
            targets,
        };
        for (from, to) in &policy.rename {
            validate_keys(std::slice::from_ref(from))?;
            validate_keys(std::slice::from_ref(to))?;
            ensure!(
                policy.keeps(from) && from != to,
                "invalid rename from {from}"
            );
        }
        if let Some(names) = &policy.include {
            for name in names {
                policy.output(name)?;
            }
        }
        for key in keys {
            ensure!(policy.keeps(key), "cannot filter key column {key}");
            *key = policy.output(key)?.to_owned();
        }
        Ok(policy)
    }

    fn keeps(&self, name: &str) -> bool {
        self.include
            .as_ref()
            .is_none_or(|names| names.contains(name))
            && !self.exclude.contains(name)
    }

    // Reserve targets even if their mapped source is absent in this image.
    fn output<'a>(&'a self, name: &'a str) -> Result<&'a str> {
        if let Some(target) = self.rename.get(name) {
            return Ok(target);
        }
        ensure!(
            !self.targets.contains(name),
            "column conflicts with rename target: {name}"
        );
        Ok(name)
    }

    pub fn project(&self, row: &mut Map<String, Value>) -> Result<()> {
        for (name, value) in std::mem::take(row) {
            if self.keeps(&name) {
                row.insert(self.output(&name)?.to_owned(), value);
            }
        }
        Ok(())
    }
}

fn validate_keys(keys: &[String]) -> Result<()> {
    for (i, key) in keys.iter().enumerate() {
        ensure!(
            !key.is_empty()
                && !key.contains(',')
                && !key.starts_with("__")
                && key.trim() == key
                && !keys[..i].contains(key),
            "invalid or duplicate key column: {key}"
        );
    }
    Ok(())
}

impl Rules {
    pub fn new(defaults: Vec<String>, document: Option<Value>) -> Result<Self> {
        validate_keys(&defaults)?;
        let mut rules = Self {
            defaults,
            ..Self::default()
        };
        let Some(doc) = document else {
            return Ok(rules);
        };
        let config = doc.as_object().context("table rules must be an object")?;
        ensure!(
            config
                .keys()
                .all(|k| matches!(k.as_str(), "version" | "default" | "tables")),
            "unknown table rules option"
        );
        ensure!(
            doc["version"].as_u64() == Some(1),
            "expected table rules version 1"
        );
        rules.exclude_unlisted = match doc["default"].as_str() {
            Some("include") => false,
            Some("exclude") => true,
            _ => bail!("expected default include or exclude"),
        };
        let tables = doc["tables"].as_array().context("expected tables array")?;
        ensure!(!tables.is_empty(), "empty table rules");
        for (i, rule) in tables.iter().enumerate() {
            let fields = rule.as_object().context("expected table rule object")?;
            ensure!(
                fields.keys().all(|k| matches!(
                    k.as_str(),
                    "source" | "include" | "key" | "columns" | "keep_deletes"
                )),
                "unknown option in rule {i}"
            );
            let source = rule["source"]
                .as_object()
                .context("expected source object")?;
            ensure!(
                source
                    .keys()
                    .all(|k| matches!(k.as_str(), "name" | "db" | "schema" | "table")),
                "unknown source field in rule {i}"
            );
            let name = destination(&rule["source"])
                .with_context(|| format!("invalid source in rule {i}"))?;
            let include = rule["include"]
                .as_bool()
                .context("expected boolean include")?;
            let mut keys = match fields.get("key") {
                Some(value) => {
                    ensure!(include, "excluded table cannot specify a key");
                    let keys: Vec<String> = serde_json::from_value(value.clone())
                        .context("expected key array of strings")?;
                    validate_keys(&keys)?;
                    Some(keys)
                }
                None => include.then(|| rules.defaults.clone()),
            };
            if let Some(value) = fields.get("keep_deletes") {
                ensure!(
                    keys.as_ref().is_some_and(|k| !k.is_empty()),
                    "keep_deletes requires an included keyed table"
                );
                if value.as_bool().context("keep_deletes must be boolean")? {
                    rules.keep_deletes.insert(name.clone());
                }
            }
            if let Some(value) = fields.get("columns") {
                let keys = keys
                    .as_mut()
                    .context("excluded table cannot specify columns")?;
                let columns = Columns::parse(value, keys)
                    .with_context(|| format!("invalid columns in rule {i}"))?;
                rules.columns.insert(name.clone(), columns);
            }
            ensure!(
                rules.tables.insert(name.clone(), keys).is_none(),
                "duplicate table rule for {name}"
            );
        }
        ensure!(
            !rules.exclude_unlisted || rules.tables.values().any(Option::is_some),
            "rules exclude every table"
        );
        Ok(rules)
    }

    pub fn keys(&self, name: &str) -> Option<&[String]> {
        match self.tables.get(name) {
            Some(entry) => entry.as_deref(),
            None if self.exclude_unlisted => None,
            None => Some(&self.defaults),
        }
    }

    pub fn keep_deletes(&self, name: &str) -> bool {
        self.keep_deletes.contains(name)
    }

    pub fn columns(&self, name: &str) -> Option<&Columns> {
        self.columns.get(name)
    }

    // Preserve prior hashes for policies without column rules.
    pub fn identity(&self) -> Value {
        let policy = self.table_policy();
        if let Some(stream) = &self.debezium_stream {
            json!({"source_checkpoints":1,"debezium_stream":stream,"policy":policy})
        } else if self.source_checkpoints {
            json!({"source_checkpoints":1,"policy":policy})
        } else {
            policy
        }
    }

    fn table_policy(&self) -> Value {
        if self.tables.is_empty() {
            json!(self.defaults)
        } else {
            let mut policy = json!({"version":1,"defaults":self.defaults,"exclude_unlisted":self.exclude_unlisted,"tables":self.tables});
            if !self.keep_deletes.is_empty() {
                policy["keep_deletes"] = json!(self.keep_deletes);
            }
            for (name, c) in &self.columns {
                policy["columns"][name] =
                    json!({"include":c.include,"exclude":c.exclude,"rename":c.rename});
            }
            policy
        }
    }
}
