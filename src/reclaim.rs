//! Offline, single-table cleanup for exclusive ice1 prefixes.
use super::{Catalog, Store};
use anyhow::{Context, Result, ensure};
use iceberg::{
    io::FileIO,
    spec::{FormatVersion, ManifestList, TableMetadata},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    time::{SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

#[derive(Deserialize)]
pub struct Cleanup {
    table: [String; 2],
    head: String,
    generation: String,
    owner: String,
    apply: Option<String>,
}

fn owned(relative: &str) -> bool {
    let Some((dir, file)) = relative.split_once('/') else {
        return false;
    };
    let id = match dir {
        "data" => file.strip_suffix(".parquet"),
        "metadata" => file
            .strip_suffix("-list.avro")
            .or_else(|| file.strip_suffix(".avro"))
            .or_else(|| {
                let stem = file.strip_suffix(".metadata.json")?;
                let (n, id) = stem.strip_suffix(".gz").unwrap_or(stem).split_once('-')?;
                (n.len() >= 5 && n.bytes().all(|b| b.is_ascii_digit())).then_some(id)
            }),
        _ => None,
    };
    id.is_some_and(|s| Uuid::parse_str(s).is_ok_and(|u| u.to_string() == s))
}

impl Store {
    async fn read_metadata(&self, path: &str) -> Result<TableMetadata> {
        // History may span codec changes. Decode each object independently.
        let io = FileIO::new_with_memory();
        io.new_output(path)?.write(self.get(path).await?).await?;
        Ok(TableMetadata::read_from(&io, path).await?)
    }

    async fn check_pointer(&self, c: &Cleanup) -> Result<()> {
        let [db, name] = &c.table;
        let head: String = match &self.catalog {
            Catalog::Sql(pool) => {
                sqlx::query_scalar(
                    "SELECT metadata_location FROM iceberg_tables
                WHERE catalog_name='ice1' AND table_namespace=$1 AND table_name=$2",
                )
                .bind(db)
                .bind(name)
                .fetch_one(pool)
                .await?
            }
            Catalog::Glue(client) => client
                .get_table()
                .database_name(db)
                .name(name)
                .send()
                .await?
                .table
                .context("missing table")?
                .parameters
                .and_then(|mut p| p.remove("metadata_location"))
                .context("missing pointer")?,
        };
        ensure!(head == c.head, "catalog changed during maintenance");
        Ok(())
    }

    pub async fn reclaim(&self, c: Cleanup) -> Result<Value> {
        self.check_pointer(&c).await?;
        let head = self.read_metadata(&c.head).await?;
        let root = format!("{}/", head.location());
        ensure!(
            head.properties().get("ice1.owner") == Some(&c.owner)
                && head.properties().get("ice1.generation") == Some(&c.generation),
            "wrong owner or generation"
        );
        ensure!(
            c.head.starts_with(&format!("{root}metadata/"))
                && head.location() != self.warehouse.trim_end_matches('/'),
            "invalid table root"
        );
        let mut keep = HashSet::new();
        let mut lists = HashSet::new();
        // Retain every snapshot in the current metadata and each directly
        // advertised historical metadata file, including pinned branches.
        let mut protect = |path: &str, m: &TableMetadata| -> Result<()> {
            ensure!(
                path.starts_with(&root)
                    && m.uuid() == head.uuid()
                    && m.location() == head.location()
                    && m.format_version() == FormatVersion::V3,
                "foreign history"
            );
            keep.insert(path.to_owned());
            for snap in m.snapshots() {
                lists.insert(snap.manifest_list().to_string());
            }
            Ok(())
        };
        protect(&c.head, &head)?;
        for log in head.metadata_log() {
            let meta = self.read_metadata(&log.metadata_file).await?;
            protect(&log.metadata_file, &meta)?;
        }
        for path in lists {
            ensure!(path.starts_with(&root));
            keep.insert(path.clone());
            let list = self.get(&path).await?;
            for m in ManifestList::parse_with_version(&list, FormatVersion::V3)?.consume_entries() {
                ensure!(m.manifest_path.starts_with(&root));
                if !keep.insert(m.manifest_path.clone()) {
                    continue;
                }
                let io = FileIO::new_with_memory();
                io.new_output(&m.manifest_path)?
                    .write(self.get(&m.manifest_path).await?)
                    .await?;
                let manifest = m.load_manifest(&io).await?;
                for entry in manifest.entries() {
                    keep.insert(entry.file_path().to_owned());
                }
            }
        }
        let cutoff = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64 - 30 * 86400;
        let mut pages = self
            .s3
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(self.key(&root)?)
            .into_paginator()
            .send();
        let mut candidates = Vec::new();
        while let Some(page) = pages.next().await {
            for object in page?.contents() {
                let key = object.key().context("missing key")?;
                let path = format!("s3://{}/{key}", self.bucket);
                if keep.contains(&path)
                    || !owned(path.strip_prefix(&root).context("wrong prefix")?)
                    || object.last_modified().context("missing date")?.secs() >= cutoff
                {
                    continue;
                }
                candidates.push((
                    key.to_owned(),
                    object.e_tag().context("missing etag")?.to_owned(),
                    object.size().context("missing size")?,
                ));
                if candidates.len() == 1000 {
                    break;
                }
            }
            if candidates.len() == 1000 {
                break;
            }
        }
        candidates.sort();
        let token = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&(
                &self.bucket,
                &c.table,
                &c.head,
                &candidates
            ))?)
        );
        let mut deleted = 0;
        if let Some(expected) = &c.apply {
            ensure!(expected == &token, "stale cleanup plan");
            let mut exact = vec![];
            for (key, etag, _) in &candidates {
                let versions = self
                    .s3
                    .list_object_versions()
                    .bucket(&self.bucket)
                    .prefix(key)
                    .send()
                    .await?;
                ensure!(
                    versions.is_truncated() != Some(true)
                        && versions.delete_markers().is_empty()
                        && versions.versions().len() == 1,
                    "ambiguous object history"
                );
                let v = &versions.versions()[0];
                ensure!(
                    v.key() == Some(key)
                        && v.e_tag() == Some(etag)
                        && v.is_latest() == Some(true)
                        && v.last_modified().context("missing date")?.secs() < cutoff,
                    "object changed"
                );
                exact.push((
                    key,
                    etag,
                    v.version_id()
                        .filter(|id| !id.is_empty() && *id != "null")
                        .context("requires versioned objects")?
                        .to_owned(),
                ));
            }
            self.check_pointer(&c).await?;
            for (key, etag, version) in exact {
                self.s3
                    .delete_object()
                    .bucket(&self.bucket)
                    .key(key)
                    .version_id(version)
                    .if_match(etag)
                    .send()
                    .await?;
                deleted += 1;
            }
        } else {
            self.check_pointer(&c).await?;
        }
        Ok(json!({
            "table":c.table,
            "head":c.head,
            "plan":token,
            "bytes":candidates.iter().map(|x|x.2).sum::<i64>(),
            "candidates":candidates,
            "deleted":deleted
        }))
    }
}
