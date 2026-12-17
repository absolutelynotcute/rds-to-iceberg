//! Checksums for immutable, locally published Iceberg files. Never establish a
//! baseline from existing files during verification or a catalog upgrade.
use anyhow::{Context, Result, ensure};
use iceberg::table::Table;
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::{collections::HashSet, path::Path};
use tokio::io::AsyncReadExt;

pub struct Fingerprint {
    pub path: String,
    pub bytes: i64,
    pub digest: Vec<u8>,
}

fn local(path: &str) -> &str {
    path.strip_prefix("file://").unwrap_or(path)
}

pub async fn fingerprint(path: &str) -> Result<Fingerprint> {
    let mut file = tokio::fs::File::open(local(path))
        .await
        .with_context(|| format!("opening {path}"))?;
    let mut buffer = vec![0u8; 128 * 1024];
    let mut hasher = Sha256::new();
    let mut bytes = 0i64;
    loop {
        let n = file.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        bytes += n as i64;
    }
    ensure!(bytes > 0, "empty Iceberg file: {path}");
    Ok(Fingerprint {
        path: local(path).to_owned(),
        bytes,
        digest: hasher.finalize().to_vec(),
    })
}

pub struct Verifier<'a> {
    db: &'a SqlitePool,
    root: &'a Path,
    verified: HashSet<String>,
    pub bytes: u64,
}

impl<'a> Verifier<'a> {
    pub fn new(db: &'a SqlitePool, root: &'a Path) -> Self {
        Self {
            db,
            root,
            verified: HashSet::new(),
            bytes: 0,
        }
    }
    pub fn count(&self) -> usize {
        self.verified.len()
    }

    // Verify a file before passing its contents to a metadata/manifest parser.
    // Shared manifests appear in many snapshots; only traverse them once.
    pub async fn check(&mut self, location: &str) -> Result<bool> {
        let path = local(location);
        if self.verified.contains(path) {
            return Ok(false);
        }
        let real = tokio::fs::canonicalize(path)
            .await
            .with_context(|| format!("missing file: {path}"))?;
        ensure!(
            real.starts_with(self.root) && real == Path::new(path),
            "file outside warehouse or symbolic link: {path}"
        );
        let expected: Option<(i64, Vec<u8>)> =
            sqlx::query_as("SELECT bytes,sha256 FROM ice1_checksums WHERE path=?")
                .bind(path)
                .fetch_optional(self.db)
                .await?;
        let (size, digest) = expected.with_context(|| format!("no trusted checksum for {path}"))?;
        let stat = tokio::fs::metadata(&real).await?;
        ensure!(
            stat.is_file() && stat.len() == u64::try_from(size)?,
            "file size mismatch: {path}"
        );
        let actual = fingerprint(path).await?;
        ensure!(
            actual.bytes == size && actual.digest == digest,
            "SHA-256 mismatch: {path}"
        );
        self.verified.insert(path.to_owned());
        self.bytes += stat.len();
        Ok(true)
    }

    pub async fn history(&mut self, table: &Table) -> Result<()> {
        let meta = table.metadata();
        for previous in meta.metadata_log() {
            self.check(&previous.metadata_file).await?;
        }
        for snapshot in meta.snapshots() {
            self.check(snapshot.manifest_list()).await?;
            let list = table.manifest_list_reader(snapshot).load().await?;
            for file in list.entries() {
                if !self.check(&file.manifest_path).await? {
                    continue;
                }
                let manifest = file.load_manifest(table.file_io()).await?;
                for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
                    self.check(entry.file_path()).await?;
                }
            }
        }
        Ok(())
    }
}
