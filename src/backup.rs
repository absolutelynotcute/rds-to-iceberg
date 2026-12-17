//! Offline full copies. No backup path is ever opened as a live Iceberg catalog.
use crate::inspect::{self, Command};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, DirBuilder, File},
    io::{Read, Write},
    os::unix::fs::DirBuilderExt,
    path::{Component, Path, PathBuf},
};
use uuid::Uuid;

const RESTORING: &str = ".ice1-restore-incomplete";

pub fn require_complete(root: &Path) -> Result<()> {
    match root.join(RESTORING).symlink_metadata() {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).context("checking restore marker"),
        Ok(_) => anyhow::bail!(
            "incomplete restore; preserve the directory and retry from a verified backup at the absent original path"
        ),
    }
}

fn destination(path: &Path) -> Result<PathBuf> {
    let name = path.file_name().context("expected new directory name")?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    Ok(parent.canonicalize()?.join(name))
}

fn sync(dir: &Path) -> Result<()> {
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn collect(root: &Path, dir: &Path, paths: &mut BTreeSet<PathBuf>) -> Result<()> {
    for item in dir.read_dir()? {
        let item = item?;
        let path = item.path();
        let ty = item.file_type()?;
        ensure!(
            ty.is_dir() || ty.is_file(),
            "link or special file in warehouse: {}",
            path.display()
        );
        let rel = path.strip_prefix(root)?;
        ensure!(rel.to_str().is_some(), "non-UTF-8 warehouse path");
        ensure!(
            !matches!(
                rel.to_str(),
                Some("catalog.db-wal" | "catalog.db-shm" | "catalog.db-journal")
            ),
            "SQLite sidecar present; stop all clients and recover SQLite before backup"
        );
        paths.insert(rel.to_owned());
        if ty.is_dir() {
            collect(root, &path, paths)?;
        }
    }
    Ok(())
}

fn digest(path: &Path) -> Result<Value> {
    ensure!(
        path.symlink_metadata()?.is_file(),
        "not a regular file: {}",
        path.display()
    );
    let mut input = File::open(path)?;
    let mut hash = Sha256::new();
    let mut buffer = vec![0; 128 * 1024];
    let mut size = 0u64;
    loop {
        let n = input.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
        size += n as u64;
    }
    Ok(json!({"bytes":size,"sha256":format!("{:x}",hash.finalize())}))
}

fn copy_checked(from: &Path, to: &Path, expected: &Value) -> Result<()> {
    let mut output = File::create_new(to)?;
    std::io::copy(&mut File::open(from)?, &mut output)?;
    output.sync_all()?;
    ensure!(
        digest(to)? == *expected,
        "copy checksum mismatch: {}",
        to.display()
    );
    Ok(())
}

async fn verify(root: &Path, expected: Option<Uuid>) -> Result<Value> {
    let db = inspect::readonly(root).await?;
    let result = inspect::report(&db, root, expected, &Command::Verify).await?;
    db.close().await;
    Ok(result)
}

pub async fn create(root: &Path, dest: &Path, expected: Option<Uuid>) -> Result<Value> {
    require_complete(root)?;
    let dest = destination(dest)?;
    ensure!(!dest.starts_with(root), "backup must be outside warehouse");
    let mut paths = BTreeSet::new();
    collect(root, root, &mut paths)?;
    ensure!(root.join("catalog.db").is_file(), "missing catalog.db");
    let verified = verify(root, expected).await?;
    DirBuilder::new()
        .mode(0o700)
        .create(&dest)
        .context("backup requires a new directory")?;
    let mut entries = Vec::new();
    for (i, path) in paths.iter().enumerate() {
        let from = root.join(path);
        let file = if from.is_dir() {
            Value::Null
        } else {
            let info = digest(&from)?;
            copy_checked(&from, &dest.join(i.to_string()), &info)?;
            #[cfg(test)]
            crate::tests::crash_point("backup_object");
            info
        };
        entries.push(json!({"path":path,"file":file}));
    }
    sync(&dest)?;
    let manifest = serde_json::to_vec(
        &json!({"version":1,"root":root,"verification":verified,"entries":entries}),
    )?;
    let mut output = File::create_new(dest.join("manifest.json"))?;
    #[cfg(test)]
    crate::tests::limit_file("backup_manifest")?;
    output.write_all(&manifest)?;
    output.sync_all()?;
    sync(&dest)?;
    sync(dest.parent().unwrap())?;
    let sha = format!("{:x}", Sha256::digest(&manifest));
    validate(&dest, &sha, expected, None).await
}

pub async fn validate(
    dir: &Path,
    sha: &str,
    expected: Option<Uuid>,
    target: Option<&Path>,
) -> Result<Value> {
    ensure!(
        dir.symlink_metadata()?.is_dir(),
        "expected backup directory, not a link"
    );
    let manifest = dir.join("manifest.json");
    ensure!(
        manifest.symlink_metadata()?.is_file(),
        "expected regular backup manifest"
    );
    let bytes = fs::read(manifest)?;
    ensure!(
        format!("{:x}", Sha256::digest(&bytes)) == sha,
        "backup manifest SHA-256 mismatch"
    );
    let doc = crate::input::parse(&bytes)?;
    ensure!(doc["version"] == 1, "unknown backup version");
    let source = Path::new(doc["root"].as_str().context("missing backup root")?);
    let report = &doc["verification"];
    let id = Uuid::parse_str(
        report["checkpoint"]["warehouse_id"]
            .as_str()
            .context("missing backup identity")?,
    )?;
    ensure!(
        expected.is_none_or(|wanted| wanted == id),
        "backup warehouse identity mismatch"
    );
    let entries = doc["entries"]
        .as_array()
        .context("missing backup entries")?;
    let mut paths = BTreeSet::new();
    let mut files = Vec::new();
    let mut dirs = Vec::new();
    for (i, entry) in entries.iter().enumerate() {
        let rel = Path::new(entry["path"].as_str().context("missing backup path")?);
        ensure!(
            rel.file_name().is_some()
                && !rel.starts_with(RESTORING)
                && rel.components().all(|c| matches!(c, Component::Normal(_)))
                && paths.insert(rel),
            "unsafe or duplicate backup path"
        );
        let info = entry
            .get("file")
            .context("missing backup file information")?;
        if info.is_null() {
            dirs.push(rel);
            continue;
        }
        let object = dir.join(i.to_string());
        ensure!(
            digest(&object).with_context(|| format!("checking backup object {i}"))? == *info,
            "backup checksum mismatch for {}",
            rel.display()
        );
        files.push((rel, object, info));
    }
    ensure!(
        dir.read_dir()?.collect::<std::io::Result<Vec<_>>>()?.len() == files.len() + 1,
        "unexpected backup objects"
    );
    let catalog = Path::new("catalog.db");
    ensure!(
        files.iter().any(|(p, _, _)| *p == catalog),
        "backup missing catalog.db"
    );
    if let Some(target) = target {
        let root = destination(target)?;
        ensure!(
            root == source,
            "restore requires original absolute path: {}",
            source.display()
        );
        DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .context("restore requires an absent warehouse")?;
        let lock = File::open(&root)?;
        lock.try_lock()?;
        // The catalog must be visible at its final absolute path for validation.
        // Keep other writers out even if this process dies after linking it.
        let marker = root.join(RESTORING);
        File::create_new(&marker)?.sync_all()?;
        sync(&root)?;
        sync(root.parent().unwrap())?;
        for path in &dirs {
            fs::create_dir(root.join(path))?;
        }
        // The original catalog is never visible until all data and directory entries are durable.
        let mut staged = None;
        for (rel, object, info) in &files {
            if *rel == catalog {
                staged = Some((object, info));
                continue;
            }
            copy_checked(object, &root.join(rel), info)?;
            #[cfg(test)]
            crate::tests::crash_point("restore_object");
        }
        for path in dirs.iter().rev() {
            sync(&root.join(path))?;
        }
        sync(&root)?;
        let (object, info) = staged.context("missing catalog")?;
        let tmp = root.join(format!(".restore-{}", Uuid::new_v4()));
        copy_checked(object, &tmp, info)?;
        #[cfg(test)]
        crate::tests::crash_point("restore_staged");
        fs::hard_link(&tmp, root.join(catalog))?;
        #[cfg(test)]
        crate::tests::crash_point("restore_linked");
        fs::remove_file(tmp)?;
        sync(&root)?;
        sync(root.parent().unwrap())?;
        ensure!(
            verify(&root, Some(id)).await? == *report,
            "restored verification differs from backup"
        );
        #[cfg(test)]
        crate::tests::crash_point("restore_verified");
        fs::remove_file(marker)?;
        sync(&root)?;
        #[cfg(test)]
        crate::tests::crash_point("restore_complete");
    }
    Ok(
        json!({"sha256":sha,"warehouse":source,"files":files.len(),"verification":report,"restored":target.is_some()}),
    )
}
