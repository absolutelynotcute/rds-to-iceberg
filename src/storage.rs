//! Linux identity checks complement the directory lock, which follows an inode
//! even after the pathname starts referring to a different warehouse.
use anyhow::{Context, Result, ensure};
use rustix::fs::{AtFlags, CWD, Mode, OFlags, Statx, StatxFlags, open, statx};
use std::{
    fs::File,
    os::fd::{AsFd, OwnedFd},
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

#[derive(PartialEq, Eq)]
struct Identity {
    mount: u64,
    device: (u32, u32),
    inode: u64,
}

impl Identity {
    fn flags() -> StatxFlags {
        StatxFlags::MNT_ID | StatxFlags::INO
    }

    fn from_stat(s: Statx) -> Result<Self> {
        ensure!(
            StatxFlags::from_bits_retain(s.stx_mask).contains(Self::flags()),
            "filesystem did not report mount and inode IDs"
        );
        Ok(Self {
            mount: s.stx_mnt_id,
            device: (s.stx_dev_major, s.stx_dev_minor),
            inode: s.stx_ino,
        })
    }

    fn at(path: &Path) -> Result<Self> {
        Self::from_stat(
            statx(CWD, path, AtFlags::SYMLINK_NOFOLLOW, Self::flags())
                .with_context(|| format!("checking storage path {}", path.display()))?,
        )
    }

    fn handle(fd: impl AsFd) -> Result<Self> {
        Self::from_stat(statx(fd, "", AtFlags::EMPTY_PATH, Self::flags())?)
    }
}

// Check the mount before create_dir_all can populate an unmounted directory.
pub fn require_mount(mount: &Path, warehouse: &Path) -> Result<u64> {
    ensure!(
        mount.is_absolute() && mount.is_dir() && mount.canonicalize()? == mount,
        "required mount must be an existing canonical absolute directory"
    );
    let id = Identity::at(mount)?.mount;
    if let Some(parent) = mount.parent() {
        ensure!(
            Identity::at(parent)?.mount != id,
            "required mount is not mounted: {}",
            mount.display()
        );
    }
    let relative = warehouse
        .strip_prefix(mount)
        .context("warehouse must be an absolute path on the required mount")?;
    ensure!(
        relative
            .components()
            .all(|c| matches!(c, Component::Normal(_))),
        "unsafe warehouse path on required mount"
    );
    let mut current = mount.to_path_buf();
    for part in relative.components() {
        current.push(part);
        match current.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
            result => ensure!(
                result?.is_dir() && Identity::at(&current)?.mount == id,
                "warehouse path crosses a link or another mount: {}",
                current.display()
            ),
        }
    }
    Ok(id)
}

pub struct Guard {
    root: PathBuf,
    directory: Identity,
    catalog: Identity,
    // Pin the catalog inode without opening a second SQLite data handle.
    _catalog_fd: OwnedFd,
    failed: AtomicBool,
}

impl Guard {
    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn pin(root: &Path, lock: &File, required: Option<u64>, initialize: bool) -> Result<Self> {
        let directory = Identity::handle(lock)?;
        ensure!(
            required.is_none_or(|id| id == directory.mount) && Identity::at(root)? == directory,
            "warehouse directory or required mount changed during startup"
        );
        let path = root.join("catalog.db");
        if initialize {
            File::create_new(&path)?;
        }
        let fd = open(
            &path,
            OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let catalog = Identity::handle(&fd)?;
        ensure!(
            catalog.mount == directory.mount && path.symlink_metadata()?.is_file(),
            "catalog must be a regular file on the warehouse mount"
        );
        let guard = Self {
            root: root.to_owned(),
            directory,
            catalog,
            _catalog_fd: fd,
            failed: AtomicBool::new(false),
        };
        guard.check()?;
        Ok(guard)
    }

    pub fn check(&self) -> Result<()> {
        ensure!(
            !self.failed.load(Ordering::Relaxed),
            "warehouse identity check previously failed; verify storage and restart"
        );
        let result = self.compare();
        if result.is_err() {
            self.failed.store(true, Ordering::Relaxed);
        }
        result.context(
            "warehouse storage unavailable or replaced; stop and verify storage before restarting",
        )
    }

    fn compare(&self) -> Result<()> {
        ensure!(
            Identity::at(&self.root)? == self.directory,
            "warehouse directory changed"
        );
        ensure!(
            Identity::at(&self.root.join("catalog.db"))? == self.catalog,
            "catalog.db changed"
        );
        Ok(())
    }
}
