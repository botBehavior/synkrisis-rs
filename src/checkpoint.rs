use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
};
use tokio::{fs, io::AsyncWriteExt};

pub struct Paths {
    pub part: PathBuf,
    checkpoint: PathBuf,
    next: PathBuf,
    lock: PathBuf,
    parent: PathBuf,
}

#[derive(Serialize, Deserialize)]
pub struct Checkpoint {
    version: u8,
    identity: String,
    length: u64,
    piece_bytes: u64,
    pub complete: Vec<bool>,
}

impl Paths {
    pub fn new(destination: &Path) -> Result<Self> {
        let name = destination
            .file_name()
            .context("destination requires a file name")?;
        let name_lower = name.to_string_lossy().to_ascii_lowercase();
        ensure!(
            ![
                ".synkrisis-part",
                ".synkrisis-state",
                ".synkrisis-next",
                ".synkrisis-lock"
            ]
            .iter()
            .any(|suffix| name_lower.ends_with(suffix)),
            "destination conflicts with a transfer sidecar"
        );
        let parent = destination
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let sidecar = |suffix: &str| {
            let mut side = name.to_os_string();
            side.push(suffix);
            parent.join(side)
        };
        Ok(Self {
            part: sidecar(".synkrisis-part"),
            checkpoint: sidecar(".synkrisis-state"),
            next: sidecar(".synkrisis-next"),
            lock: sidecar(".synkrisis-lock"),
            parent: parent.to_owned(),
        })
    }

    /// Take the destination's exclusive lock. The lock file is removed when the returned
    /// guard drops, so a finished transfer leaves nothing behind. Because a holder unlinks
    /// the file before releasing it, a new holder only counts once the file it locked is
    /// still the one at the path; otherwise it locked an orphan and tries again.
    pub fn lock(&self) -> Result<Lock> {
        for _ in 0..8 {
            validate_file(&self.lock)?;
            let file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&self.lock)?;
            FileExt::try_lock_exclusive(&file).context("destination is in use")?;
            if !still_linked(&file, &self.lock)? {
                continue;
            }
            for path in [&self.part, &self.checkpoint, &self.next] {
                validate_file(path)?;
            }
            return Ok(Lock {
                _file: file,
                path: self.lock.clone(),
            });
        }
        anyhow::bail!("destination lock keeps changing hands")
    }

    pub async fn ensure_space(&self, length: u64, retain_staging: bool) -> Result<()> {
        let parent = self.parent.clone();
        let part = self.part.clone();
        tokio::task::spawn_blocking(move || {
            let available = fs2::available_space(parent).context("query destination free space")?;
            let staged = match std::fs::metadata(part) {
                Ok(metadata) => already_allocated(&metadata, retain_staging),
                Err(error) if error.kind() == ErrorKind::NotFound => 0,
                Err(error) => return Err(error.into()),
            };
            check_space(length, staged, available)
        })
        .await?
    }

    pub async fn load(
        &self,
        identity: String,
        length: u64,
        piece_bytes: u64,
        count: usize,
    ) -> Result<Checkpoint> {
        let fresh = Checkpoint {
            version: 1,
            identity,
            length,
            piece_bytes,
            complete: vec![false; count],
        };
        let content = match fs::read(&self.checkpoint).await {
            Ok(content) => content,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                self.ensure_space(length, false).await?;
                self.clear().await?;
                return Ok(fresh);
            }
            Err(error) => return Err(error.into()),
        };
        let saved: Checkpoint = serde_json::from_slice(&content).context("invalid checkpoint")?;
        ensure!(
            saved.version == fresh.version,
            "unsupported checkpoint version"
        );
        if saved.identity == fresh.identity
            && saved.length == length
            && saved.piece_bytes == piece_bytes
            && saved.complete.len() == count
        {
            match fs::metadata(&self.part).await {
                Ok(metadata) if metadata.len() == length => {
                    self.ensure_space(length, true).await?;
                    return Ok(saved);
                }
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        self.ensure_space(length, false).await?;
        self.clear().await?;
        Ok(fresh)
    }

    pub async fn save(&self, checkpoint: &Checkpoint) -> Result<()> {
        remove(&self.next).await?;
        let mut file = fs::File::create_new(&self.next).await?;
        file.write_all(&serde_json::to_vec(checkpoint)?).await?;
        file.sync_all().await?;
        drop(file);
        fs::rename(&self.next, &self.checkpoint).await?;
        self.sync_parent().await
    }

    pub async fn forget_checkpoint(&self) -> Result<()> {
        remove(&self.checkpoint).await?;
        remove(&self.next).await?;
        self.sync_parent().await
    }

    pub async fn clear(&self) -> Result<()> {
        self.forget_checkpoint().await?;
        remove(&self.part).await?;
        self.sync_parent().await
    }

    pub async fn publish(&self, destination: &Path) -> Result<()> {
        fs::hard_link(&self.part, destination)
            .await
            .context("publish without replacing an existing destination")?;
        self.sync_parent().await?;
        self.clear().await
    }

    async fn sync_parent(&self) -> Result<()> {
        #[cfg(unix)]
        {
            let parent = self.parent.clone();
            tokio::task::spawn_blocking(move || File::open(parent)?.sync_all()).await??;
        }
        #[cfg(not(unix))]
        let _ = &self.parent;
        Ok(())
    }
}

pub struct Lock {
    _file: File,
    path: PathBuf,
}

impl Drop for Lock {
    fn drop(&mut self) {
        // Unlink while still holding the lock; the handle closes after this.
        #[cfg(unix)]
        let _ = std::fs::remove_file(&self.path);
    }
}

#[cfg(unix)]
fn still_linked(file: &File, path: &Path) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let held = file.metadata()?;
    match std::fs::symlink_metadata(path) {
        Ok(current) => Ok(current.dev() == held.dev() && current.ino() == held.ino()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Windows keeps the lock file (it can't be unlinked while open), so it never changes
/// hands underneath a holder.
#[cfg(not(unix))]
fn still_linked(_file: &File, _path: &Path) -> Result<bool> {
    Ok(true)
}

fn validate_file(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) => ensure!(metadata.file_type().is_file(), "invalid staging path"),
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

#[cfg(unix)]
fn already_allocated(metadata: &std::fs::Metadata, retain: bool) -> u64 {
    use std::os::unix::fs::MetadataExt;
    if retain || metadata.nlink() == 1 {
        metadata.blocks().saturating_mul(512)
    } else {
        0
    }
}

#[cfg(not(unix))]
fn already_allocated(metadata: &std::fs::Metadata, retain: bool) -> u64 {
    // Synkrisis staging on NTFS uses regular, preallocated files. A concurrent
    // quota change or external sparse/compression setting can still cause I/O errors.
    if retain { metadata.len() } else { 0 }
}

fn check_space(length: u64, staged: u64, available: u64) -> Result<()> {
    let required = length.saturating_sub(staged);
    if required > available {
        return Err(std::io::Error::new(
            ErrorKind::StorageFull,
            format!("insufficient destination space: need {required} bytes, available {available}"),
        )
        .into());
    }
    Ok(())
}

async fn remove(path: &Path) -> Result<()> {
    match fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn free_space_check_accounts_for_retained_or_reclaimable_bytes() {
        assert!(check_space(100, 70, 30).is_ok());
        let error = check_space(100, 70, 29).unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            ErrorKind::StorageFull
        );
        assert!(check_space(100, 120, 0).is_ok());
    }
}
