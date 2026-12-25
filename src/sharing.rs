//! Local seed ownership. Only the worker holds the lock. A crashed worker
//! cannot leave a live share, and stop requests are specific to one session.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Share {
    pub hash: String,
    pub directory: PathBuf,
    pub session: String,
    pub ready: bool,
    pub background: bool,
    pub loopback: bool,
    pub uploaded: u64,
}

fn base(state: &Path, hash: &str) -> Result<PathBuf> {
    ensure!(
        hash.len() == 40 && hash.bytes().all(|b| b.is_ascii_hexdigit()),
        "expected a 40-character info hash"
    );
    Ok(state.join("shares").join(hash.to_ascii_lowercase()))
}

pub fn nonce() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(format!("{:032x}", u128::from_ne_bytes(bytes)))
}

pub struct Owner {
    _lock: File,
    path: PathBuf,
    share: Share,
}

impl Owner {
    pub fn open(state: &Path, share: Share) -> Result<Self> {
        let path = base(state, &share.hash)?;
        fs::create_dir_all(path.parent().unwrap())?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_extension("lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock).context("another worker already owns this seed")?;
        let owner = Self {
            _lock: lock,
            path,
            share,
        };
        owner.write()?;
        Ok(owner)
    }
    fn write(&self) -> Result<()> {
        let tmp = self.path.with_extension("tmp");
        fs::write(&tmp, serde_json::to_vec(&self.share)?)?;
        fs::rename(tmp, self.path.with_extension("json"))?;
        Ok(())
    }
    pub fn progress(&mut self, uploaded: u64) -> Result<()> {
        if !self.share.ready || self.share.uploaded != uploaded {
            self.share.ready = true;
            self.share.uploaded = uploaded;
            self.write()?;
        }
        Ok(())
    }
    pub fn stopping(&self) -> bool {
        self.share.stopping_path(&self.path).exists()
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.path.with_extension("json"));
        let _ = fs::remove_file(self.share.stopping_path(&self.path));
    }
}

impl Share {
    fn stopping_path(&self, path: &Path) -> PathBuf {
        path.with_extension(format!("{}.stop", self.session))
    }
    pub fn stop(&self, state: &Path) -> Result<()> {
        let path = base(state, &self.hash)?;
        ensure!(
            self.session.len() == 32 && self.session.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid session"
        );
        ensure!(
            live(state, &self.hash)?.is_some_and(|s| s.session == self.session),
            "seed session ended"
        );
        fs::write(self.stopping_path(&path), b"stop")?;
        Ok(())
    }
}

pub fn live(state: &Path, hash: &str) -> Result<Option<Share>> {
    let path = base(state, hash)?;
    let Some(bytes) = optional_read(&path.with_extension("json"))? else {
        return Ok(None);
    };
    let entry: Share = serde_json::from_slice(&bytes)?;
    ensure!(
        entry.hash.eq_ignore_ascii_case(hash),
        "share record mismatch"
    );
    let file = File::options()
        .read(true)
        .write(true)
        .open(path.with_extension("lock"))?;
    match fs2::FileExt::try_lock_shared(&file) {
        Ok(()) => Ok(None),
        Err(e) if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
            if optional_read(&path.with_extension("json"))?.is_some_and(|b| {
                serde_json::from_slice::<Share>(&b).is_ok_and(|s| s.session == entry.session)
            }) {
                Ok(Some(entry))
            } else {
                Ok(None)
            }
        }
        Err(e) => Err(e.into()),
    }
}

fn optional_read(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

pub fn list(state: &Path) -> Result<Vec<Share>> {
    let mut shares = Vec::new();
    let dir = state.join("shares");
    if !dir.try_exists()? {
        return Ok(shares);
    }
    for file in fs::read_dir(dir)? {
        let path = file?.path();
        if path.extension().is_some_and(|ext| ext == "json")
            && let Some(hash) = path.file_stem().and_then(|s| s.to_str())
            && let Some(share) = live(state, hash)?
        {
            shares.push(share)
        }
    }
    shares.sort_by(|a, b| a.directory.cmp(&b.directory));
    Ok(shares)
}
