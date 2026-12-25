//! One release, every copy of it, and what is proven about each copy.
//!
//! Sources describe the same release in languages that cannot be compared directly: a hub
//! lists SHA-256 and git blob ids, a torrent lists SHA-1 pieces, an index often only states
//! a size. A copy on disk can be hashed every way at once, so it is the witness that joins
//! them. Names and sizes only ever suggest a match. They never prove one.
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
    time::UNIX_EPOCH,
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{hub, index, runs, torrent};

/// Files past this size are always LFS objects on a hub, so they never need a git id.
const GIT_LIMIT: u64 = 64 << 20;
const BLOCK: usize = 16 << 20;
const CELL: u64 = 256 << 10;
const CELLS: u64 = 2048;
const SAMPLE: usize = 16 << 10;

/// What a copy is known to be over one stretch of bytes, against the copy on this machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// Nothing to go on.
    Unknown,
    /// This copy does not have these bytes.
    Missing,
    /// Same length, contents not compared.
    SizeOnly,
    /// A cryptographic hash matches bytes read from disk.
    Proven,
    /// A hash or a length contradicts the copy on disk.
    Differs,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Part {
    pub path: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git: Option<String>,
}

/// What a copy says about its contents.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Body {
    /// A listing with sizes and, usually, digests.
    Listing(Vec<Part>),
    /// A `.torrent` file on this machine.
    Torrent(PathBuf),
    /// A folder on this machine.
    Disk(PathBuf),
    /// An index entry: at most a total size and a torrent identity.
    Entry,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Copy {
    pub source: String,
    pub body: Body,
    #[serde(default)]
    pub size: Option<u64>,
    /// BitTorrent v1 info hash, lowercase.
    #[serde(default)]
    pub torrent: Option<String>,
    #[serde(default)]
    pub seeds: Option<u64>,
    #[serde(default)]
    pub commit: Option<String>,
    #[serde(default)]
    pub link: Option<String>,
    /// When this was learned, in Unix seconds.
    #[serde(default)]
    pub seen: u64,
}

impl Copy {
    fn new(source: impl Into<String>, body: Body) -> Self {
        Self {
            source: source.into(),
            body,
            size: None,
            torrent: None,
            seeds: None,
            commit: None,
            link: None,
            seen: now(),
        }
    }
    pub fn directory(&self) -> Option<&Path> {
        match &self.body {
            Body::Disk(path) => Some(path),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Artifact {
    pub name: String,
    #[serde(default)]
    pub repo: Option<String>,
    pub copies: Vec<Copy>,
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// ---------------------------------------------------------------- torrents

pub struct Torrent {
    pub hash: String,
    pub piece: u64,
    pub pieces: Vec<[u8; 20]>,
    /// In torrent order. `None` is BEP 47 padding: zeros that exist only in the piece stream.
    pub files: Vec<(Option<String>, u64)>,
}

impl Torrent {
    pub fn open(path: &Path) -> Result<Self> {
        let bytes: bytes::Bytes = fs::read(path)
            .with_context(|| format!("read {}", path.display()))?
            .into();
        let parsed = librqbit::torrent_from_bytes(&bytes).context("decode the .torrent file")?;
        let hash = parsed.info_hash.as_string();
        let info = parsed.info.data.validate().context("invalid info dict")?;
        let files = info
            .iter_file_details()
            .map(|file| {
                let name = (!file.attrs().padding).then(|| file.filename.to_string());
                (name, file.len)
            })
            .collect();
        let raw: &[u8] = info.info().pieces.as_ref();
        ensure!(raw.len() % 20 == 0, "truncated piece table");
        Ok(Self {
            hash,
            piece: info.info().piece_length.into(),
            pieces: raw
                .chunks_exact(20)
                .map(|c| c.try_into().unwrap())
                .collect(),
            files,
        })
    }
    pub fn size(&self) -> u64 {
        self.files
            .iter()
            .filter(|(name, _)| name.is_some())
            .map(|(_, size)| size)
            .sum()
    }
}

// ---------------------------------------------------------------- reading a copy

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Read1 {
    pub path: String,
    pub size: u64,
    pub modified: u128,
    pub sha256: String,
    pub git: Option<String>,
    /// Texture for drawing: entropy, mean byte and a sample hash per stretch. Not evidence.
    pub cells: Vec<u32>,
}

/// Everything learned from reading one folder end to end.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Reading {
    pub directory: PathBuf,
    pub when: u64,
    pub files: Vec<Read1>,
    /// Piece results by info hash, in piece order.
    pub torrents: BTreeMap<String, Vec<bool>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnDisk {
    pub path: String,
    pub size: u64,
    pub modified: u128,
}

/// Regular files below `root`, sorted. Symlinks and unfinished downloads are left out.
pub fn walk(root: &Path) -> Result<Vec<OnDisk>> {
    fn visit(root: &Path, at: &Path, out: &mut Vec<OnDisk>) -> Result<()> {
        for entry in fs::read_dir(at).with_context(|| format!("open {}", at.display()))? {
            let entry = entry?;
            let kind = entry.file_type()?;
            let path = entry.path();
            if kind.is_dir() {
                visit(root, &path, out)?;
            } else if kind.is_file() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if ["part", "state", "next", "lock"]
                    .iter()
                    .any(|s| name.ends_with(&format!(".synkrisis-{s}")))
                {
                    continue;
                }
                let meta = entry.metadata()?;
                out.push(OnDisk {
                    path: path
                        .strip_prefix(root)?
                        .to_string_lossy()
                        .replace('\\', "/"),
                    size: meta.len(),
                    modified: modified(&meta)?,
                });
                ensure!(out.len() <= 100_000, "too many files in {}", root.display());
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    visit(root, root, &mut out)?;
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

fn modified(meta: &fs::Metadata) -> Result<u128> {
    Ok(meta
        .modified()?
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos())
}

fn cell(sample: &[u8]) -> u32 {
    let mut counts = [0u32; 256];
    let mut hash = 0x811c_9dc5u32;
    let mut sum = 0u64;
    for &b in sample {
        counts[b as usize] += 1;
        hash = (hash ^ b as u32).wrapping_mul(0x0100_0193);
        sum += b as u64;
    }
    let n = sample.len().max(1) as f32;
    let entropy: f32 = counts
        .iter()
        .filter(|&&c| c > 0)
        .map(|&c| {
            let p = c as f32 / n;
            -p * p.log2()
        })
        .sum();
    let mean = (sum / sample.len().max(1) as u64) as u32;
    ((hash ^ (hash >> 16)) & 0xffff) << 16 | ((entropy / 8. * 255.) as u32) << 8 | mean
}

/// Hashes a byte stream against a torrent's pieces, in torrent order.
struct Pieces<'a> {
    torrent: &'a Torrent,
    hasher: sha1::Sha1,
    filled: u64,
    good: Vec<bool>,
    /// The current piece includes bytes that are not on disk.
    broken: bool,
}

impl<'a> Pieces<'a> {
    fn new(torrent: &'a Torrent) -> Self {
        Self {
            torrent,
            hasher: Default::default(),
            filled: 0,
            good: Vec::with_capacity(torrent.pieces.len()),
            broken: false,
        }
    }
    fn close(&mut self) {
        let digest: [u8; 20] = std::mem::take(&mut self.hasher).finalize().into();
        let ok = !self.broken && self.torrent.pieces.get(self.good.len()) == Some(&digest);
        self.good.push(ok);
        self.filled = 0;
        self.broken = false;
    }
    fn feed(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let take = bytes.len().min((self.torrent.piece - self.filled) as usize);
            self.hasher.update(&bytes[..take]);
            self.filled += take as u64;
            bytes = &bytes[take..];
            if self.filled == self.torrent.piece {
                self.close()
            }
        }
    }
    fn zeros(&mut self, mut n: u64) {
        let zero = [0u8; 4096];
        while n > 0 {
            let take = n.min(4096);
            self.feed(&zero[..take as usize]);
            n -= take;
        }
    }
    fn absent(&mut self, mut n: u64) {
        while n > 0 {
            let take = n.min(self.torrent.piece - self.filled);
            self.broken = true;
            self.filled += take;
            n -= take;
            if self.filled == self.torrent.piece {
                self.close()
            }
        }
    }
    fn finish(mut self) -> Vec<bool> {
        if self.filled > 0 {
            self.close()
        }
        self.good.resize(self.torrent.pieces.len(), false);
        self.good
    }
}

pub struct Watch<'a> {
    pub stop: &'a AtomicBool,
    pub progress: &'a (dyn Fn(u64, u64) + Sync),
}

struct Hashed {
    sha256: String,
    git: Option<String>,
    cells: Vec<u32>,
}

/// One pass over a file, feeding each hash on its own thread while the next block loads.
fn hash_file(
    path: &Path,
    size: u64,
    mut pieces: Option<&mut Pieces>,
    watch: &Watch,
    done: &mut u64,
    total: u64,
) -> Result<Hashed> {
    let mut file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut sha = Sha256::new();
    let mut git = (size <= GIT_LIMIT).then(|| {
        let mut hasher = sha1::Sha1::new();
        hasher.update(format!("blob {size}\0"));
        hasher
    });
    let step = CELL.max(size.div_ceil(CELLS));
    let mut cells = Vec::new();
    let mut now = Vec::with_capacity(BLOCK.min(size as usize + 1));
    let mut next = Vec::with_capacity(BLOCK.min(size as usize + 1));
    let load = |file: &mut File, buffer: &mut Vec<u8>| -> Result<()> {
        buffer.clear();
        file.take(BLOCK as u64).read_to_end(buffer)?;
        Ok(())
    };
    load(&mut file, &mut now)?;
    let mut at = 0u64;
    while !now.is_empty() {
        if watch.stop.load(Ordering::Relaxed) {
            return Err(crate::Cancelled.into());
        }
        std::thread::scope(|scope| -> Result<()> {
            let bytes = &now[..];
            let sha = &mut sha;
            let git = &mut git;
            let one = scope.spawn(move || sha.update(bytes));
            let two = pieces
                .as_deref_mut()
                .map(|p| scope.spawn(move || p.feed(bytes)));
            if let Some(git) = git {
                git.update(bytes)
            }
            let mut start = cells.len() as u64 * step;
            while start < at + bytes.len() as u64 {
                let from = (start - at) as usize;
                cells.push(cell(&bytes[from..bytes.len().min(from + SAMPLE)]));
                start += step;
            }
            let loaded = load(&mut file, &mut next);
            one.join().expect("hash thread");
            if let Some(two) = two {
                two.join().expect("piece thread")
            }
            loaded
        })?;
        at += now.len() as u64;
        *done += now.len() as u64;
        (watch.progress)(*done, total);
        std::mem::swap(&mut now, &mut next);
    }
    ensure!(at == size, "{} changed while it was read", path.display());
    Ok(Hashed {
        sha256: format!("{:x}", sha.finalize()),
        git: git.map(|g| format!("{:x}", g.finalize())),
        cells,
    })
}

impl Reading {
    /// Read every byte below `directory` once per torrent (once if there are none).
    pub fn take(directory: &Path, torrents: &[Torrent], watch: &Watch) -> Result<Self> {
        let before = walk(directory)?;
        ensure!(!before.is_empty(), "{} has no files", directory.display());
        let sizes: HashMap<&str, u64> = before.iter().map(|f| (f.path.as_str(), f.size)).collect();
        let listed: u64 = before.iter().map(|f| f.size).sum();
        let again: u64 = torrents.iter().skip(1).map(Torrent::size).sum();
        let total = listed + again;
        let mut done = 0;
        let mut hashed: HashMap<String, Hashed> = HashMap::new();
        let mut results = BTreeMap::new();
        for torrent in torrents {
            let mut pieces = Pieces::new(torrent);
            for (name, size) in &torrent.files {
                let Some(name) = name else {
                    pieces.zeros(*size);
                    continue;
                };
                if sizes.get(name.as_str()) != Some(size) {
                    pieces.absent(*size);
                    continue;
                }
                let result = hash_file(
                    &directory.join(name),
                    *size,
                    Some(&mut pieces),
                    watch,
                    &mut done,
                    total,
                )?;
                hashed.insert(name.clone(), result);
            }
            results.insert(torrent.hash.clone(), pieces.finish());
        }
        for file in &before {
            if !hashed.contains_key(&file.path) {
                let path = directory.join(&file.path);
                let result = hash_file(&path, file.size, None, watch, &mut done, total)?;
                hashed.insert(file.path.clone(), result);
            }
        }
        ensure!(
            walk(directory)? == before,
            "{} changed while it was read",
            directory.display()
        );
        let files = before
            .into_iter()
            .map(|file| {
                let h = hashed
                    .remove(&file.path)
                    .expect("every listed file was read");
                Read1 {
                    path: file.path,
                    size: file.size,
                    modified: file.modified,
                    sha256: h.sha256,
                    git: h.git,
                    cells: h.cells,
                }
            })
            .collect();
        Ok(Self {
            directory: directory.to_owned(),
            when: now(),
            files,
            torrents: results,
        })
    }

    /// Whether the folder still looks exactly as it did when it was read.
    pub fn current(&self) -> bool {
        walk(&self.directory).is_ok_and(|now| {
            now.len() == self.files.len()
                && now
                    .iter()
                    .zip(&self.files)
                    .all(|(a, b)| a.path == b.path && a.size == b.size && a.modified == b.modified)
        })
    }

    fn file(state: &Path, directory: &Path) -> PathBuf {
        let name = Sha256::digest(directory.as_os_str().as_encoded_bytes());
        state.join("artifacts").join(format!("{name:x}.json"))
    }
    pub fn save(&self, state: &Path) -> Result<()> {
        write(
            &Self::file(state, &self.directory),
            &serde_json::to_vec(self)?,
        )
    }
    pub fn load(state: &Path, directory: &Path) -> Option<Self> {
        let bytes = fs::read(Self::file(state, directory)).ok()?;
        let reading: Self = serde_json::from_slice(&bytes).ok()?;
        (reading.directory == directory && reading.current()).then_some(reading)
    }
}

pub(crate) fn write(path: &Path, bytes: &[u8]) -> Result<()> {
    fs::create_dir_all(path.parent().context("no parent directory")?)?;
    let tmp = path.with_extension(format!("{}.tmp", crate::sharing::nonce()?));
    fs::write(&tmp, bytes)?;
    fs::rename(tmp, path)?;
    Ok(())
}

// ---------------------------------------------------------------- comparing

#[derive(Clone, Debug, Serialize)]
pub struct AxisFile {
    pub path: String,
    pub start: u64,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Span {
    pub start: u64,
    pub end: u64,
    pub verdict: Verdict,
}

#[derive(Clone, Debug, Serialize)]
pub struct Lane {
    pub copy: usize,
    /// This lane is the copy everything else is held against.
    pub yours: bool,
    pub spans: Vec<Span>,
    /// Per axis file.
    pub files: Vec<Verdict>,
    pub note: String,
}

impl Lane {
    pub fn verdict(&self) -> Verdict {
        use Verdict::*;
        let has = |v| self.files.contains(&v);
        if has(Differs) {
            Differs
        } else if self.files.is_empty() || has(Unknown) {
            Unknown
        } else if has(SizeOnly) {
            SizeOnly
        } else if has(Proven) {
            Proven
        } else {
            Missing
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Comparison {
    pub files: Vec<AxisFile>,
    pub total: u64,
    pub lanes: Vec<Lane>,
    /// The copy on disk has been read, so hashes can be judged.
    pub read: bool,
    /// A torrent turned up after that, and needs its own pass over the bytes.
    pub unread: bool,
    /// Files other sources list that the copy on disk leaves out, and their bytes.
    pub elsewhere: (usize, u64),
    pub headline: String,
    /// Texture along the axis, as `(offset, value)`. Drawn only where bytes are proven.
    #[serde(skip)]
    pub texture: Vec<(u64, u32)>,
}

fn paint(files: &[AxisFile], verdicts: &[Verdict]) -> Vec<Span> {
    let spans = files.iter().zip(verdicts).map(|(file, &verdict)| Span {
        start: file.start,
        end: file.start + file.size,
        verdict,
    });
    merge(spans)
}

fn merge(spans: impl Iterator<Item = Span>) -> Vec<Span> {
    let mut out: Vec<Span> = Vec::new();
    for span in spans.filter(|s| s.end > s.start) {
        match out.last_mut() {
            Some(last) if last.end == span.start && last.verdict == span.verdict => {
                last.end = span.end
            }
            _ => out.push(span),
        }
    }
    out
}

fn plural(n: usize, word: &str) -> String {
    format!("{n} {word}{}", if n == 1 { "" } else { "s" })
}

impl Artifact {
    /// Judge every copy against the one on disk. Reads metadata and `.torrent` files only.
    pub fn compare(&self, readings: &[Reading]) -> Comparison {
        let listings: Vec<Option<Vec<Part>>> = self
            .copies
            .iter()
            .map(|copy| match &copy.body {
                Body::Listing(parts) => Some(parts.clone()),
                Body::Disk(dir) => readings
                    .iter()
                    .find(|r| &r.directory == dir)
                    .map(|r| {
                        r.files
                            .iter()
                            .map(|f| Part {
                                path: f.path.clone(),
                                size: f.size,
                                sha256: Some(f.sha256.clone()),
                                git: f.git.clone(),
                            })
                            .collect()
                    })
                    .or_else(|| {
                        Some(
                            walk(dir)
                                .ok()?
                                .into_iter()
                                .map(|f| Part {
                                    path: f.path,
                                    size: f.size,
                                    sha256: None,
                                    git: None,
                                })
                                .collect(),
                        )
                    }),
                _ => None,
            })
            .collect();
        let torrents: Vec<Option<Torrent>> = self
            .copies
            .iter()
            .map(|copy| match &copy.body {
                Body::Torrent(path) => Torrent::open(path).ok(),
                _ => None,
            })
            .collect();
        let reading_of = |copy: &Copy| {
            copy.directory()
                .and_then(|dir| readings.iter().find(|r| r.directory == dir))
        };
        // Prefer a folder that has been read, then the fullest one.
        let yours = (0..self.copies.len())
            .filter(|&i| self.copies[i].directory().is_some())
            .filter(|&i| listings[i].as_ref().is_some_and(|l| !l.is_empty()))
            .max_by_key(|&i| {
                let bytes: u64 = listings[i].iter().flatten().map(|p| p.size).sum();
                (
                    reading_of(&self.copies[i]).is_some(),
                    bytes,
                    std::cmp::Reverse(i),
                )
            });
        let reading = yours.and_then(|i| reading_of(&self.copies[i]));

        let claimed =
            |path: &str| {
                listings.iter().enumerate().any(|(i, list)| {
                    Some(i) != yours && list.iter().flatten().any(|p| p.path == path)
                }) || torrents
                    .iter()
                    .flatten()
                    .any(|t| t.files.iter().any(|(n, _)| n.as_deref() == Some(path)))
            };
        // Our own provenance note is not part of a release unless a source says so.
        let base: Vec<Part> = match yours {
            Some(i) => listings[i]
                .iter()
                .flatten()
                .filter(|p| !NOTES.contains(&p.path.as_str()) || claimed(&p.path))
                .cloned()
                .collect(),
            None => listings
                .iter()
                .flatten()
                .next()
                .cloned()
                .unwrap_or_else(|| {
                    torrents
                        .iter()
                        .flatten()
                        .next()
                        .map(|t| {
                            t.files
                                .iter()
                                .filter_map(|(name, size)| {
                                    Some(Part {
                                        path: name.clone()?,
                                        size: *size,
                                        sha256: None,
                                        git: None,
                                    })
                                })
                                .collect()
                        })
                        .unwrap_or_default()
                }),
        };
        let mut total = 0;
        let files: Vec<AxisFile> = base
            .iter()
            .map(|part| {
                let start = total;
                total += part.size;
                AxisFile {
                    path: part.path.clone(),
                    start,
                    size: part.size,
                }
            })
            .collect();
        let position: HashMap<&str, usize> = files
            .iter()
            .enumerate()
            .map(|(i, f)| (f.path.as_str(), i))
            .collect();

        let mut elsewhere: BTreeMap<&str, u64> = BTreeMap::new();
        if yours.is_some() {
            for part in listings.iter().flatten().flatten() {
                if !position.contains_key(part.path.as_str())
                    && !NOTES.contains(&part.path.as_str())
                {
                    elsewhere.insert(&part.path, part.size);
                }
            }
        }

        let by_listing = |parts: &[Part]| -> Vec<Verdict> {
            let theirs: HashMap<&str, &Part> = parts.iter().map(|p| (p.path.as_str(), p)).collect();
            base.iter()
                .map(|mine| {
                    let Some(other) = theirs.get(mine.path.as_str()) else {
                        return Verdict::Missing;
                    };
                    if other.size != mine.size {
                        return Verdict::Differs;
                    }
                    for (a, b) in [(&mine.sha256, &other.sha256), (&mine.git, &other.git)] {
                        if let (Some(a), Some(b)) = (a, b) {
                            // Two listings agreeing is hearsay until a copy has been read.
                            return match (a.eq_ignore_ascii_case(b), reading.is_some()) {
                                (true, true) => Verdict::Proven,
                                (true, false) => Verdict::SizeOnly,
                                (false, _) => Verdict::Differs,
                            };
                        }
                    }
                    Verdict::SizeOnly
                })
                .collect()
        };
        let by_torrent = |torrent: &Torrent| -> (Vec<Span>, Vec<Verdict>) {
            let mut verdicts = vec![Verdict::Missing; files.len()];
            let good = reading.and_then(|r| r.torrents.get(&torrent.hash));
            let mut spans = Vec::new();
            let mut at = 0u64;
            for (name, size) in &torrent.files {
                let begin = at;
                at += size;
                let Some(&i) = name.as_deref().and_then(|n| position.get(n)) else {
                    continue;
                };
                let file = &files[i];
                let Some(good) = good.filter(|_| file.size == *size) else {
                    let verdict = if file.size == *size {
                        Verdict::SizeOnly
                    } else {
                        Verdict::Differs
                    };
                    verdicts[i] = verdict;
                    spans.push(Span {
                        start: file.start,
                        end: file.start + file.size,
                        verdict,
                    });
                    continue;
                };
                verdicts[i] = Verdict::Proven;
                let mut from = begin;
                while from < at {
                    let piece = from / torrent.piece;
                    let to = at.min((piece + 1) * torrent.piece);
                    let verdict = if good.get(piece as usize) == Some(&true) {
                        Verdict::Proven
                    } else {
                        verdicts[i] = Verdict::Differs;
                        Verdict::Differs
                    };
                    spans.push(Span {
                        start: file.start + from - begin,
                        end: file.start + to - begin,
                        verdict,
                    });
                    from = to;
                }
            }
            for (i, file) in files.iter().enumerate() {
                if verdicts[i] == Verdict::Missing {
                    spans.push(Span {
                        start: file.start,
                        end: file.start + file.size,
                        verdict: Verdict::Missing,
                    })
                }
            }
            spans.sort_by_key(|s| s.start);
            (merge(spans.into_iter()), verdicts)
        };

        let mut lanes: Vec<Lane> = Vec::new();
        for (i, copy) in self.copies.iter().enumerate() {
            let mine = Some(i) == yours;
            let (spans, verdicts, note) = if mine {
                let verdict = if reading.is_some() {
                    Verdict::Proven
                } else {
                    Verdict::SizeOnly
                };
                let verdicts = vec![verdict; files.len()];
                let note = if reading.is_some() {
                    "Every byte read"
                } else {
                    "Not read yet"
                };
                (paint(&files, &verdicts), verdicts, note.to_owned())
            } else if let Some(torrent) = &torrents[i] {
                let (spans, verdicts) = by_torrent(torrent);
                (spans, verdicts, String::new())
            } else if let Some(list) = &listings[i] {
                let verdicts = by_listing(list);
                (paint(&files, &verdicts), verdicts, String::new())
            } else {
                // The same info hash is the same torrent, whoever is offering it.
                let twin = copy
                    .torrent
                    .as_ref()
                    .and_then(|hash| torrents.iter().flatten().find(|t| &t.hash == hash));
                if let Some(torrent) = twin {
                    let (spans, verdicts) = by_torrent(torrent);
                    (spans, verdicts, String::new())
                } else {
                    let verdict = if copy.size == Some(total) && total > 0 {
                        Verdict::SizeOnly
                    } else {
                        Verdict::Unknown
                    };
                    let note = match copy.size {
                        Some(size) if size != total && total > 0 => off_by(size, total, &files),
                        None => "Lists the name only".into(),
                        _ => String::new(),
                    };
                    let verdicts = vec![verdict; files.len()];
                    (paint(&files, &verdicts), verdicts, note)
                }
            };
            let mut lane = Lane {
                copy: i,
                yours: mine,
                spans,
                files: verdicts,
                note,
            };
            if lane.note.is_empty() {
                lane.note = describe(&lane);
            }
            lanes.push(lane);
        }
        // Conflicts sit against your copy, where the break in the light is plainest.
        lanes.sort_by_key(|lane| match lane.verdict() {
            _ if lane.yours => 0,
            Verdict::Differs => 1,
            Verdict::Proven => 2,
            Verdict::SizeOnly => 3,
            Verdict::Unknown => 4,
            Verdict::Missing => 5,
        });
        let unread = reading.is_some_and(|r| {
            torrents
                .iter()
                .flatten()
                .any(|t| !r.torrents.contains_key(&t.hash))
        });

        let texture = reading
            .map(|r| {
                r.files
                    .iter()
                    .filter_map(|f| Some((&files[*position.get(f.path.as_str())?], f)))
                    .flat_map(|(axis, f)| {
                        let step = CELL.max(f.size.div_ceil(CELLS));
                        f.cells
                            .iter()
                            .enumerate()
                            .map(move |(i, &c)| (axis.start + i as u64 * step, c))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let headline = headline(&lanes, yours.is_some(), reading.is_some());
        Comparison {
            files,
            total,
            lanes,
            read: reading.is_some(),
            unread,
            elsewhere: (elsewhere.len(), elsewhere.values().sum()),
            headline,
            texture,
        }
    }

    pub fn folders(&self) -> impl Iterator<Item = &Path> {
        self.copies.iter().filter_map(Copy::directory)
    }

    /// Read (or recall) each folder of this artifact.
    pub fn read(&self, state: &Path, watch: &Watch) -> Result<Vec<Reading>> {
        let torrents: Vec<Torrent> = self.torrents()?;
        let mut out = Vec::new();
        for directory in self.folders() {
            if let Some(known) = Reading::load(state, directory)
                && torrents
                    .iter()
                    .all(|t| known.torrents.contains_key(&t.hash))
            {
                out.push(known);
                continue;
            }
            let reading = Reading::take(directory, &torrents, watch)?;
            reading.save(state)?;
            out.push(reading);
        }
        Ok(out)
    }

    fn torrents(&self) -> Result<Vec<Torrent>> {
        let mut out: Vec<Torrent> = Vec::new();
        for copy in &self.copies {
            if let Body::Torrent(path) = &copy.body {
                let torrent = Torrent::open(path)?;
                if !out.iter().any(|t| t.hash == torrent.hash) {
                    out.push(torrent)
                }
            }
        }
        Ok(out)
    }

    pub fn recall(&self, state: &Path) -> Vec<Reading> {
        self.folders()
            .filter_map(|dir| Reading::load(state, dir))
            .collect()
    }

    fn same(&self, other: &Self) -> bool {
        let repo = |a: &Self| a.repo.as_ref().map(|r| r.to_lowercase());
        (repo(self).is_some() && repo(self) == repo(other))
            || self.copies.iter().any(|a| {
                other.copies.iter().any(|b| {
                    (a.torrent.is_some() && a.torrent == b.torrent)
                        || (a.directory().is_some() && a.directory() == b.directory())
                })
            })
    }

    fn absorb(&mut self, other: Self) {
        if self.repo.is_none() {
            self.repo = other.repo;
        }
        for copy in other.copies {
            self.learn(copy)
        }
    }

    /// Add what a source says, replacing what the same source said before.
    pub fn learn(&mut self, copy: Copy) {
        let known =
            self.copies
                .iter_mut()
                .find(|c| match (&c.body, &copy.body) {
                    (Body::Disk(a), Body::Disk(b)) => a == b,
                    (Body::Torrent(_), Body::Torrent(_)) => c.torrent == copy.torrent,
                    (Body::Entry, Body::Torrent(_)) | (Body::Torrent(_), Body::Entry) => {
                        c.source == copy.source
                    }
                    (Body::Disk(_) | Body::Torrent(_), _)
                    | (_, Body::Disk(_) | Body::Torrent(_)) => false,
                    _ => c.source == copy.source,
                });
        match known {
            Some(old) if copy.seen >= old.seen => *old = copy,
            Some(_) => {}
            None => self.copies.push(copy),
        }
    }
}

/// A size gap that is exactly one file is worth saying out loud. It is still a guess.
fn off_by(size: u64, total: u64, files: &[AxisFile]) -> String {
    let gap = size.abs_diff(total);
    if size > total {
        return format!("{} more than yours", exact(gap));
    }
    match files.iter().find(|f| f.size == gap) {
        Some(file) => format!("{} short, the size of {}", exact(gap), file.path),
        None => format!("{} short of yours", exact(gap)),
    }
}

/// Small counts in full, since rounding hides exactly the gaps that matter.
pub fn exact(n: u64) -> String {
    if n >= 10_000_000 {
        return bytes(n);
    }
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',')
        }
        out.push(c)
    }
    out + " bytes"
}

fn describe(lane: &Lane) -> String {
    use Verdict::*;
    let count = |v| lane.files.iter().filter(|&&f| f == v).count();
    match lane.verdict() {
        Proven if count(Missing) > 0 => {
            format!("Same bytes, {} not there", plural(count(Missing), "file"))
        }
        Proven => "Same bytes".into(),
        Differs => format!("{} differ", plural(count(Differs), "file"))
            .replace("1 file differ", "1 file differs"),
        SizeOnly if count(Proven) > 0 => {
            format!("{} proven, the rest by size", plural(count(Proven), "file"))
        }
        SizeOnly => "Same size, not proven".into(),
        Missing => "Has none of this".into(),
        Unknown => "Nothing to compare".into(),
    }
}

fn headline(lanes: &[Lane], have: bool, read: bool) -> String {
    let others: Vec<_> = lanes.iter().filter(|l| !l.yours).collect();
    let count = |v| others.iter().filter(|l| l.verdict() == v).count();
    if !have {
        return "You don't have a copy yet".into();
    }
    if others.is_empty() {
        return "No one else to compare with yet".into();
    }
    if !read {
        return "Read your copy to see who really matches".into();
    }
    let (same, differ) = (count(Verdict::Proven), count(Verdict::Differs));
    if differ > 1 && same == 0 {
        format!("Yours is the odd one out: {differ} sources disagree with it")
    } else if differ > 0 {
        format!(
            "{} {} from yours",
            plural(differ, "source"),
            if differ == 1 { "differs" } else { "differ" }
        )
    } else if same == others.len() {
        let partial = others.iter().any(|l| l.files.contains(&Verdict::Missing));
        match same {
            1 if partial => "Everything the other copy has matches yours".into(),
            n if partial => format!("Everything the other {n} copies have matches yours"),
            1 => "The other copy is the same, byte for byte".into(),
            n => format!("All {n} other copies are the same, byte for byte"),
        }
    } else if same > 0 {
        format!("{same} of {} proven the same as yours", others.len())
    } else {
        "No source has given enough to prove a match".into()
    }
}

pub fn bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1000. && unit < 4 {
        value /= 1000.;
        unit += 1;
    }
    if unit == 0 {
        format!("{n} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

// ---------------------------------------------------------------- the library

fn library(state: &Path) -> PathBuf {
    state.join("artifacts").join("library.json")
}

/// Every artifact this profile knows: what was saved, joined with the torrent catalog,
/// recent transfers and the provenance notes that hub pulls leave behind. No network.
pub fn list(state: &Path) -> Result<Vec<Artifact>> {
    let mut all: Vec<Artifact> = match fs::read(library(state)) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("read the artifact library")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    for record in torrent::read_catalog(state)? {
        let mut found = Artifact {
            name: record.name.clone(),
            ..Default::default()
        };
        if record.directory.is_dir() {
            found.absorb(from_folder(&record.directory)?);
        }
        let metadata = record
            .torrent_path
            .filter(|p| p.is_file())
            .or_else(|| torrent_file(state, &record.info_hash));
        if let Some(path) = metadata {
            let mut copy = Copy::new("Torrent", Body::Torrent(path));
            copy.torrent = Some(record.info_hash.to_ascii_lowercase());
            copy.size = Some(record.total_bytes);
            copy.link = Some(record.magnet).filter(|m| !m.is_empty());
            copy.seen = record.updated;
            found.learn(copy);
        }
        let staged = state
            .join("torrents")
            .join(record.info_hash.chars().take(12).collect::<String>())
            .join(&record.name);
        if staged.is_dir() {
            found.learn(Copy::new("Download cache", Body::Disk(staged)));
        }
        join(&mut all, found);
    }
    for listed in runs::list(state)? {
        let Some(folder) = listed
            .run
            .jobs
            .first()
            .and_then(|job| job.destination.parent())
            .and_then(|dir| {
                dir.ancestors()
                    .take(6)
                    .find(|d| NOTES.iter().any(|n| d.join(n).is_file()))
            })
        else {
            continue;
        };
        join(&mut all, from_folder(folder)?);
    }
    Ok(all)
}

fn join(all: &mut Vec<Artifact>, found: Artifact) {
    match all.iter_mut().find(|a| a.same(&found)) {
        Some(known) => known.absorb(found),
        None => all.push(found),
    }
}

pub fn save(state: &Path, all: &[Artifact]) -> Result<()> {
    write(&library(state), &serde_json::to_vec_pretty(all)?)
}

pub(crate) fn torrent_file(state: &Path, hash: &str) -> Option<PathBuf> {
    let hash = hash.to_ascii_lowercase();
    ["session", "seed-session"].iter().find_map(|session| {
        fs::read_dir(state.join("torrents").join(session))
            .ok()?
            .flatten()
            .map(|entry| entry.path().join(format!("{hash}.torrent")))
            .find(|path| path.is_file())
    })
}

#[derive(Deserialize)]
struct Provenance {
    repo: String,
    commit: String,
    #[serde(default)]
    fetched: u64,
    #[serde(default)]
    source: Option<String>,
    files: Vec<ProvenanceFile>,
}
#[derive(Deserialize)]
struct ProvenanceFile {
    path: String,
    bytes: u64,
    sha256: Option<String>,
}

/// Where a pull records what it fetched, in reading order. The first is used when the
/// release ships a file of its own under the usual name.
pub const NOTES: [&str; 2] = [".synkrisis-pull.json", ".synkrisis.json"];

pub const HUB: &str = "Hugging Face";

/// A folder on this machine, plus what its provenance note recorded at download time.
pub fn from_folder(directory: &Path) -> Result<Artifact> {
    let directory =
        fs::canonicalize(directory).with_context(|| format!("open {}", directory.display()))?;
    ensure!(
        directory.is_dir(),
        "{} is not a folder",
        directory.display()
    );
    let mut found = Artifact {
        name: directory
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| directory.display().to_string()),
        ..Default::default()
    };
    if let Some(note) = NOTES.iter().find_map(|name| {
        serde_json::from_slice::<Provenance>(&fs::read(directory.join(name)).ok()?).ok()
    }) {
        let mut copy = Copy::new(
            HUB,
            Body::Listing(
                note.files
                    .into_iter()
                    .map(|f| Part {
                        path: f.path,
                        size: f.bytes,
                        sha256: f.sha256,
                        git: None,
                    })
                    .collect(),
            ),
        );
        copy.commit = Some(note.commit);
        copy.link = note.source;
        copy.seen = note.fetched;
        found.name = note.repo.rsplit('/').next().unwrap_or(&note.repo).into();
        found.repo = Some(note.repo);
        found.copies.push(copy);
    }
    found
        .copies
        .insert(0, Copy::new("This machine", Body::Disk(directory)));
    Ok(found)
}

/// Ask the chosen indexes, and the hub if one is chosen, about one artifact. Sends its name.
pub async fn ask(
    state: &Path,
    artifact: &Artifact,
    sources: Vec<index::Source>,
) -> (Artifact, Vec<String>) {
    let mut found = artifact.clone();
    let term = artifact.repo.clone().unwrap_or(artifact.name.clone());
    let short = term.rsplit('/').next().unwrap_or(&term).to_owned();
    let hub_source = sources
        .iter()
        .find(|s| s.enabled && s.kind == index::Kind::Hub)
        .cloned();
    let results = index::search(
        sources
            .into_iter()
            .filter(|s| s.kind != index::Kind::Hub)
            .collect(),
        short.clone(),
        false,
    )
    .await;
    let mut errors = results.errors;
    let ours: Vec<String> = found
        .copies
        .iter()
        .filter_map(|c| c.torrent.clone())
        .collect();
    let is_same_torrent = |hit: &index::Hit| {
        hit.magnet
            .as_ref()
            .is_some_and(|(hash, _)| ours.contains(hash))
    };
    // A shared info hash settles which repo this is. A name alone only does so if we
    // already knew the full one.
    if found.repo.is_none() {
        found.repo = results
            .hits
            .iter()
            .find(|h| is_same_torrent(h) && h.name.contains('/'))
            .map(|h| h.name.clone());
    }
    let mut taken = Vec::new();
    for hit in &results.hits {
        let named = found
            .repo
            .as_ref()
            .is_some_and(|repo| repo.eq_ignore_ascii_case(hit.name.trim()));
        if (!named && !is_same_torrent(hit)) || taken.contains(&hit.source) {
            continue;
        }
        taken.push(hit.source.clone());
        let mut copy = Copy::new(hit.source.clone(), Body::Entry);
        copy.size = hit.size;
        copy.torrent = hit.magnet.as_ref().map(|(hash, _)| hash.clone());
        copy.seeds = hit.seeds;
        copy.commit = hit.revision.clone();
        copy.link = Some(hit.link.clone());
        // An index that hands out its torrent file has given enough to prove a match.
        if hit.link.ends_with(".torrent")
            && !found
                .copies
                .iter()
                .any(|c| matches!(c.body, Body::Torrent(_)) && c.torrent == copy.torrent)
        {
            match torrent_metadata(state, &hit.link, copy.torrent.as_deref()).await {
                Ok(path) => copy.body = Body::Torrent(path),
                Err(e) => errors.push(format!("{} · torrent file: {e:#}", hit.source)),
            }
        }
        found.learn(copy);
    }
    if let (Some(source), Some(repo)) = (hub_source, found.repo.clone()) {
        let commit = found
            .copies
            .iter()
            .find(|c| c.source == HUB)
            .and_then(|c| c.commit.clone());
        match hub_listing(&source.endpoint, &repo, commit).await {
            Ok(copy) => found.learn(copy),
            Err(e) => errors.push(format!("{HUB} · {e:#}")),
        }
    }
    (found, errors)
}

/// Fetch a `.torrent` file. This is metadata over HTTPS. It contacts no tracker or peer.
async fn torrent_metadata(state: &Path, link: &str, claimed: Option<&str>) -> Result<PathBuf> {
    let data = index::read(index::https(link)?).await?;
    let folder = state.join("artifacts").join("torrents");
    fs::create_dir_all(&folder)?;
    let tmp = folder.join(format!("{}.tmp", crate::sharing::nonce()?));
    fs::write(&tmp, &data)?;
    let checked = Torrent::open(&tmp).and_then(|torrent| {
        ensure!(
            claimed.is_some_and(|hash| hash.eq_ignore_ascii_case(&torrent.hash)),
            "its hash isn't the one the index listed"
        );
        let path = folder.join(format!("{}.torrent", torrent.hash));
        fs::rename(&tmp, &path)?;
        Ok(path)
    });
    if checked.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    checked
}

async fn hub_listing(endpoint: &str, repo: &str, commit: Option<String>) -> Result<Copy> {
    let hub = hub::Hub::anonymous(index::https(endpoint)?)?;
    let Some(mut reference) = hub::parse_short(repo) else {
        bail!("{repo:?} is not a repo name")
    };
    reference.revision = commit;
    let page = hub.page(&reference);
    let plan = hub.resolve(reference, &[]).await?;
    let mut copy = Copy::new(
        HUB,
        Body::Listing(
            plan.files
                .iter()
                .map(|f| Part {
                    path: f.path.clone(),
                    size: f.size,
                    sha256: f.sha256.clone(),
                    git: f.git.clone(),
                })
                .collect(),
        ),
    );
    copy.size = Some(plan.bytes());
    copy.commit = Some(plan.commit);
    copy.link = Some(page);
    Ok(copy)
}

/// Turn what someone typed into an artifact: a folder, a `.torrent`, a magnet, an info
/// hash, or a repo name. Returns one already in the library when it matches.
pub fn open(all: &mut Vec<Artifact>, what: &str) -> Result<usize> {
    let what = what.trim();
    ensure!(!what.is_empty(), "type a name, folder, magnet or hash");
    if let Some(i) = all.iter().position(|a| {
        a.name.eq_ignore_ascii_case(what)
            || a.repo
                .as_ref()
                .is_some_and(|r| r.eq_ignore_ascii_case(what))
            || a.copies.iter().any(|c| {
                c.torrent
                    .as_ref()
                    .is_some_and(|h| h.eq_ignore_ascii_case(what))
            })
    }) {
        return Ok(i);
    }
    let expanded = match (what.strip_prefix("~/"), std::env::var_os("HOME")) {
        (Some(rest), Some(home)) => PathBuf::from(home).join(rest),
        _ => PathBuf::from(what),
    };
    let found = if expanded.is_dir() {
        from_folder(&expanded)?
    } else if expanded.is_file() && expanded.extension().is_some_and(|e| e == "torrent") {
        let path = fs::canonicalize(&expanded)?;
        let torrent = Torrent::open(&path)?;
        let mut copy = Copy::new("Torrent", Body::Torrent(path));
        copy.size = Some(torrent.size());
        copy.torrent = Some(torrent.hash);
        Artifact {
            name: expanded
                .file_stem()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned(),
            repo: None,
            copies: vec![copy],
        }
    } else if what.starts_with("magnet:") {
        let magnet = torrent::parse_magnet(what)?;
        ensure!(
            !magnet.info_hash.is_empty(),
            "this magnet only has a v2 hash, which can't be compared yet"
        );
        let mut copy = Copy::new("Magnet", Body::Entry);
        copy.torrent = Some(magnet.info_hash.clone());
        copy.link = Some(what.to_owned());
        Artifact {
            name: magnet.display_name.unwrap_or(magnet.info_hash),
            repo: None,
            copies: vec![copy],
        }
    } else {
        let reference = match reqwest::Url::parse(what) {
            Ok(url) => hub::parse_url(&url, &hub::endpoint()?)?,
            Err(_) => hub::parse_short(what),
        };
        let Some(reference) = reference else {
            bail!("Nothing here is called {what:?}. Try org/name, a folder, or a magnet.")
        };
        Artifact {
            name: reference
                .repo
                .rsplit('/')
                .next()
                .unwrap_or(&reference.repo)
                .into(),
            repo: Some(reference.repo),
            copies: vec![],
        }
    };
    if let Some(i) = all.iter().position(|a| a.same(&found)) {
        all[i].absorb(found);
        return Ok(i);
    }
    all.push(found);
    Ok(all.len() - 1)
}
