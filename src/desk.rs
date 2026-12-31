//! Your library: what you asked for, where it lives, and whether you keep it online.
//!
//! Downloads and shares run as `synkrisis` workers of their own, so they outlive whatever
//! window asked for them. This file only remembers them, and reads the status they write.
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::Read,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::{runs, sharing, torrent};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    #[default]
    Getting,
    Paused,
    Failed(String),
    Here,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Item {
    pub id: String,
    pub name: String,
    /// What was asked for: a repo, URL, magnet or `.torrent`. Empty for a folder you added.
    pub what: String,
    /// Only these files, when not everything was wanted.
    #[serde(default)]
    pub only: Vec<String>,
    pub place: PathBuf,
    pub added: u64,
    #[serde(default)]
    pub status: Status,
    #[serde(default)]
    pub bytes: u64,
    /// A swarm that already carries this: a magnet or `.torrent`.
    #[serde(default)]
    pub swarm: Option<String>,
    /// People seeding it when it was last looked up.
    #[serde(default)]
    pub seeders: Option<u64>,
    /// You want this kept online.
    #[serde(default)]
    pub share: bool,
    #[serde(default)]
    pub sent: u64,
    /// Bytes already here while it is still coming.
    #[serde(default)]
    pub have: u64,
    #[serde(default)]
    pub session: String,
    #[serde(default)]
    pub before: u64,
    #[serde(default)]
    pub pid: Option<u32>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Desk {
    pub folder: PathBuf,
    /// Where new torrents announce themselves. Empty until someone fills it in.
    #[serde(default)]
    pub trackers: Vec<String>,
    #[serde(default)]
    pub items: Vec<Item>,
    /// Folders removed from the library. The torrent record still knows them.
    #[serde(default)]
    gone: Vec<PathBuf>,
}

/// How to start workers.
#[derive(Clone, Debug)]
pub struct Workers {
    pub state: PathBuf,
    pub program: PathBuf,
    /// Keep every share on this machine. For tests.
    pub loopback: bool,
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// A folder name that is safe anywhere, from a release name such as `org/model`.
pub fn folder_name(name: &str) -> String {
    let last = name.trim().rsplit('/').next().unwrap_or_default();
    let clean: String = last
        .chars()
        .map(|c| match c {
            '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .take(120)
        .collect();
    match clean.trim_matches(['.', ' ']) {
        "" => "download".into(),
        name => name.into(),
    }
}

impl Desk {
    fn path(state: &Path) -> PathBuf {
        state.join("desk.json")
    }

    pub fn load(state: &Path) -> Result<Self> {
        let mut desk: Self = match fs::read(Self::path(state)) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("read your library")?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Self::default(),
            Err(e) => return Err(e.into()),
        };
        if desk.folder.as_os_str().is_empty() {
            desk.folder = directories::UserDirs::new()
                .and_then(|dirs| dirs.download_dir().map(Path::to_owned))
                .unwrap_or_else(std::env::temp_dir)
                .join("Synkrisis");
        }
        // Torrents this profile already knew about belong in the library too.
        for record in torrent::read_catalog(state)? {
            let known = desk.items.iter().any(|item| {
                item.place == record.directory
                    || item.root() == record.directory
                    || item
                        .swarm
                        .as_deref()
                        .is_some_and(|s| s.to_ascii_lowercase().contains(&record.info_hash))
            });
            if known || desk.gone.contains(&record.directory) || !record.directory.is_dir() {
                continue;
            }
            let swarm = record
                .torrent_path
                .filter(|p| p.is_file())
                .or_else(|| crate::artifact::torrent_file(state, &record.info_hash))
                .map(|p| p.display().to_string())
                .or(Some(record.magnet).filter(|m| !m.is_empty()));
            desk.items.push(Item {
                id: sharing::nonce()?,
                name: record.name,
                place: record.directory,
                added: record.updated,
                status: Status::Here,
                bytes: record.total_bytes,
                sent: record.uploaded_bytes,
                swarm,
                ..Default::default()
            });
        }
        Ok(desk)
    }

    pub fn save(&self, state: &Path) -> Result<()> {
        crate::artifact::write(&Self::path(state), &serde_json::to_vec_pretty(self)?)
    }

    /// Start getting something. It is remembered even if the worker dies at once.
    pub fn get(&mut self, workers: &Workers, mut item: Item) -> Result<()> {
        ensure!(
            !item.what.is_empty() && !item.what.starts_with('-'),
            "nothing to get"
        );
        item.what = named(&item.what, &item.name);
        if let Some(known) = self
            .items
            .iter()
            .find(|i| i.what == item.what && i.only == item.only)
        {
            bail!("{} is already in your library", known.name);
        }
        ensure!(self.folder.is_absolute(), "choose a full path to save into");
        let name = folder_name(&item.name);
        let mut place = self.folder.join(&name);
        let mut n = 2;
        while place.exists() || self.items.iter().any(|i| i.place == place) {
            place = self.folder.join(format!("{name} {n}"));
            n += 1;
        }
        item.id = sharing::nonce()?;
        item.place = place;
        item.added = now();
        workers.start(&mut item)?;
        self.items.insert(0, item);
        Ok(())
    }

    /// Add a folder you already have.
    pub fn adopt(&mut self, folder: &Path) -> Result<()> {
        let folder = fs::canonicalize(folder)?;
        ensure!(folder.is_dir(), "{} is not a folder", folder.display());
        ensure!(
            !self
                .items
                .iter()
                .any(|i| i.place == folder || i.root() == folder),
            "that folder is already in your library"
        );
        let bytes = crate::artifact::walk(&folder)?.iter().map(|f| f.size).sum();
        self.items.insert(
            0,
            Item {
                id: sharing::nonce()?,
                name: folder
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                place: folder,
                added: now(),
                status: Status::Here,
                bytes,
                ..Default::default()
            },
        );
        Ok(())
    }

    /// Take something out of the library. Its files stay where they are.
    pub fn remove(&mut self, id: &str) {
        if let Some(at) = self.items.iter().position(|i| i.id == id) {
            let item = self.items.remove(at);
            self.gone.push(item.root());
        }
    }

    /// Bring the library in line with what its workers say. True when something settled.
    /// `busy` items are being paused or started right now and are left alone.
    pub fn settle(
        &mut self,
        workers: &Workers,
        runs: &[runs::Listed],
        shares: &HashMap<String, sharing::Share>,
        busy: &HashSet<String>,
    ) -> bool {
        let mut changed = false;
        for item in &mut self.items {
            if let Some(share) = shares.get(&item.id) {
                // A worker counts from zero each time it starts.
                if item.session != share.session {
                    item.session = share.session.clone();
                    item.before = item.sent;
                }
                item.sent = item.before + share.uploaded;
            }
            if item.status != Status::Getting || busy.contains(&item.id) {
                continue;
            }
            // Looked at before the record, so a worker that ends in between is read complete.
            let alive = item.pid.is_some_and(runs::alive);
            let run = item.run(runs);
            if let Some(run) = run {
                item.bytes = item.bytes.max(run.run.total().unwrap_or(0));
                item.have = item.have.max(run.run.bytes());
            }
            if alive || run.is_some_and(|r| !r.run.finished && !r.interrupted) {
                continue;
            }
            item.status = match run {
                Some(r) if r.complete() => {
                    item.have = item.bytes;
                    if item.unnamed()
                        && let Some(name) = item.root().file_name()
                    {
                        item.name = name.to_string_lossy().into_owned()
                    }
                    Status::Here
                }
                // Cut off, by a restart for instance, rather than refused.
                Some(r) if r.interrupted => Status::Paused,
                _ => Status::Failed(
                    run.and_then(|r| r.run.jobs.iter().find_map(|j| j.error.clone()))
                        .unwrap_or_else(|| workers.last_words(item)),
                ),
            };
            item.pid = None;
            changed = true;
        }
        changed
    }

    /// Which of these are online. Reads the disk, so not for a drawing thread.
    pub fn online(state: &Path, items: &[Item]) -> HashMap<String, sharing::Share> {
        let shares = sharing::list(state).unwrap_or_default();
        if shares.is_empty() {
            return HashMap::new();
        }
        items
            .iter()
            .filter_map(|i| Some((i.id.clone(), i.shared(&shares)?.clone())))
            .collect()
    }
}

/// Name a magnet that has no name, so it isn't filed under a piece of its hash.
fn named(what: &str, name: &str) -> String {
    let Ok(magnet) = torrent::parse_magnet(what) else {
        return what.into();
    };
    if magnet.display_name.is_some() || name.is_empty() || magnet.info_hash.starts_with(name) {
        return what.into();
    }
    let short: String = magnet.info_hash.chars().take(8).collect();
    match reqwest::Url::parse(what) {
        Ok(mut url) => {
            url.query_pairs_mut()
                .append_pair("dn", format!("{} {short}", folder_name(name)).trim());
            url.into()
        }
        Err(_) => what.into(),
    }
}

impl Item {
    /// Still called by its hash, because nothing better was known when it was added.
    fn unnamed(&self) -> bool {
        self.name.len() >= 12 && self.name.bytes().all(|b| b.is_ascii_hexdigit())
    }

    pub fn magnet(&self, shares: &HashMap<String, sharing::Share>) -> Option<String> {
        let known = self.swarm.as_deref().filter(|s| s.starts_with("magnet:"));
        known.map(str::to_owned).or_else(|| {
            let hash = &shares.get(&self.id)?.hash;
            Some(format!("magnet:?xt=urn:btih:{hash}"))
        })
    }

    pub fn run<'a>(&self, runs: &'a [runs::Listed]) -> Option<&'a runs::Listed> {
        runs.iter()
            .find(|r| Some(r.run.pid) == self.pid && r.run.started + 2 >= self.added)
    }

    pub fn shared<'a>(&self, shares: &'a [sharing::Share]) -> Option<&'a sharing::Share> {
        let root = self.root();
        let same = |path: &Path| fs::canonicalize(path).unwrap_or_else(|_| path.to_owned());
        shares
            .iter()
            .find(|s| s.directory == root || same(&s.directory) == same(&root))
    }

    /// The folder a torrent of this describes. A torrent brings its own top folder along.
    pub fn root(&self) -> PathBuf {
        let Ok(entries) = fs::read_dir(&self.place) else {
            return self.place.clone();
        };
        let mut inner = None;
        for entry in entries.flatten() {
            if entry.file_name() == ".synkrisis-torrent.json" {
                continue;
            }
            if inner.is_some() || !entry.path().is_dir() {
                return self.place.clone();
            }
            inner = Some(entry.path());
        }
        match inner {
            Some(inner) if self.place.join(".synkrisis-torrent.json").is_file() => inner,
            _ => self.place.clone(),
        }
    }
}

impl Workers {
    fn log(&self, id: &str) -> PathBuf {
        self.state.join("workers").join(format!("{id}.log"))
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.program);
        command.env("SYNKRISIS_STATE_DIR", &self.state);
        command
    }

    fn start(&self, item: &mut Item) -> Result<()> {
        fs::create_dir_all(&item.place)
            .with_context(|| format!("create {}", item.place.display()))?;
        fs::create_dir_all(self.state.join("workers"))?;
        let log = fs::File::create(self.log(&item.id))?;
        let mut into = item.place.clone().into_os_string();
        into.push(std::path::MAIN_SEPARATOR_STR);
        let mut command = self.command();
        command.arg(&item.what).arg(into);
        // Wide by default: this is one person's own line, and servers push back with 429s
        // the engine already honours. 48 × 4 MiB pieces stay inside the 256 MiB range
        // buffer, so the durable-memory bound never caps the request budget.
        command.args(["--jobs", "8", "--requests", "48"]);
        command.args(["--requests-per-origin", "48", "--piece-bytes", "4194304"]);
        command.args(["--buffer-bytes", "268435456"]);
        for path in &item.only {
            // One word, so a file name can never read as a flag.
            command.arg(format!("--include={path}"));
        }
        command
            .current_dir(&item.place)
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x0000_0008);
        }
        let mut child = command
            .spawn()
            .with_context(|| format!("start {}", self.program.display()))?;
        item.pid = Some(child.id());
        item.added = now();
        item.status = Status::Getting;
        std::thread::spawn(move || child.wait());
        Ok(())
    }

    pub fn resume(&self, item: &mut Item) -> Result<()> {
        ensure!(item.status != Status::Getting, "already going");
        self.start(item)
    }

    /// Ask a worker to save its place and stop. Everything it finished stays.
    pub fn pause(&self, item: &mut Item) -> Result<()> {
        if let Some(pid) = item.pid.filter(|&pid| runs::alive(pid)) {
            self.interrupt(pid, &item.what)?;
            for _ in 0..100 {
                if !runs::alive(pid) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            ensure!(!runs::alive(pid), "{} hasn't stopped yet", item.name);
        }
        // Its last word is written as it leaves.
        if let Some(run) = item.run(&runs::list(&self.state)?) {
            item.have = item.have.max(run.run.bytes());
            if run.complete() {
                // It finished before it heard. The next look at the library settles it.
                return Ok(());
            }
        }
        item.status = Status::Paused;
        Ok(())
    }

    #[cfg(unix)]
    fn interrupt(&self, pid: u32, what: &str) -> Result<()> {
        // Process ids get reused, so make sure this one is still our worker.
        if let Ok(line) = fs::read(format!("/proc/{pid}/cmdline")) {
            ensure!(
                line.split(|&b| b == 0).any(|arg| arg == what.as_bytes()),
                "that worker is gone"
            );
        }
        // SAFETY: plain signal to a process this library started.
        let sent = unsafe { libc::kill(pid as i32, libc::SIGINT) };
        ensure!(sent == 0, std::io::Error::last_os_error());
        Ok(())
    }

    #[cfg(not(unix))]
    fn interrupt(&self, _: u32, _: &str) -> Result<()> {
        bail!("pausing isn't built for this system yet")
    }

    fn last_words(&self, item: &Item) -> String {
        let mut text = String::new();
        if let Ok(file) = fs::File::open(self.log(&item.id)) {
            let _ = file.take(1 << 20).read_to_string(&mut text);
        }
        text.lines()
            .rev()
            .map(|line| line.trim().trim_start_matches("synkrisis: "))
            .find(|line| !line.is_empty())
            .unwrap_or("The download stopped without saying why")
            .chars()
            .take(400)
            .collect()
    }

    /// Put something online, joining a swarm that already carries it when there is one.
    /// The engine checks every piece on disk before it offers any.
    /// `fresh` starts a new swarm even when one is known.
    pub async fn share(&self, item: &Item, trackers: Vec<String>, fresh: bool) -> Result<String> {
        ensure!(item.status == Status::Here, "finish getting it first");
        let root = item.root();
        ensure!(root.is_dir(), "{} is gone", root.display());
        let what = match self.swarm(item).filter(|_| !fresh) {
            Some(known) => known,
            None => {
                let folder = self.state.join("torrents").join("made");
                let output =
                    folder.join(format!("{}-{}.torrent", folder_name(&item.name), item.id));
                if !output.is_file() {
                    let name = root
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_else(|| item.name.clone());
                    torrent::create_announced(&root, &output, Some(&name), trackers, None).await?;
                }
                output.display().to_string()
            }
        };
        let mut command = tokio::process::Command::from(self.command());
        command.args(["seed", "--background"]);
        if self.loopback {
            command.arg("--loopback");
        }
        let out = command
            .arg(&what)
            .arg(&root)
            .stdin(Stdio::null())
            .output()
            .await?;
        ensure!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
                .lines()
                .find(|line| !line.trim().is_empty())
                .unwrap_or("Sharing stopped without saying why")
                .trim_start_matches("synkrisis: ")
        );
        // Started isn't online yet. It still has to read every piece, which takes a while
        // for something large, and it goes away if they don't match.
        loop {
            let (state, copy) = (self.state.clone(), item.clone());
            let now = tokio::task::spawn_blocking(move || {
                sharing::list(&state).map(|all| copy.shared(&all).cloned())
            })
            .await??;
            match now {
                Some(share) if share.ready => return Ok(what),
                Some(_) => tokio::time::sleep(Duration::from_millis(400)).await,
                None => bail!("The files here aren't the same as that swarm's"),
            }
        }
    }

    /// Prefer torrent metadata already on this machine over asking peers for it again.
    fn swarm(&self, item: &Item) -> Option<String> {
        let known = item
            .swarm
            .clone()
            .or_else(|| torrent::is_torrent(&item.what).then(|| item.what.clone()))?;
        let hash = torrent::parse_magnet(&known)
            .map(|m| m.info_hash)
            .unwrap_or_default();
        if hash.is_empty() {
            return Some(known);
        }
        Some(
            crate::artifact::torrent_file(&self.state, &hash)
                .map(|p| p.display().to_string())
                .unwrap_or(known),
        )
    }

    pub fn unshare(&self, item: &Item) -> Result<()> {
        match item.shared(&sharing::list(&self.state)?) {
            Some(share) => share.stop(&self.state),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_become_one_safe_folder() {
        assert_eq!(folder_name("org/model-7B"), "model-7B");
        assert_eq!(folder_name("../.."), "download");
        assert_eq!(folder_name("a/b:c?"), "b_c_");
        assert_eq!(folder_name("  "), "download");
    }

    #[test]
    fn nothing_is_provided_until_someone_configures_it() {
        let state = std::env::temp_dir().join(format!("synkrisis-desk-{}", std::process::id()));
        let desk = Desk::load(&state).unwrap();
        assert!(desk.trackers.is_empty() && desk.items.is_empty());
        assert!(
            crate::index::load(&state.join("discovery.json"))
                .unwrap()
                .is_empty()
        );
        assert!(!state.exists(), "looking must not create anything");
    }
}
