//! Persistent desktop jobs. A single queue owner coordinates all workers.

use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{runtime::Handle, sync::Notify};

use crate::{CancellationToken, Cancelled, Engine, Job, Options, PieceHashes, Progress};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Queued,
    Running,
    Pausing,
    Paused,
    Completed,
    Failed,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    pub background: bool,
    pub cli_access: bool,
    pub limits: Option<Options>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Row {
    #[serde(default)]
    pub batch: Option<u64>,
    #[serde(default)]
    pub length: Option<u64>,
    pub id: u64,
    pub destination: PathBuf,
    pub status: Status,
    pub detail: Option<String>,
    pub progress: Option<Progress>,
    pub needs_source: bool,
    pub sharing_enabled: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Snapshot {
    pub jobs: Vec<Row>,
    pub settings: Settings,
    pub notice: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SavedJob {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    batch: Option<u64>,
    id: u64,
    destination: PathBuf,
    sources: Vec<String>,
    length: Option<u64>,
    sha256: Option<String>,
    pieces: Option<PieceHashes>,
    #[serde(default)]
    peer: crate::peer::Config,
    status: Status,
    detail: Option<String>,
}

impl SavedJob {
    fn job(&self) -> Result<Job> {
        ensure!(!self.needs_source(), "enter a fresh source URL to resume");
        Ok(Job {
            sources: self
                .sources
                .iter()
                .map(|url| url.parse())
                .collect::<Result<_, _>>()?,
            destination: self.destination.clone(),
            length: self.length,
            sha256: self.sha256.clone(),
            pieces: self.pieces.clone(),
            peer: self.peer.clone(),
        })
    }

    fn needs_source(&self) -> bool {
        self.sources.is_empty() && !(self.peer.receive || self.peer.seed_after)
    }

    fn persistable(&mut self) {
        self.sources.retain(|source| {
            source
                .parse::<Url>()
                .is_ok_and(|url| url.query().is_none() && url.fragment().is_none())
        });
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Document {
    version: u8,
    next_id: u64,
    settings: Settings,
    jobs: Vec<SavedJob>,
}

impl Default for Document {
    fn default() -> Self {
        Self {
            version: 1,
            next_id: 1,
            settings: Settings::default(),
            jobs: Vec::new(),
        }
    }
}

struct Store {
    root: PathBuf,
    lock: Mutex<Option<File>>,
}

impl Store {
    fn open(root: PathBuf) -> Result<(Self, Document)> {
        let mut create = fs::DirBuilder::new();
        create.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            create.mode(0o700);
        }
        create
            .create(&root)
            .context("create private queue directory")?;
        let metadata = fs::symlink_metadata(&root)?;
        ensure!(
            metadata.file_type().is_dir(),
            "queue state must use a local directory"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            ensure!(
                metadata.permissions().mode() & 0o077 == 0,
                "queue directory must be private to the current user"
            );
        }
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("queue.lock"))?;
        FileExt::try_lock_exclusive(&lock).context("the desktop queue is already open")?;
        let file = root.join("queue.json");
        let mut document: Document = match fs::read(file) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("invalid queue document")?,
            Err(error) if error.kind() == ErrorKind::NotFound => Document::default(),
            Err(error) => return Err(error.into()),
        };
        ensure!(document.version == 1, "unsupported queue version");
        for job in &mut document.jobs {
            if matches!(
                job.status,
                Status::Queued | Status::Running | Status::Pausing
            ) {
                job.status = Status::Paused;
            }
        }
        Ok((
            Self {
                root,
                lock: Mutex::new(Some(lock)),
            },
            document,
        ))
    }

    fn save(&self, document: &Document) -> Result<()> {
        let mut saved = document.clone();
        for job in &mut saved.jobs {
            job.persistable();
        }
        let next = self.root.join("queue.next");
        match fs::remove_file(&next) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let mut file = File::create_new(&next)?;
        serde_json::to_writer(&mut file, &saved)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        fs::rename(next, self.root.join("queue.json"))?;
        #[cfg(unix)]
        File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}

struct Active {
    transfer: CancellationToken,
    sharing: CancellationToken,
}

struct State {
    document: Document,
    engine: Arc<Engine>,
    active: HashMap<u64, Active>,
    progress: HashMap<u64, Progress>,
    shutting_down: bool,
    notice: Option<String>,
}

struct Inner {
    store: Store,
    runtime: Handle,
    state: Mutex<State>,
    finished: Notify,
}

#[derive(Clone)]
pub struct Queue(Arc<Inner>);

impl Queue {
    pub fn open(root: PathBuf, runtime: Handle, options: Options) -> Result<Self> {
        let (store, mut document) = Store::open(root)?;
        let limits = *document.settings.limits.get_or_insert(options);
        let engine = Engine::with_network(limits, crate::Network::from_environment()?)?;
        Ok(Self(Arc::new(Inner {
            store,
            runtime,
            state: Mutex::new(State {
                document,
                engine: Arc::new(engine),
                active: HashMap::new(),
                progress: HashMap::new(),
                shutting_down: false,
                notice: None,
            }),
            finished: Notify::new(),
        })))
    }

    pub fn snapshot(&self) -> Snapshot {
        let state = self.0.state.lock().expect("queue state");
        Snapshot {
            jobs: state
                .document
                .jobs
                .iter()
                .map(|job| Row {
                    id: job.id,
                    batch: job.batch,
                    length: job.length,
                    destination: job.destination.clone(),
                    status: job.status,
                    detail: job.detail.clone(),
                    progress: state.progress.get(&job.id).cloned(),
                    needs_source: job.needs_source(),
                    sharing_enabled: job.peer.upload_during || job.peer.seed_after,
                })
                .collect(),
            settings: state.document.settings,
            notice: state.notice.clone(),
        }
    }

    pub fn set_background(&self, enabled: bool) -> Result<()> {
        self.change(|document| {
            document.settings.background = enabled;
            Ok(())
        })
    }

    pub fn set_cli_access(&self, enabled: bool) -> Result<()> {
        self.change(|document| {
            document.settings.cli_access = enabled;
            Ok(())
        })
    }

    pub fn set_limits(&self, limits: Options) -> Result<()> {
        let engine = Engine::with_network(limits, crate::Network::from_environment()?)?;
        let mut state = self.0.state.lock().expect("queue state");
        ensure!(!state.shutting_down, "the queue is closing");
        ensure!(
            state.active.is_empty()
                && state
                    .document
                    .jobs
                    .iter()
                    .all(|job| job.status != Status::Queued),
            "pause active and queued transfers before changing limits"
        );
        let mut next = state.document.clone();
        next.settings.limits = Some(limits);
        self.0.store.save(&next)?;
        state.engine = Arc::new(engine);
        state.document = next;
        Ok(())
    }

    pub fn is_busy(&self) -> bool {
        let state = self.0.state.lock().expect("queue state");
        !state.active.is_empty()
            || state
                .document
                .jobs
                .iter()
                .any(|job| job.status == Status::Queued)
    }

    pub fn add(&self, jobs: Vec<Job>) -> Result<()> {
        ensure!(!jobs.is_empty(), "no jobs to add");
        self.change(|document| {
            let batch = (jobs.len() > 1).then_some(document.next_id);
            for mut job in jobs {
                ensure!(
                    !job.sources.is_empty() || job.peer.receive || job.peer.seed_after,
                    "a source URL is required"
                );
                job.peer.validate(job.pieces.as_ref())?;
                job.peer.endpoints()?;
                for url in &job.sources {
                    crate::http_budget::validate_url(url)?;
                }
                job.destination = normalize_destination(&job.destination)?;
                ensure!(
                    !document
                        .jobs
                        .iter()
                        .any(|other| other.destination == job.destination),
                    "the destination is already in the queue"
                );
                let id = document.next_id;
                document.next_id = id.checked_add(1).context("job identifiers exhausted")?;
                document.jobs.push(SavedJob {
                    batch,
                    id,
                    destination: job.destination,
                    sources: job.sources.iter().map(Url::to_string).collect(),
                    length: job.length,
                    sha256: job.sha256,
                    pieces: job.pieces,
                    peer: job.peer,
                    status: Status::Queued,
                    detail: None,
                });
            }
            Ok(())
        })?;
        self.pump();
        Ok(())
    }

    pub fn resume(&self, id: u64, fresh_url: Option<Url>) -> Result<()> {
        self.change(|document| {
            let job = find(document, id)?;
            ensure!(
                matches!(job.status, Status::Paused | Status::Failed),
                "this job cannot be resumed"
            );
            if let Some(url) = fresh_url {
                crate::http_budget::validate_url(&url)?;
                job.sources = vec![url.to_string()];
            }
            ensure!(!job.needs_source(), "enter a fresh source URL to resume");
            job.status = Status::Queued;
            job.detail = None;
            Ok(())
        })?;
        self.pump();
        Ok(())
    }

    pub fn pause(&self, id: u64) -> Result<()> {
        let mut state = self.0.state.lock().expect("queue state");
        ensure!(!state.shutting_down, "the queue is closing");
        let mut next = state.document.clone();
        let job = find(&mut next, id)?;
        job.status = match job.status {
            Status::Queued => Status::Paused,
            Status::Running => Status::Pausing,
            _ => anyhow::bail!("this job cannot be paused"),
        };
        self.0.store.save(&next)?;
        state.document = next;
        if let Some(active) = state.active.get(&id) {
            active.transfer.cancel();
        }
        Ok(())
    }

    pub fn stop_sharing(&self, id: u64) -> Result<()> {
        let mut state = self.0.state.lock().expect("queue state");
        ensure!(!state.shutting_down, "the queue is closing");
        let mut next = state.document.clone();
        let job = find(&mut next, id)?;
        job.peer.upload_during = false;
        job.peer.seed_after = false;
        self.0.store.save(&next)?;
        state.document = next;
        if let Some(active) = state.active.get(&id) {
            active.sharing.cancel();
        }
        Ok(())
    }

    pub fn remove(&self, id: u64) -> Result<()> {
        self.change(|document| {
            let job = find(document, id)?;
            ensure!(
                !matches!(job.status, Status::Running | Status::Pausing),
                "pause the job before removing it"
            );
            document.jobs.retain(|job| job.id != id);
            Ok(())
        })?;
        self.0
            .state
            .lock()
            .expect("queue state")
            .progress
            .remove(&id);
        Ok(())
    }

    /// Close the desktop. By default, checkpoint workers and stop. When the
    /// user opted in, drain the existing queue before the process exits.
    pub async fn close(&self) -> Result<()> {
        let background = self.snapshot().settings.background;
        if !background {
            let mut state = self.0.state.lock().expect("queue state");
            state.shutting_down = true;
            for active in state.active.values() {
                active.transfer.cancel();
            }
            for job in &mut state.document.jobs {
                job.status = match job.status {
                    Status::Queued => Status::Paused,
                    Status::Running => Status::Pausing,
                    status => status,
                };
            }
        }
        loop {
            let wait = self.0.finished.notified();
            {
                let mut state = self.0.state.lock().expect("queue state");
                if state.active.is_empty()
                    && !(background
                        && state
                            .document
                            .jobs
                            .iter()
                            .any(|job| job.status == Status::Queued))
                {
                    state.shutting_down = true;
                    let mut owner = self.0.store.lock.lock().expect("queue ownership");
                    if owner.is_some() {
                        self.0.store.save(&state.document)?;
                        owner.take();
                    }
                    if let Some(error) = &state.notice {
                        anyhow::bail!("{error}");
                    }
                    return Ok(());
                }
            }
            wait.await;
        }
    }

    fn change(&self, update: impl FnOnce(&mut Document) -> Result<()>) -> Result<()> {
        let mut state = self.0.state.lock().expect("queue state");
        ensure!(!state.shutting_down, "the queue is closing");
        let mut next = state.document.clone();
        update(&mut next)?;
        self.0.store.save(&next)?;
        state.document = next;
        Ok(())
    }

    fn pump(&self) {
        let mut state = self.0.state.lock().expect("queue state");
        if state.shutting_down {
            return;
        }
        let slots = state.document.settings.limits.unwrap_or_default().requests;
        while state.active.len() < slots {
            let Some(next) = state
                .document
                .jobs
                .iter_mut()
                .find(|job| job.status == Status::Queued)
            else {
                break;
            };
            let id = next.id;
            let job = match next.job() {
                Ok(job) => job,
                Err(error) => {
                    next.status = Status::Failed;
                    next.detail = Some(error.to_string());
                    continue;
                }
            };
            next.status = Status::Running;
            let stop = CancellationToken::new();
            let sharing = stop.child_token();
            state.active.insert(
                id,
                Active {
                    transfer: stop.clone(),
                    sharing: sharing.clone(),
                },
            );
            let queue = self.clone();
            let engine = Arc::clone(&state.engine);
            self.0.runtime.spawn(async move {
                let report = |progress| {
                    queue
                        .0
                        .state
                        .lock()
                        .expect("queue state")
                        .progress
                        .insert(id, progress);
                };
                let result = engine
                    .fetch_with_peer_control(job, &stop, &sharing, slots.min(2), &report)
                    .await;
                queue.complete(id, result);
            });
        }
    }

    fn complete(&self, id: u64, result: Result<crate::Receipt>) {
        {
            let mut state = self.0.state.lock().expect("queue state");
            state.active.remove(&id);
            if let Some(progress) = state.progress.get_mut(&id) {
                progress.peer_listener = None;
                if let Ok(receipt) = &result {
                    progress.peer_bytes = receipt.peer_bytes;
                    progress.uploaded_bytes = receipt.uploaded_bytes;
                    progress.sources.clone_from(&receipt.sources);
                }
            }
            if let Ok(job) = find(&mut state.document, id) {
                let (status, detail) = match result {
                    Ok(receipt) => {
                        job.length = Some(receipt.bytes);
                        let verification = if receipt.sha256_verified {
                            "SHA-256 verified"
                        } else if receipt.piece_hashes_verified {
                            "Piece hashes verified"
                        } else {
                            "Transport checks"
                        };
                        (Status::Completed, Some(verification.to_owned()))
                    }
                    Err(error) if error.is::<Cancelled>() => (Status::Paused, None),
                    Err(error) => (Status::Failed, Some(format!("{error:#}"))),
                };
                job.status = status;
                job.detail = detail;
            }
            if let Err(error) = self.0.store.save(&state.document) {
                state.notice = Some(format!("Could not save the queue: {error:#}"));
            }
        }
        self.pump();
        self.0.finished.notify_one();
    }
}

fn find(document: &mut Document, id: u64) -> Result<&mut SavedJob> {
    document
        .jobs
        .iter_mut()
        .find(|job| job.id == id)
        .context("job does not exist")
}

fn normalize_destination(path: &Path) -> Result<PathBuf> {
    let name = path
        .file_name()
        .context("destination requires a file name")?;
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    Ok(parent
        .canonicalize()
        .context("destination directory")?
        .join(name))
}
