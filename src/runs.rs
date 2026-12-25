//! Live status for every running transfer, as plain files.
//!
//! Each invocation that moves bytes owns one JSON file under `<state>/runs/` and rewrites
//! it atomically about once a second. Anything that wants to show transfers (bare
//! `synkrisis`, the desktop) reads the directory. There is no service to start or attach
//! to, so a view can't come up empty because a process wasn't running. A file whose
//! writer is gone, without having finished, reads as interrupted.

use std::{
    collections::VecDeque,
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::{Cancelled, Job, Phase, Progress, Receipt};

const VERSION: u8 = 1;
const WRITE_EVERY: Duration = Duration::from_secs(1);
/// Rate is measured over this trailing window.
const RATE_WINDOW: Duration = Duration::from_secs(5);
/// Finished and interrupted runs stay listed this long.
const KEEP: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Queued,
    Probing,
    Transferring,
    Verifying,
    Seeding,
    Done,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RunJob {
    #[serde(default)]
    pub uploaded_bytes: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sources: Vec<crate::SourceProgress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub piece_map: Option<crate::pieces::Map>,
    pub destination: PathBuf,
    pub state: State,
    pub bytes: u64,
    pub reused_bytes: u64,
    pub total: Option<u64>,
    pub bytes_per_second: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Run {
    pub version: u8,
    pub pid: u32,
    pub name: String,
    pub started: u64,
    pub updated: u64,
    pub finished: bool,
    pub jobs: Vec<RunJob>,
}

impl Run {
    pub fn bytes(&self) -> u64 {
        self.jobs.iter().map(|job| job.bytes).sum()
    }

    pub fn total(&self) -> Option<u64> {
        self.jobs.iter().map(|job| job.total).sum()
    }

    pub fn bytes_per_second(&self) -> u64 {
        self.jobs.iter().map(|job| job.bytes_per_second).sum()
    }
}

/// A run as a reader sees it.
#[derive(Clone, Debug)]
pub struct Listed {
    pub run: Run,
    /// The writer is gone and never marked the run finished.
    pub interrupted: bool,
}

impl Listed {
    /// Finished, with every job done.
    pub fn complete(&self) -> bool {
        self.run.finished && self.run.jobs.iter().all(|job| job.state == State::Done)
    }
}

pub fn directory(state: &Path) -> PathBuf {
    state.join("runs")
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Every run on record, newest first. Prunes finished and interrupted runs past `KEEP`.
pub fn list(state: &Path) -> Result<Vec<Listed>> {
    let directory = directory(state);
    let entries = match fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error).context("read the runs directory"),
    };
    let mut runs = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let Ok(content) = fs::read(&path) else {
            continue;
        };
        let Ok(run) = serde_json::from_slice::<Run>(&content) else {
            continue;
        };
        let interrupted = !run.finished && !alive(run.pid);
        if (run.finished || interrupted) && now().saturating_sub(run.updated) > KEEP.as_secs() {
            let _ = fs::remove_file(&path);
            continue;
        }
        runs.push(Listed { run, interrupted });
    }
    runs.sort_by(|a, b| b.run.started.cmp(&a.run.started));
    // A run cut short is only news until a later run picks up all of its files.
    let mut covered = std::collections::HashSet::new();
    runs.retain(|listed| {
        let superseded = listed.run.jobs.iter().all(|job| job.state != State::Done)
            && !listed.run.jobs.is_empty()
            && (listed.interrupted || listed.run.finished)
            && listed
                .run
                .jobs
                .iter()
                .all(|job| covered.contains(&job.destination));
        covered.extend(listed.run.jobs.iter().map(|job| job.destination.clone()));
        !superseded
    });
    Ok(runs)
}

#[cfg(target_os = "linux")]
pub fn alive(pid: u32) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

#[cfg(all(unix, not(target_os = "linux")))]
pub fn alive(pid: u32) -> bool {
    // Signal 0 checks existence without delivering anything.
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

#[cfg(not(unix))]
pub fn alive(_pid: u32) -> bool {
    // Without a cheap liveness check, trust the writer's heartbeat.
    true
}

struct Rate {
    samples: VecDeque<(Instant, u64)>,
}

impl Rate {
    fn observe(&mut self, bytes: u64) -> u64 {
        let at = Instant::now();
        self.samples.push_back((at, bytes));
        while self
            .samples
            .front()
            .is_some_and(|(then, _)| at.duration_since(*then) > RATE_WINDOW)
        {
            self.samples.pop_front();
        }
        let (then, first) = self.samples.front().copied().unwrap_or((at, bytes));
        let seconds = at.duration_since(then).as_secs_f64();
        if seconds < 0.25 {
            return 0;
        }
        (bytes.saturating_sub(first) as f64 / seconds) as u64
    }
}

struct Inner {
    run: Run,
    rates: Vec<Rate>,
    written: Option<Instant>,
    warned: bool,
}

/// The writer side: one per invocation. Never fails the transfer; a status file that
/// can't be written is reported once and then skipped.
pub struct Recorder {
    path: PathBuf,
    inner: Mutex<Inner>,
}

impl Recorder {
    pub fn start(state: &Path, name: String, jobs: &[Job]) -> Result<Self> {
        let directory = directory(state);
        fs::create_dir_all(&directory).context("create the runs directory")?;
        let cwd = std::env::current_dir()?;
        let started = now();
        let pid = std::process::id();
        let run = Run {
            version: VERSION,
            pid,
            name,
            started,
            updated: started,
            finished: false,
            jobs: jobs
                .iter()
                .map(|job| RunJob {
                    uploaded_bytes: 0,
                    sources: vec![],
                    piece_map: None,
                    destination: if job.destination.is_relative() {
                        cwd.join(&job.destination)
                    } else {
                        job.destination.clone()
                    },
                    state: State::Queued,
                    bytes: 0,
                    reused_bytes: 0,
                    total: job.length,
                    bytes_per_second: 0,
                    verified: None,
                    error: None,
                })
                .collect(),
        };
        let recorder = Self {
            path: directory.join(format!("{started}-{pid}.json")),
            inner: Mutex::new(Inner {
                rates: jobs
                    .iter()
                    .map(|_| Rate {
                        samples: VecDeque::new(),
                    })
                    .collect(),
                run,
                written: None,
                warned: false,
            }),
        };
        recorder.flush(true);
        Ok(recorder)
    }

    /// The run as it stands, for a live terminal line.
    pub fn snapshot(&self) -> Run {
        self.inner.lock().expect("run status").run.clone()
    }

    pub fn progress(&self, index: usize, progress: &Progress) {
        {
            let mut inner = self.inner.lock().expect("run status");
            let rate = inner.rates[index].observe(progress.bytes);
            let job = &mut inner.run.jobs[index];
            job.state = match progress.phase {
                Phase::Probing => State::Probing,
                Phase::Transferring => State::Transferring,
                Phase::Verifying => State::Verifying,
                Phase::Seeding => State::Seeding,
            };
            if progress.piece_map.is_some() || progress.phase != Phase::Seeding {
                job.piece_map.clone_from(&progress.piece_map);
            }
            job.uploaded_bytes = progress.uploaded_bytes;
            job.sources.clone_from(&progress.sources);
            job.bytes = progress.bytes;
            job.reused_bytes = progress.reused_bytes;
            job.total = progress.total.or(job.total);
            job.bytes_per_second = rate;
        }
        self.flush(false);
    }

    pub fn finished(&self, index: usize, result: &Result<Receipt>) {
        {
            let mut inner = self.inner.lock().expect("run status");
            let job = &mut inner.run.jobs[index];
            job.bytes_per_second = 0;
            match result {
                Ok(receipt) => {
                    job.state = State::Done;
                    job.uploaded_bytes = receipt.uploaded_bytes;
                    job.sources.clone_from(&receipt.sources);
                    job.bytes = receipt.bytes;
                    job.reused_bytes = receipt.reused_bytes;
                    job.total = Some(receipt.bytes);
                    job.verified = Some(receipt.sha256_verified || receipt.piece_hashes_verified);
                }
                Err(error) if error.is::<Cancelled>() => job.state = State::Cancelled,
                Err(error) => {
                    job.state = State::Failed;
                    job.error = Some(format!("{error:#}"));
                }
            }
        }
        self.flush(true);
    }

    fn close(&self) {
        {
            let mut inner = self.inner.lock().expect("run status");
            inner.run.finished = true;
            for job in &mut inner.run.jobs {
                if !matches!(job.state, State::Done | State::Failed) {
                    job.state = State::Cancelled;
                    job.bytes_per_second = 0;
                }
            }
        }
        self.flush(true);
    }

    fn flush(&self, force: bool) {
        let mut inner = self.inner.lock().expect("run status");
        if !force && inner.written.is_some_and(|at| at.elapsed() < WRITE_EVERY) {
            return;
        }
        inner.written = Some(Instant::now());
        inner.run.updated = now();
        let result = serde_json::to_vec(&inner.run)
            .map_err(anyhow::Error::from)
            .and_then(|content| {
                let staging = self.path.with_extension("json.next");
                fs::write(&staging, content)?;
                fs::rename(&staging, &self.path)?;
                Ok(())
            });
        if let Err(error) = result
            && !std::mem::replace(&mut inner.warned, true)
        {
            eprintln!("synkrisis: could not write live status: {error:#}");
        }
    }
}

/// Dropping the recorder marks the run finished, on every exit path including errors and
/// Ctrl+C. Jobs that never reported an outcome were cut short. Only a killed process
/// leaves a run unfinished, and readers show that as interrupted.
impl Drop for Recorder {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unfinished_run_whose_writer_died_reads_as_interrupted() {
        let state = std::env::temp_dir().join(format!("synkrisis-runs-{}", std::process::id()));
        fs::create_dir_all(directory(&state)).unwrap();
        let mut gone = std::process::Command::new("true").spawn().unwrap();
        let dead = gone.id();
        gone.wait().unwrap();
        for (pid, name) in [(dead, "killed"), (std::process::id(), "live")] {
            let run = Run {
                version: VERSION,
                pid,
                name: name.into(),
                started: now(),
                updated: now(),
                finished: false,
                jobs: Vec::new(),
            };
            fs::write(
                directory(&state).join(format!("{name}.json")),
                serde_json::to_vec(&run).unwrap(),
            )
            .unwrap();
        }
        let listed = list(&state).unwrap();
        fs::remove_dir_all(&state).unwrap();
        let interrupted = |name: &str| {
            listed
                .iter()
                .find(|listed| listed.run.name == name)
                .unwrap()
                .interrupted
        };
        assert!(interrupted("killed"));
        assert!(!interrupted("live"));
    }
}
