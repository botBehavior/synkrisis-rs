//! Same-user desktop queue control over a Unix socket or Windows named pipe.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use interprocess::local_socket::{
    ListenerOptions,
    tokio::{Stream, prelude::*},
};
use reqwest::Url;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::Semaphore,
    task::JoinSet,
};

use crate::{
    Job, PieceHashes,
    queue::{Queue, Snapshot},
};

#[cfg(windows)]
mod windows;

const PROTOCOL: u8 = 1;
const MAX_PACKET: usize = 16 * 1024 * 1024;
const CALL_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Transfer {
    pub sources: Vec<String>,
    pub destination: PathBuf,
    pub length: Option<u64>,
    pub sha256: Option<String>,
    pub pieces: Option<PieceHashes>,
    #[serde(default)]
    pub peer: crate::peer::Config,
    /// A regex restricting a torrent source to matching files. The HTTP engine
    /// ignores it today; torrent routing through the queue is its consumer.
    #[serde(default)]
    pub only: Option<String>,
}

impl From<Job> for Transfer {
    fn from(job: Job) -> Self {
        Self {
            sources: job
                .sources
                .into_iter()
                .map(|source| source.into())
                .collect(),
            destination: job.destination,
            length: job.length,
            sha256: job.sha256,
            pieces: job.pieces,
            peer: job.peer,
            only: None,
        }
    }
}

impl Transfer {
    fn job(self) -> Result<Job> {
        Ok(Job {
            sources: self
                .sources
                .iter()
                .map(|url| url.parse())
                .collect::<Result<_, _>>()?,
            destination: self.destination,
            length: self.length,
            sha256: self.sha256,
            pieces: self.pieces,
            peer: self.peer,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Status,
    Add { jobs: Vec<Transfer> },
    Pause { id: u64 },
    Resume { id: u64, source: Option<String> },
    StopSharing { id: u64 },
    Remove { id: u64 },
    SetLimits { limits: crate::Options },
    SetBackground { enabled: bool },
    SetCliAccess { enabled: bool },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "request", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Attach {
        version: u8,
    },
    Desktop {
        version: u8,
        lease: String,
        operation: Operation,
    },
    Cli {
        version: u8,
        operation: Operation,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "reply", rename_all = "snake_case")]
enum Reply {
    Attached { lease: String },
    Snapshot { state: Snapshot },
    Error { message: String },
}

pub struct DesktopClient {
    root: PathBuf,
    lease: String,
    _session: Stream,
}

impl DesktopClient {
    pub async fn attach(root: PathBuf) -> Result<Self> {
        let mut session = connect(&root).await?;
        let reply = tokio::time::timeout(CALL_TIMEOUT, async {
            send(&mut session, &Request::Attach { version: PROTOCOL }).await?;
            receive::<Reply>(&mut session).await
        })
        .await
        .context("desktop attach timed out")??;
        match reply {
            Reply::Attached { lease } => Ok(Self {
                root,
                lease,
                _session: session,
            }),
            Reply::Error { message } => Err(anyhow::Error::msg(message)),
            Reply::Snapshot { .. } => bail!("unexpected attach response"),
        }
    }

    pub async fn call(&self, operation: Operation) -> Result<Snapshot> {
        call(
            &self.root,
            Request::Desktop {
                version: PROTOCOL,
                lease: self.lease.clone(),
                operation,
            },
        )
        .await
    }
}

pub async fn cli_call(root: &Path, operation: Operation) -> Result<Snapshot> {
    call(
        root,
        Request::Cli {
            version: PROTOCOL,
            operation,
        },
    )
    .await
}

async fn call(root: &Path, request: Request) -> Result<Snapshot> {
    tokio::time::timeout(CALL_TIMEOUT, async {
        let mut stream = connect(root).await?;
        send(&mut stream, &request).await?;
        match receive::<Reply>(&mut stream).await? {
            Reply::Snapshot { state } => Ok(state),
            Reply::Error { message } => Err(anyhow::Error::msg(message)),
            Reply::Attached { .. } => bail!("unexpected desktop response"),
        }
    })
    .await
    .context("desktop request timed out")?
}

pub fn default_state_dir() -> Result<PathBuf> {
    directories::ProjectDirs::from("", "", "Synkrisis")
        .map(|dirs| dirs.data_local_dir().to_owned())
        .context("could not locate a private state directory")
}

async fn connect(root: &Path) -> Result<Stream> {
    let stream = Stream::connect(endpoint(root)?)
        .await
        .context("no active Synkrisis desktop queue")?;
    #[cfg(unix)]
    same_user(&stream)?;
    #[cfg(windows)]
    windows::validate_owner(&stream)?;
    Ok(stream)
}

#[cfg(unix)]
fn same_user(stream: &Stream) -> Result<()> {
    use interprocess::local_socket::traits::StreamCommon;
    // SAFETY: geteuid has no caller-provided arguments.
    let uid = unsafe { libc::geteuid() };
    ensure!(
        stream.peer_creds()?.euid() == Some(uid),
        "desktop endpoint belongs to another user"
    );
    Ok(())
}

fn endpoint(root: &Path) -> Result<interprocess::local_socket::Name<'static>> {
    let root = root.canonicalize().context("desktop state directory")?;
    #[cfg(unix)]
    {
        use interprocess::local_socket::{GenericFilePath, ToFsName};
        Ok(root
            .join("control.sock")
            .into_os_string()
            .to_fs_name::<GenericFilePath>()?)
    }
    #[cfg(windows)]
    {
        use interprocess::local_socket::{GenericNamespaced, ToNsName};
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(root.as_os_str().to_string_lossy().to_lowercase());
        Ok(format!("Synkrisis-{digest:x}").to_ns_name::<GenericNamespaced>()?)
    }
}

// The caller holds the queue lock before removing a stale socket. The Unix
// directory is private; on Windows the named pipe DACL restricts access to
// its owner. The pipe transport rejects remote connections.
fn listen(root: &Path) -> Result<interprocess::local_socket::tokio::Listener> {
    let options = ListenerOptions::new().name(endpoint(root)?);
    #[cfg(unix)]
    let options = {
        use std::os::unix::fs::FileTypeExt;
        let socket = root.join("control.sock");
        match std::fs::symlink_metadata(&socket) {
            Ok(metadata) => {
                ensure!(
                    metadata.file_type().is_socket(),
                    "desktop endpoint is not a socket"
                );
                std::fs::remove_file(socket)?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        options
    };
    #[cfg(windows)]
    let options = {
        use interprocess::os::windows::local_socket::ListenerOptionsExt;
        options.security_descriptor(windows::descriptor()?)
    };
    Ok(options.create_tokio()?)
}

#[derive(Default)]
struct Sessions {
    leases: HashSet<String>,
    stopped: bool,
    last_disconnect: Option<Instant>,
}

type SharedSessions = Arc<Mutex<Sessions>>;

struct Lease {
    sessions: SharedSessions,
    key: String,
}

impl Lease {
    fn create(sessions: &SharedSessions) -> Result<Self> {
        let mut bytes = [0u8; 24];
        getrandom::fill(&mut bytes)
            .map_err(|error| anyhow::anyhow!("random desktop session: {error}"))?;
        let key = bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let mut state = sessions.lock().expect("desktop session state");
        ensure!(!state.stopped, "desktop queue is closing");
        ensure!(
            state.leases.insert(key.clone()),
            "desktop session collision"
        );
        Ok(Self {
            sessions: Arc::clone(sessions),
            key,
        })
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.sessions.lock().expect("desktop session state");
        state.leases.remove(&self.key);
        if state.leases.is_empty() {
            state.last_disconnect = Some(Instant::now());
        }
    }
}

/// Own the queue until the last desktop disconnects and the configured
/// background behavior permits exit.
pub async fn serve(root: &Path, queue: Queue) -> Result<()> {
    let listener = listen(root)?;
    let sessions = SharedSessions::default();
    let mut tasks = JoinSet::new();
    let capacity = Arc::new(Semaphore::new(24));
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let started = Instant::now();
    loop {
        tokio::select! {
            incoming = listener.accept() => {
                let stream = incoming?;
                if let Ok(permit) = Arc::clone(&capacity).try_acquire_owned() {
                    let queue = queue.clone();
                    let sessions = Arc::clone(&sessions);
                    tasks.spawn(async move {
                        let _permit = permit;
                        let _ = serve_client(stream, &queue, &sessions).await;
                    });
                }
            }
            _ = tasks.join_next(), if !tasks.is_empty() => {}
            _ = tick.tick() => {
                let mut state = sessions.lock().expect("desktop session state");
                let expired = state.last_disconnect.map_or_else(
                    || started.elapsed() >= Duration::from_secs(5),
                    |last| last.elapsed() >= Duration::from_millis(400),
                );
                if state.leases.is_empty() && expired
                    && !(queue.snapshot().settings.background && queue.is_busy())
                {
                    state.stopped = true;
                    break;
                }
            }
        }
    }
    drop(listener);
    tasks.shutdown().await;
    queue.close().await
}

async fn serve_client(mut stream: Stream, queue: &Queue, sessions: &SharedSessions) -> Result<()> {
    #[cfg(unix)]
    same_user(&stream)?;
    let request: Request = tokio::time::timeout(CALL_TIMEOUT, receive(&mut stream)).await??;
    if let Request::Attach { version: PROTOCOL } = request {
        match Lease::create(sessions) {
            Ok(lease) => {
                tokio::time::timeout(
                    CALL_TIMEOUT,
                    send(
                        &mut stream,
                        &Reply::Attached {
                            lease: lease.key.clone(),
                        },
                    ),
                )
                .await??;
                // The desktop owns this connection for the lifetime of its window.
                let mut byte = [0; 1];
                let _ = stream.read(&mut byte).await;
                return Ok(());
            }
            Err(error) => {
                return tokio::time::timeout(
                    CALL_TIMEOUT,
                    send(
                        &mut stream,
                        &Reply::Error {
                            message: error.to_string(),
                        },
                    ),
                )
                .await?;
            }
        }
    }
    let reply = match execute(request, queue, sessions) {
        Ok(state) => Reply::Snapshot { state },
        Err(error) => Reply::Error {
            message: format!("{error:#}"),
        },
    };
    tokio::time::timeout(CALL_TIMEOUT, send(&mut stream, &reply)).await?
}

fn execute(request: Request, queue: &Queue, sessions: &SharedSessions) -> Result<Snapshot> {
    let state = sessions.lock().expect("desktop session state");
    ensure!(!state.stopped, "desktop queue is closing");
    let (operation, desktop) = match request {
        Request::Desktop {
            version: PROTOCOL,
            lease,
            operation,
        } => {
            ensure!(state.leases.contains(&lease), "desktop session expired");
            (operation, true)
        }
        Request::Cli {
            version: PROTOCOL,
            operation,
        } => {
            ensure!(
                queue.snapshot().settings.cli_access,
                "CLI access is disabled in desktop settings"
            );
            (operation, false)
        }
        _ => bail!("unsupported desktop control protocol"),
    };
    match operation {
        Operation::Status => {}
        Operation::Add { jobs } => {
            queue.add(jobs.into_iter().map(Transfer::job).collect::<Result<_>>()?)?
        }
        Operation::Pause { id } => queue.pause(id)?,
        Operation::Resume { id, source } => {
            let source = source.as_ref().map(|url| url.parse::<Url>()).transpose()?;
            queue.resume(id, source)?;
        }
        Operation::Remove { id } => queue.remove(id)?,
        Operation::StopSharing { id } => queue.stop_sharing(id)?,
        Operation::SetLimits { limits } => {
            ensure!(desktop, "change transfer limits in the desktop settings");
            queue.set_limits(limits)?;
        }
        Operation::SetBackground { enabled } => {
            ensure!(
                desktop,
                "change background operation in the desktop settings"
            );
            queue.set_background(enabled)?;
        }
        Operation::SetCliAccess { enabled } => {
            ensure!(desktop, "change CLI access in the desktop settings");
            queue.set_cli_access(enabled)?;
        }
    }
    Ok(queue.snapshot())
}

async fn send(stream: &mut (impl AsyncWrite + Unpin), message: &impl Serialize) -> Result<()> {
    let packet = serde_json::to_vec(message)?;
    ensure!(
        packet.len() <= MAX_PACKET,
        "desktop control packet is too large"
    );
    stream.write_u32(packet.len() as u32).await?;
    stream.write_all(&packet).await?;
    stream.flush().await?;
    Ok(())
}

async fn receive<T: DeserializeOwned>(stream: &mut (impl AsyncRead + Unpin)) -> Result<T> {
    let len = stream.read_u32().await? as usize;
    ensure!(
        (1..=MAX_PACKET).contains(&len),
        "invalid desktop control packet size"
    );
    let mut packet = vec![0; len];
    stream.read_exact(&mut packet).await?;
    Ok(serde_json::from_slice(&packet)?)
}
