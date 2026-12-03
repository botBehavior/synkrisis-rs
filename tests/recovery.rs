use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering::Relaxed},
    },
    thread,
    time::{Duration, Instant},
};

use synkrisis::{CancellationToken, Engine, Job, Options, Phase};

const ORIGINAL: &[u8] = b"abcdefghijklmnopqrstuvwx";
const CHANGED: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWX";
static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = std::env::var_os("SYNKRISIS_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let path = root.join(format!(
            "synkrisis-recovery-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[repr(u8)]
#[derive(Clone, Copy)]
enum Fault {
    None,
    Disconnect,
    IncorrectRange,
    ShortRange,
    Hold,
    UnboundedStream,
    Unsatisfiable,
    Throttled,
}

struct Origin {
    url: reqwest::Url,
    fault: Arc<AtomicU8>,
    changed: Arc<AtomicBool>,
    requests: Arc<Mutex<Vec<(usize, usize)>>>,
    stop: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Origin {
    fn start(fault: Fault) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let fault = Arc::new(AtomicU8::new(fault as u8));
        let changed = Arc::new(AtomicBool::new(false));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let worker = {
            let (fault, changed, requests, stop) = (
                Arc::clone(&fault),
                Arc::clone(&changed),
                Arc::clone(&requests),
                Arc::clone(&stop),
            );
            thread::spawn(move || {
                while !stop.load(Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let _ = respond(stream, &fault, &changed, &requests);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2))
                        }
                        Err(error) => panic!("{error}"),
                    }
                }
            })
        };
        Self {
            url: format!("http://{address}/artifact").parse().unwrap(),
            fault,
            changed,
            requests,
            stop,
            worker: Some(worker),
        }
    }

    fn job(&self, destination: &Path) -> Job {
        Job {
            sources: vec![self.url.clone()],
            destination: destination.to_owned(),
            length: Some(ORIGINAL.len() as u64),
            sha256: None,
            pieces: None,
            peer: Default::default(),
        }
    }

    fn set(&self, fault: Fault) {
        self.fault.store(fault as u8, Relaxed);
    }
}

impl Drop for Origin {
    fn drop(&mut self) {
        self.set(Fault::None);
        self.stop.store(true, Relaxed);
        self.worker.take().unwrap().join().unwrap();
    }
}

fn respond(
    mut stream: TcpStream,
    fault: &AtomicU8,
    changed: &AtomicBool,
    requests: &Mutex<Vec<(usize, usize)>>,
) -> std::io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    let mut reader = BufReader::new(&stream);
    let mut range = (0, 0);
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 || header == "\r\n" {
            break;
        }
        if let Some(value) = header.to_ascii_lowercase().strip_prefix("range: bytes=") {
            let (start, end) = value.trim().split_once('-').unwrap();
            range = (start.parse().unwrap(), end.parse().unwrap());
        }
    }
    let initial = fault.load(Relaxed);
    if initial == Fault::UnboundedStream as u8 {
        return stream.write_all(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n0\r\n\r\n",
        );
    }
    requests.lock().unwrap().push(range);
    let (start, end) = range;
    if end != 0 && initial == Fault::Hold as u8 {
        let start = Instant::now();
        while fault.load(Relaxed) == Fault::Hold as u8 && start.elapsed() < Duration::from_secs(8) {
            thread::sleep(Duration::from_millis(10));
        }
    }
    if start >= 8 && initial == Fault::Disconnect as u8 {
        return Ok(());
    }
    if start >= 8 && initial == Fault::Unsatisfiable as u8 {
        return stream.write_all(b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */8\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    }
    if start >= 8 && initial == Fault::Throttled as u8 {
        fault.store(Fault::None as u8, Relaxed);
        return stream.write_all(
            b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
    }
    let etag = if changed.load(Relaxed) {
        "changed"
    } else {
        "original"
    };
    let data = if changed.load(Relaxed) {
        CHANGED
    } else {
        ORIGINAL
    };
    let claimed = if start >= 8 && initial == Fault::IncorrectRange as u8 {
        (0, end - start)
    } else {
        (start, end)
    };
    write!(
        stream,
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {}-{}/{}\r\nContent-Length: {}\r\nETag: \"{etag}\"\r\nConnection: close\r\n\r\n",
        claimed.0,
        claimed.1,
        data.len(),
        end - start + 1
    )?;
    let actual_end = if start >= 8 && initial == Fault::ShortRange as u8 {
        end - 1
    } else {
        end
    };
    stream.write_all(&data[start..=actual_end])
}

fn engine() -> Engine {
    Engine::new(Options {
        requests: 1,
        piece_bytes: 8,
        timeout: Duration::from_secs(3),
        ..Options::default()
    })
    .unwrap()
}

#[tokio::test]
async fn changed_strong_validator_discards_incompatible_ranges() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let origin = Origin::start(Fault::Disconnect);
    assert!(engine().fetch(origin.job(&destination)).await.is_err());
    assert!(!destination.exists());

    origin.changed.store(true, Relaxed);
    origin.set(Fault::None);
    origin.requests.lock().unwrap().clear();
    let receipt = engine().fetch(origin.job(&destination)).await.unwrap();
    assert_eq!(receipt.reused_bytes, 0);
    assert!(origin.requests.lock().unwrap().contains(&(0, 7)));
    assert_eq!(fs::read(destination).unwrap(), CHANGED);
}

#[tokio::test]
async fn rejected_ranges_never_advance_the_checkpoint() {
    for fault in [
        Fault::IncorrectRange,
        Fault::ShortRange,
        Fault::Unsatisfiable,
    ] {
        let scratch = Scratch::new();
        let destination = scratch.0.join("artifact");
        let origin = Origin::start(fault);
        assert!(engine().fetch(origin.job(&destination)).await.is_err());
        assert!(!destination.exists());
        origin.set(Fault::None);
        origin.requests.lock().unwrap().clear();

        let receipt = engine().fetch(origin.job(&destination)).await.unwrap();
        assert_eq!(receipt.reused_bytes, 8);
        assert!(!origin.requests.lock().unwrap().contains(&(0, 7)));
        assert!(origin.requests.lock().unwrap().contains(&(8, 15)));
        assert_eq!(fs::read(destination).unwrap(), ORIGINAL);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_writer_cannot_replace_the_active_transfer() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let origin = Origin::start(Fault::Hold);
    let first = origin.job(&destination);
    let (ready, mut started) = tokio::sync::mpsc::unbounded_channel();
    let owner = tokio::spawn(async move {
        engine()
            .fetch_with(first, &CancellationToken::new(), 1, &|progress| {
                if progress.phase == Phase::Transferring {
                    let _ = ready.send(());
                }
            })
            .await
    });
    tokio::time::timeout(Duration::from_secs(6), started.recv())
        .await
        .unwrap()
        .unwrap();
    let contender = engine().fetch(origin.job(&destination)).await.unwrap_err();
    origin.set(Fault::None);
    assert!(format!("{contender:#}").contains("destination is in use"));
    owner.await.unwrap().unwrap();
    assert_eq!(fs::read(destination).unwrap(), ORIGINAL);
}

#[tokio::test]
async fn out_of_space_preflight_preserves_an_existing_checkpoint() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let origin = Origin::start(Fault::Disconnect);
    assert!(engine().fetch(origin.job(&destination)).await.is_err());

    let state = scratch.0.join("artifact.synkrisis-state");
    let part = scratch.0.join("artifact.synkrisis-part");
    let saved_state = fs::read(&state).unwrap();
    let saved_bytes = fs::read(&part).unwrap();
    let oversized = Origin::start(Fault::UnboundedStream);
    let mut job = oversized.job(&destination);
    job.length = Some(u64::MAX);
    let error = engine().fetch(job).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::StorageFull
    );
    assert_eq!(fs::read(state).unwrap(), saved_state);
    assert_eq!(fs::read(part).unwrap(), saved_bytes);
    assert!(!destination.exists());

    origin.set(Fault::None);
    assert_eq!(
        engine()
            .fetch(origin.job(&destination))
            .await
            .unwrap()
            .reused_bytes,
        8
    );
}

#[tokio::test]
async fn ranged_retry_respects_the_origins_retry_after() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let origin = Origin::start(Fault::Throttled);
    let start = Instant::now();
    let receipt = engine().fetch(origin.job(&destination)).await.unwrap();
    assert!(start.elapsed() >= Duration::from_secs(1));
    assert_eq!(receipt.bytes, ORIGINAL.len() as u64);
    assert_eq!(fs::read(destination).unwrap(), ORIGINAL);
    assert_eq!(
        origin
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|range| **range == (8, 15))
            .count(),
        2
    );
}
