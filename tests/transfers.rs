use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};

use sha2::{Digest, Sha256};
use synkrisis::{Engine, Job, Options};

const DATA: &[u8] = b"verified data across several pieces";
static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = std::env::var_os("SYNKRISIS_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let dir = root.join(format!(
            "synkrisis-transfer-{}-{}",
            std::process::id(),
            NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

struct Fixture {
    url: reqwest::Url,
    fail_after_first_piece: Arc<AtomicBool>,
    corrupt: Arc<AtomicBool>,
    /// Range requests past the first piece answered 429 before the fixture serves again.
    throttle: Arc<AtomicU64>,
    requests: Arc<Mutex<Vec<(usize, usize)>>>,
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Fixture {
    fn new(segmented: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let fail_after_first_piece = Arc::new(AtomicBool::new(false));
        let corrupt = Arc::new(AtomicBool::new(false));
        let throttle = Arc::new(AtomicU64::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let serve = {
            let fail = Arc::clone(&fail_after_first_piece);
            let corrupt = Arc::clone(&corrupt);
            let throttle = Arc::clone(&throttle);
            let requests = Arc::clone(&requests);
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let _ =
                                respond(stream, segmented, &fail, &corrupt, &throttle, &requests);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(error) => panic!("{error}"),
                    }
                }
            })
        };
        Self {
            url: format!("http://{address}/file").parse().unwrap(),
            fail_after_first_piece,
            corrupt,
            throttle,
            requests,
            stop,
            thread: Some(serve),
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap();
    }
}

fn respond(
    mut stream: TcpStream,
    segmented: bool,
    fail: &AtomicBool,
    corrupt: &AtomicBool,
    throttle: &AtomicU64,
    requests: &Mutex<Vec<(usize, usize)>>,
) -> std::io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    let mut reader = BufReader::new(&stream);
    let mut range = None;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" {
            break;
        }
        if let Some(bounds) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
            let (start, end) = bounds.trim().split_once('-').unwrap();
            range = Some((
                start.parse::<usize>().unwrap(),
                end.parse::<usize>().unwrap(),
            ));
        }
    }
    if let Some((start, end)) = range.filter(|_| segmented) {
        requests.lock().unwrap().push((start, end));
        if start >= 8
            && throttle.load(Ordering::Relaxed) > 0
            && throttle.fetch_sub(1, Ordering::Relaxed) > 0
        {
            return stream.write_all(
                b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
        if start >= 8 && fail.load(Ordering::Relaxed) {
            return stream.write_all(
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
        write!(
            stream,
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nETag: \"fixture\"\r\nConnection: close\r\n\r\n",
            DATA.len(),
            end - start + 1,
        )?;
        if start == 16 && corrupt.load(Ordering::Relaxed) {
            let mut garbage = DATA[start..=end].to_vec();
            garbage[0] ^= 1;
            return stream.write_all(&garbage);
        }
        return stream.write_all(&DATA[start..=end]);
    }
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        DATA.len()
    )?;
    stream.write_all(DATA)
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

fn job(fixture: &Fixture, output: PathBuf) -> Job {
    Job {
        sources: vec![fixture.url.clone()],
        destination: output,
        length: Some(DATA.len() as u64),
        pieces: None,
        peer: synkrisis::peer::Config::default(),
        sha256: Some(format!("{:x}", Sha256::digest(DATA))),
    }
}

#[tokio::test]
async fn reuses_durable_ranges_after_a_failed_attempt() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let fixture = Fixture::new(true);
    fixture
        .fail_after_first_piece
        .store(true, Ordering::Relaxed);
    assert!(
        engine()
            .fetch(job(&fixture, destination.clone()))
            .await
            .is_err()
    );
    assert!(!destination.exists());

    fixture
        .fail_after_first_piece
        .store(false, Ordering::Relaxed);
    fixture.requests.lock().unwrap().clear();
    let receipt = engine()
        .fetch(job(&fixture, destination.clone()))
        .await
        .unwrap();
    assert_eq!(receipt.reused_bytes, 8);
    assert!(receipt.sha256_verified);
    assert_eq!(fs::read(destination).unwrap(), DATA);
    assert!(!fixture.requests.lock().unwrap().contains(&(0, 7)));
}

/// Redirects every request to `target` with a fresh signature in the query, the way a
/// hub resolver hands out signed CDN URLs.
fn signing_redirector(target: reqwest::Url) -> (reqwest::Url, Arc<AtomicBool>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/resolve", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stopped = Arc::clone(&stop);
    thread::spawn(move || {
        let mut signature = 0u64;
        while !stopped.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    let mut reader = BufReader::new(&stream);
                    let mut line = String::new();
                    while reader.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
                        line.clear();
                    }
                    signature += 1;
                    let _ = write!(
                        stream,
                        "HTTP/1.1 302 Found\r\nLocation: {target}?sig={signature}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                }
                Err(_) => thread::sleep(Duration::from_millis(2)),
            }
        }
    });
    (url, stop)
}

#[tokio::test]
async fn resumes_an_unhashed_fetch_behind_a_re_signing_redirect() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let fixture = Fixture::new(true);
    let (resolver, stop) = signing_redirector(fixture.url.clone());
    let unhashed = || Job {
        sources: vec![resolver.clone()],
        destination: destination.clone(),
        length: None,
        pieces: None,
        peer: synkrisis::peer::Config::default(),
        sha256: None,
    };
    fixture
        .fail_after_first_piece
        .store(true, Ordering::Relaxed);
    assert!(engine().fetch(unhashed()).await.is_err());
    fixture
        .fail_after_first_piece
        .store(false, Ordering::Relaxed);
    let receipt = engine().fetch(unhashed()).await.unwrap();
    stop.store(true, Ordering::Relaxed);
    assert_eq!(receipt.reused_bytes, 8);
    assert_eq!(fs::read(destination).unwrap(), DATA);
}

#[tokio::test]
async fn falls_back_to_whole_file_streaming() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let fixture = Fixture::new(false);
    let receipt = engine()
        .fetch(job(&fixture, destination.clone()))
        .await
        .unwrap();
    assert!(receipt.sha256_verified);
    assert_eq!(fs::read(destination).unwrap(), DATA);
}

#[tokio::test]
async fn reassigns_a_failed_range_to_another_mirror() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let primary = Fixture::new(true);
    let mirror = Fixture::new(true);
    primary
        .fail_after_first_piece
        .store(true, Ordering::Relaxed);
    let mut job = job(&primary, destination.clone());
    job.sources.push(mirror.url.clone());
    let receipt = engine().fetch(job).await.unwrap();
    let totals: std::collections::HashMap<_, _> = receipt
        .sources
        .iter()
        .map(|source| (source.origin.as_str(), source.bytes))
        .collect();
    assert_eq!(
        totals[primary.url.origin().ascii_serialization().as_str()],
        8
    );
    assert_eq!(
        totals[mirror.url.origin().ascii_serialization().as_str()],
        DATA.len() as u64 - 8
    );
    assert!(receipt.sources.iter().all(|source| !source.peer));
    assert!(receipt.sha256_verified);
    assert_eq!(fs::read(destination).unwrap(), DATA);
    assert!(primary.requests.lock().unwrap().contains(&(16, 23)));
    assert!(mirror.requests.lock().unwrap().contains(&(16, 23)));
}

#[tokio::test]
async fn waits_out_a_throttled_sole_source() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let fixture = Fixture::new(true);
    // Two 429s exhaust the ordinary two-round budget; throttled rounds must not consume it.
    fixture.throttle.store(2, Ordering::Relaxed);
    let receipt = engine()
        .fetch(job(&fixture, destination.clone()))
        .await
        .unwrap();
    assert_eq!(fixture.throttle.load(Ordering::Relaxed), 0);
    assert!(receipt.sha256_verified);
    assert_eq!(fs::read(destination).unwrap(), DATA);
}

#[tokio::test]
async fn skips_a_throttled_source_without_waiting_when_a_mirror_serves() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let primary = Fixture::new(true);
    let mirror = Fixture::new(true);
    primary.throttle.store(u64::MAX, Ordering::Relaxed);
    let mut job = job(&primary, destination.clone());
    job.sources.push(mirror.url.clone());
    let started = std::time::Instant::now();
    let receipt = engine().fetch(job).await.unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(900),
        "waited {:?} on a throttled source while a mirror could serve",
        started.elapsed()
    );
    assert!(receipt.sha256_verified);
    assert_eq!(fs::read(destination).unwrap(), DATA);
}

#[tokio::test]
async fn a_finished_transfer_leaves_no_sidecars() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let fixture = Fixture::new(true);
    engine()
        .fetch(job(&fixture, destination.clone()))
        .await
        .unwrap();
    let names: Vec<_> = fs::read_dir(&scratch.0)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, ["artifact"]);
}

#[tokio::test]
async fn keeps_an_unhashed_existing_file_whose_length_matches_the_source() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    fs::write(&destination, DATA).unwrap();
    let fixture = Fixture::new(true);
    let mut job = job(&fixture, destination.clone());
    job.sha256 = None;
    job.length = None;
    let receipt = engine().fetch(job).await.unwrap();
    assert_eq!(receipt.reused_bytes, DATA.len() as u64);
    assert!(!receipt.sha256_verified);
    // Only the length probe reached the source; no piece was fetched.
    assert_eq!(*fixture.requests.lock().unwrap(), [(0, 0)]);
}

#[tokio::test]
async fn never_overwrites_an_unhashed_existing_file_of_another_length() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    fs::write(&destination, b"older").unwrap();
    let fixture = Fixture::new(true);
    let mut job = job(&fixture, destination.clone());
    job.sha256 = None;
    job.length = None;
    let error = engine().fetch(job).await.unwrap_err();
    assert!(format!("{error:#}").contains("remove it to fetch again"));
    assert_eq!(fs::read(&destination).unwrap(), b"older");
}

#[test]
fn cli_creates_missing_destination_directories() {
    let scratch = Scratch::new();
    let fixture = Fixture::new(true);
    let nested = scratch.0.join("a/b/artifact");
    let status = cli()
        .args(["fetch", fixture.url.as_str(), "--piece-bytes", "8", "-o"])
        .arg(&nested)
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(fs::read(&nested).unwrap(), DATA);

    let manifest = scratch.0.join("manifest.json");
    fs::write(
        &manifest,
        serde_json::json!({"version": 1, "jobs": [{"path": "x/artifact", "sources": [fixture.url.as_str()]}]})
            .to_string(),
    )
    .unwrap();
    let status = cli()
        .args(["batch", "--piece-bytes", "8"])
        .arg(&manifest)
        .arg("-o")
        .arg(scratch.0.join("fresh/dir"))
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(
        fs::read(scratch.0.join("fresh/dir/x/artifact")).unwrap(),
        DATA
    );
}

#[tokio::test]
async fn rejects_an_incorrect_digest_without_publishing() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let fixture = Fixture::new(true);
    let mut job = job(&fixture, destination.clone());
    job.sha256 = Some("0".repeat(64));
    let error = engine().fetch(job).await.unwrap_err();
    assert!(error.to_string().contains("SHA-256 mismatch"));
    assert!(!destination.exists());
}

/// The CLI with a private profile, so test runs never land in the real live status.
struct Cli {
    command: std::process::Command,
    state: Scratch,
}

impl std::ops::Deref for Cli {
    type Target = std::process::Command;
    fn deref(&self) -> &Self::Target {
        &self.command
    }
}

impl std::ops::DerefMut for Cli {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.command
    }
}

fn cli() -> Cli {
    let executable = std::env::var_os("SYNKRISIS_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_synkrisis")));
    let state = Scratch::new();
    let mut command = std::process::Command::new(executable);
    command.env("SYNKRISIS_STATE_DIR", &state.0);
    Cli { command, state }
}

impl Cli {
    /// Another invocation on the same profile.
    fn again(&self) -> std::process::Command {
        let mut command = std::process::Command::new(self.command.get_program());
        command.env("SYNKRISIS_STATE_DIR", &self.state.0);
        command
    }
}

#[test]
fn status_lists_a_finished_cli_fetch() {
    let scratch = Scratch::new();
    let fixture = Fixture::new(true);
    let mut fetch = cli();
    let fetched = fetch
        .args(["fetch", fixture.url.as_str(), "--piece-bytes", "8", "-o"])
        .arg(scratch.0.join("artifact"))
        .status()
        .unwrap();
    assert!(fetched.success());
    let output = fetch.again().args(["status", "--json"]).output().unwrap();
    assert!(output.status.success());
    let runs: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let run = &runs[0];
    assert_eq!(runs.as_array().unwrap().len(), 1);
    assert_eq!(run["name"], "artifact");
    assert_eq!(run["finished"], true);
    assert_eq!(run["interrupted"], false);
    assert_eq!(run["jobs"][0]["state"], "done");
    assert_eq!(run["jobs"][0]["bytes"], DATA.len());
    assert_eq!(run["jobs"][0]["verified"], false);
    let text = fetch.again().output().unwrap();
    assert!(
        String::from_utf8(text.stdout)
            .unwrap()
            .starts_with("+ artifact")
    );
}

#[test]
fn cli_batch_imports_metalink_and_repairs_a_bad_piece() {
    let scratch = Scratch::new();
    let manifest = scratch.0.join("fixture.meta4");
    let primary = Fixture::new(true);
    let mirror = Fixture::new(true);
    primary.corrupt.store(true, Ordering::Relaxed);
    let pieces: String = DATA
        .chunks(8)
        .map(|piece| format!("<hash>{:x}</hash>", Sha256::digest(piece)))
        .collect();
    let document = format!(
        r#"<metalink xmlns="urn:ietf:params:xml:ns:metalink"><file name="nested/artifact">
        <size>{}</size><hash type="sha-256">{:x}</hash>
        <pieces length="8" type="sha-256">{pieces}</pieces>
        <url priority="1">{}</url><url priority="2">{}</url>
        </file></metalink>"#,
        DATA.len(),
        Sha256::digest(DATA),
        primary.url,
        mirror.url,
    );
    fs::write(&manifest, document).unwrap();
    let output = cli()
        .args(["batch", "--format", "metalink", "--json", "-o"])
        .arg(&scratch.0)
        .arg(manifest)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let event: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(event["receipt"]["piece_hashes_verified"], true);
    assert!(primary.requests.lock().unwrap().contains(&(16, 23)));
    assert!(mirror.requests.lock().unwrap().contains(&(16, 23)));
    assert_eq!(event["receipt"]["sha256_verified"], true);
    assert_eq!(fs::read(scratch.0.join("nested/artifact")).unwrap(), DATA);
}

#[test]
fn cli_recovers_from_a_process_kill() {
    let scratch = Scratch::new();
    let fixture = Fixture::new(true);
    let destination = scratch.0.join("artifact");
    fixture
        .fail_after_first_piece
        .store(true, Ordering::Relaxed);
    let sha256 = format!("{:x}", Sha256::digest(DATA));
    let mut command = cli();
    command
        .args([
            "fetch",
            fixture.url.as_str(),
            "--requests",
            "1",
            "--piece-bytes",
            "8",
            "--sha256",
            &sha256,
            "--json",
            "-o",
        ])
        .arg(&destination);
    let mut child = command
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let start = std::time::Instant::now();
    let checkpoint = scratch.0.join("artifact.synkrisis-state");
    while !checkpoint.exists() && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(5));
    }
    let was_checkpointed = checkpoint.exists();
    let killed = child.kill();
    let status = child.wait().unwrap();
    assert!(was_checkpointed);
    assert!(killed.is_ok(), "transfer ended before the kill");
    assert!(!status.success());
    assert!(!destination.exists());

    fixture
        .fail_after_first_piece
        .store(false, Ordering::Relaxed);
    fixture.requests.lock().unwrap().clear();
    command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(receipt["reused_bytes"], 8);
    assert_eq!(fs::read(destination).unwrap(), DATA);
    assert!(!fixture.requests.lock().unwrap().contains(&(0, 7)));
}

#[tokio::test]
async fn cooperative_pause_keeps_the_last_reported_piece_durable() {
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let fixture = Fixture::new(true);
    let stop = synkrisis::CancellationToken::new();
    let engine = engine();
    let error = engine
        .fetch_with(job(&fixture, destination.clone()), &stop, 1, &|progress| {
            if progress.phase == synkrisis::Phase::Transferring && progress.bytes == 8 {
                stop.cancel();
            }
        })
        .await
        .unwrap_err();
    assert!(error.is::<synkrisis::Cancelled>());
    assert!(!destination.exists());

    fixture.requests.lock().unwrap().clear();
    let restarted = engine
        .fetch(job(&fixture, destination.clone()))
        .await
        .unwrap();
    assert_eq!(restarted.reused_bytes, 8);
    assert!(!fixture.requests.lock().unwrap().contains(&(0, 7)));
    assert_eq!(fs::read(destination).unwrap(), DATA);
}

#[test]
fn cli_runs_jobs_across_origins_and_reuses_verified_destinations() {
    fn gated_origin(
        gate: Arc<std::sync::Barrier>,
    ) -> (std::net::SocketAddr, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut header = String::new();
            loop {
                let read = reader.read_line(&mut header).unwrap();
                if read == 0 || header.ends_with("\r\n\r\n") {
                    break;
                }
            }
            // Neither origin completes its probe until both jobs reach the wire.
            gate.wait();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                DATA.len()
            )
            .unwrap();
            let (stream, _) = listener.accept().unwrap();
            respond(
                stream,
                false,
                &AtomicBool::new(false),
                &AtomicBool::new(false),
                &AtomicU64::new(0),
                &Mutex::new(Vec::new()),
            )
            .unwrap();
        });
        (address, handle)
    }

    let scratch = Scratch::new();
    let gate = Arc::new(std::sync::Barrier::new(2));
    let (first, one) = gated_origin(Arc::clone(&gate));
    let (second, two) = gated_origin(gate);
    let manifest = scratch.0.join("batch.json");
    let sha256 = format!("{:x}", Sha256::digest(DATA));
    fs::write(
        &manifest,
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "jobs": [
                {"path": "one", "sources": [format!("http://{first}/file")], "sha256": sha256},
                {"path": "two", "sources": [format!("http://{second}/file")], "sha256": sha256}
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let mut command = cli();
    command
        .args([
            "batch",
            "--jobs",
            "2",
            "--requests",
            "2",
            "--timeout-seconds",
            "3",
            "--json",
            "-o",
        ])
        .arg(&scratch.0)
        .arg(&manifest);
    let first_run = command.output().unwrap();
    assert!(
        first_run.status.success(),
        "{}",
        String::from_utf8_lossy(&first_run.stderr)
    );
    one.join().unwrap();
    two.join().unwrap();
    assert_eq!(fs::read(scratch.0.join("one")).unwrap(), DATA);
    assert_eq!(fs::read(scratch.0.join("two")).unwrap(), DATA);

    let second_run = command.output().unwrap();
    assert!(
        second_run.status.success(),
        "{}",
        String::from_utf8_lossy(&second_run.stderr)
    );
    let events = String::from_utf8(second_run.stdout).unwrap();
    for line in events.lines() {
        let event: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(event["receipt"]["reused_bytes"], DATA.len() as u64);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_close_checkpoints_and_reopen_restores_the_paused_job() {
    use synkrisis::queue::{Queue, Status};

    let scratch = Scratch::new();
    let root = scratch.0.join("queue");
    let destination = scratch.0.join("artifact");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (connected, accepted) = tokio::sync::oneshot::channel();
    let origin = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut request = BufReader::new(stream);
        let mut header = String::new();
        request.read_line(&mut header).unwrap();
        connected.send(()).unwrap();
        // Read through the request until cancellation closes the HTTP connection.
        while request.read_line(&mut header).is_ok_and(|size| size != 0) {}
    });
    let queue = Queue::open(
        root.clone(),
        tokio::runtime::Handle::current(),
        Options::default(),
    )
    .unwrap();
    assert!(!queue.snapshot().settings.background);
    assert!(
        Queue::open(
            root.clone(),
            tokio::runtime::Handle::current(),
            Options::default()
        )
        .is_err()
    );
    let mut signed_job = job(&Fixture::new(true), destination.clone());
    signed_job.sources = vec![
        format!("http://{address}/artifact?session=fixture-secret")
            .parse()
            .unwrap(),
    ];
    queue.add(vec![signed_job]).unwrap();
    tokio::time::timeout(Duration::from_secs(4), accepted)
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), queue.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queue.snapshot().jobs[0].status, Status::Paused);
    drop(queue);
    origin.join().unwrap();

    let state = fs::read_to_string(root.join("queue.json")).unwrap();
    assert!(!state.contains("fixture-secret"));
    let queue = Queue::open(root, tokio::runtime::Handle::current(), Options::default()).unwrap();
    let restored = &queue.snapshot().jobs[0];
    assert_eq!(restored.status, Status::Paused);
    assert!(restored.needs_source);
    let fixture = Fixture::new(true);
    queue.set_background(true).unwrap();
    queue
        .resume(restored.id, Some(fixture.url.clone()))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), queue.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queue.snapshot().jobs[0].status, Status::Completed);
    assert_eq!(fs::read(destination).unwrap(), DATA);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_background_preference_drains_all_jobs_and_is_persistent() {
    use synkrisis::queue::{Queue, Status};

    let scratch = Scratch::new();
    let root = scratch.0.join("queue");
    let fixture = Fixture::new(true);
    let choices = Options {
        requests: 1,
        ..Options::default()
    };
    let queue = Queue::open(root.clone(), tokio::runtime::Handle::current(), choices).unwrap();
    queue.set_background(true).unwrap();
    queue
        .add(vec![
            job(&fixture, scratch.0.join("first")),
            job(&fixture, scratch.0.join("second")),
        ])
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), queue.close())
        .await
        .unwrap()
        .unwrap();
    drop(queue);

    let queue = Queue::open(root, tokio::runtime::Handle::current(), choices).unwrap();
    let snapshot = queue.snapshot();
    assert!(snapshot.settings.background);
    assert_eq!(snapshot.jobs.len(), 2);
    assert!(
        snapshot
            .jobs
            .iter()
            .all(|job| job.status == Status::Completed)
    );
    assert_eq!(fs::read(scratch.0.join("first")).unwrap(), DATA);
    assert_eq!(fs::read(scratch.0.join("second")).unwrap(), DATA);
}

#[cfg(feature = "desktop")]
struct DesktopProcess(std::process::Child);

#[cfg(feature = "desktop")]
impl DesktopProcess {
    fn start(root: &std::path::Path) -> Self {
        let executable = std::env::var_os("SYNKRISIS_TEST_QUEUE_BINARY")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_synkrisis-queue")));
        Self(
            std::process::Command::new(executable)
                .args(["--serve", "--state-dir"])
                .arg(root)
                .spawn()
                .unwrap(),
        )
    }

    async fn join(&mut self) {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    assert!(status.success(), "desktop worker: {status}");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("desktop worker did not stop");
    }
}

#[cfg(feature = "desktop")]
impl Drop for DesktopProcess {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[cfg(feature = "desktop")]
async fn attach_desktop(root: &std::path::Path) -> synkrisis::control::DesktopClient {
    tokio::time::timeout(Duration::from_secs(8), async {
        let mut last_error = None;
        for _ in 0..60 {
            match synkrisis::control::DesktopClient::attach(root.to_owned()).await {
                Ok(client) => return client,
                Err(error) => last_error = Some(error),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("desktop attach failed: {:?}", last_error);
    })
    .await
    .expect("desktop attachment timed out")
}

#[cfg(feature = "desktop")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_cli_opt_in_is_revocable_and_can_change_live_jobs() {
    use synkrisis::control::Operation;
    let scratch = Scratch::new();
    let root = scratch.0.join("desktop");
    let mut worker = DesktopProcess::start(&root);
    let desktop = attach_desktop(&root).await;
    assert!(
        !desktop
            .call(Operation::Status)
            .await
            .unwrap()
            .settings
            .cli_access
    );

    let mut status = cli();
    status
        .args(["desktop", "--state-dir"])
        .arg(&root)
        .arg("status");
    let denied = status.output().unwrap();
    assert!(!denied.status.success());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("CLI access is disabled"));

    let fixture = Fixture::new(false);
    let destination = scratch.0.join("from-cli");
    desktop
        .call(Operation::SetCliAccess { enabled: true })
        .await
        .unwrap();
    let added = cli()
        .args(["desktop", "--state-dir"])
        .arg(&root)
        .args(["add", fixture.url.as_str(), "--output"])
        .arg(&destination)
        .output()
        .unwrap();
    assert!(
        added.status.success(),
        "{}",
        String::from_utf8_lossy(&added.stderr)
    );
    let snapshot: synkrisis::queue::Snapshot = serde_json::from_slice(&added.stdout).unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        until_complete(&desktop).await;
    })
    .await
    .unwrap();
    assert_eq!(fs::read(&destination).unwrap(), DATA);
    let id = snapshot.jobs[0].id.to_string();
    let removed = cli()
        .args(["desktop", "--state-dir"])
        .arg(&root)
        .args(["remove", &id])
        .output()
        .unwrap();
    assert!(
        removed.status.success(),
        "{}",
        String::from_utf8_lossy(&removed.stderr)
    );
    assert!(
        desktop
            .call(Operation::Status)
            .await
            .unwrap()
            .jobs
            .is_empty()
    );
    assert!(destination.exists());

    desktop
        .call(Operation::SetCliAccess { enabled: false })
        .await
        .unwrap();
    let denied = status.output().unwrap();
    assert!(!denied.status.success());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("CLI access is disabled"));
    assert!(
        !desktop
            .call(Operation::Status)
            .await
            .unwrap()
            .settings
            .background
    );
    drop(desktop);
    worker.join().await;
}

#[cfg(feature = "desktop")]
async fn until_complete(desktop: &synkrisis::control::DesktopClient) {
    loop {
        let snapshot = desktop
            .call(synkrisis::control::Operation::Status)
            .await
            .unwrap();
        let row = snapshot.jobs.first().unwrap();
        if row.status == synkrisis::queue::Status::Completed {
            return;
        }
        assert_ne!(
            row.status,
            synkrisis::queue::Status::Failed,
            "{:?}",
            row.detail
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg(feature = "desktop")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_reattaches_to_background_worker_with_cli_still_disabled() {
    use synkrisis::control::{Operation, cli_call};
    let scratch = Scratch::new();
    let root = scratch.0.join("desktop");
    let mut worker = DesktopProcess::start(&root);
    let desktop = attach_desktop(&root).await;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (probed, observed_probe) = tokio::sync::oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let origin = thread::spawn(move || {
        let (mut probe, _) = listener.accept().unwrap();
        let mut request = BufReader::new(&mut probe);
        let mut line = String::new();
        while request.read_line(&mut line).is_ok_and(|size| size != 0) {
            if line.ends_with("\r\n\r\n") {
                break;
            }
        }
        probed.send(()).unwrap();
        gate.recv_timeout(Duration::from_secs(10)).unwrap();
        write!(
            probe,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            DATA.len()
        )
        .unwrap();
        let (stream, _) = listener.accept().unwrap();
        respond(
            stream,
            false,
            &AtomicBool::new(false),
            &AtomicBool::new(false),
            &AtomicU64::new(0),
            &Mutex::new(Vec::new()),
        )
        .unwrap();
    });
    desktop
        .call(Operation::SetBackground { enabled: true })
        .await
        .unwrap();
    let destination = scratch.0.join("background");
    desktop
        .call(Operation::Add {
            jobs: vec![synkrisis::control::Transfer {
                sources: vec![format!("http://{address}/artifact")],
                destination: destination.clone(),
                length: Some(DATA.len() as u64),
                sha256: Some(format!("{:x}", Sha256::digest(DATA))),
                pieces: None,
                peer: synkrisis::peer::Config::default(),
                only: None,
            }],
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), observed_probe)
        .await
        .unwrap()
        .unwrap();
    drop(desktop);
    // Exceed the desktop-disconnect grace period while the probe is in flight.
    tokio::time::sleep(Duration::from_millis(650)).await;
    assert!(worker.0.try_wait().unwrap().is_none());

    let reopened = attach_desktop(&root).await;
    let state = reopened.call(Operation::Status).await.unwrap();
    assert!(state.settings.background);
    assert!(!state.settings.cli_access);
    assert!(cli_call(&root, Operation::Status).await.is_err());
    assert_eq!(state.jobs[0].status, synkrisis::queue::Status::Running);
    let limits = Options {
        requests: 1,
        ..Options::default()
    };
    let error = reopened
        .call(Operation::SetLimits { limits })
        .await
        .unwrap_err();
    assert!(format!("{error:#}").contains("pause active and queued transfers"));

    reopened
        .call(Operation::SetCliAccess { enabled: true })
        .await
        .unwrap();
    drop(reopened);
    // Background work remains visible to the CLI only when that independent switch is on.
    tokio::time::sleep(Duration::from_millis(650)).await;
    assert!(
        cli_call(&root, Operation::Status)
            .await
            .unwrap()
            .settings
            .cli_access
    );
    let reopened = attach_desktop(&root).await;
    reopened
        .call(Operation::SetCliAccess { enabled: false })
        .await
        .unwrap();
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), until_complete(&reopened))
        .await
        .unwrap();
    drop(reopened);
    worker.join().await;
    origin.join().unwrap();
    assert_eq!(fs::read(destination).unwrap(), DATA);
}

fn piece_hashes() -> synkrisis::PieceHashes {
    synkrisis::PieceHashes {
        bytes: 8,
        sha256: DATA
            .chunks(8)
            .map(|piece| format!("{:x}", Sha256::digest(piece)))
            .collect(),
    }
}

fn peer_job(destination: PathBuf, config: synkrisis::peer::Config) -> Job {
    Job {
        sources: Vec::new(),
        destination,
        length: Some(DATA.len() as u64),
        sha256: Some(format!("{:x}", Sha256::digest(DATA))),
        pieces: Some(piece_hashes()),
        peer: config,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_receives_from_an_explicit_synkrisis_seed_and_its_byte_budget_is_enforced() {
    use synkrisis::{CancellationToken, Phase, peer::Config};

    let scratch = Scratch::new();
    let source = scratch.0.join("source");
    fs::write(&source, DATA).unwrap();
    let seeder = peer_job(
        source,
        Config {
            seed_after: true,
            max_upload_bytes: DATA.len() as u64,
            seed_ratio_milli: Some(1000),
            seed_seconds: 20,
            ..Config::default()
        },
    );
    let (endpoint_tx, mut endpoint) = tokio::sync::mpsc::unbounded_channel();
    let seed = tokio::spawn(async move {
        Engine::new(Options::default())
            .unwrap()
            .fetch_with(seeder, &CancellationToken::new(), 1, &|progress| {
                if progress.phase == Phase::Seeding
                    && let Some(address) = progress.peer_listener
                {
                    let _ = endpoint_tx.send(address);
                }
            })
            .await
    });
    let address = tokio::time::timeout(Duration::from_secs(5), endpoint.recv())
        .await
        .unwrap()
        .unwrap();
    let destination = scratch.0.join("received");

    // A listed endpoint stays inert while receiving is disabled.
    let disabled = peer_job(
        destination.clone(),
        Config {
            endpoints: vec![format!("http://{address}")],
            ..Config::default()
        },
    );
    assert!(!disabled.peer.receive && !disabled.peer.upload_during && !disabled.peer.seed_after);
    assert!(engine().fetch(disabled).await.is_err());

    let profile = scratch.0.join("peer.json");
    fs::write(
        &profile,
        serde_json::to_vec(&serde_json::json!({
            "length": DATA.len(),
            "pieces": piece_hashes(),
            "peer": { "receive": true, "endpoints": [format!("http://{address}")] },
        }))
        .unwrap(),
    )
    .unwrap();
    let output_path = destination.clone();
    let cli = tokio::task::spawn_blocking(move || {
        cli()
            .args(["fetch", "--peer-profile"])
            .arg(profile)
            .args(["--json", "--output"])
            .arg(output_path)
            .output()
            .unwrap()
    });
    let output = tokio::time::timeout(Duration::from_secs(10), cli)
        .await
        .unwrap()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(receipt["version"], 1);
    assert_eq!(receipt["event"], "completed");
    assert_eq!(receipt["sources"][0]["origin"], format!("http://{address}"));
    assert_eq!(receipt["sources"][0]["bytes"], DATA.len());
    assert_eq!(receipt["sources"][0]["peer"], true);
    assert_eq!(receipt["peer_bytes"], DATA.len());
    assert_eq!(receipt["uploaded_bytes"], 0);
    assert_eq!(fs::read(destination).unwrap(), DATA);
    let seeded = tokio::time::timeout(Duration::from_secs(5), seed)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(seeded.uploaded_bytes, DATA.len() as u64);
}

#[tokio::test]
async fn corrupt_peer_pieces_fall_back_to_http_and_are_never_published() {
    let scratch = Scratch::new();
    let origin = Fixture::new(true);
    let bad = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = bad.local_addr().unwrap();
    bad.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let worker = {
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                match bad.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .set_read_timeout(Some(Duration::from_secs(2)))
                            .unwrap();
                        let mut reader = BufReader::new(stream);
                        let mut line = String::new();
                        reader.read_line(&mut line).unwrap();
                        let index = line
                            .split_whitespace()
                            .nth(1)
                            .unwrap()
                            .rsplit('/')
                            .next()
                            .unwrap()
                            .parse::<usize>()
                            .unwrap();
                        loop {
                            line.clear();
                            if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                                break;
                            }
                        }
                        let bytes = DATA[index * 8..].len().min(8);
                        let _ = write!(
                            reader.get_mut(),
                            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {bytes}\r\n\r\n"
                        );
                        let _ = reader.get_mut().write_all(&[0; 8][..bytes]);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(error) => panic!("{error}"),
                }
            }
        })
    };
    let mut job = peer_job(
        scratch.0.join("output"),
        synkrisis::peer::Config {
            receive: true,
            endpoints: vec![format!("http://{address}")],
            ..Default::default()
        },
    );
    job.sources.push(origin.url.clone());
    let result = engine().fetch(job).await;
    stop.store(true, Ordering::Relaxed);
    worker.join().unwrap();
    assert_eq!(result.unwrap().peer_bytes, 0);
    assert_eq!(fs::read(scratch.0.join("output")).unwrap(), DATA);
    assert!(origin.requests.lock().unwrap().contains(&(0, 7)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uploads_only_durable_pieces_during_transfer_and_does_not_seed_by_default() {
    use synkrisis::{
        CancellationToken, Phase,
        peer::{self, Config},
    };
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (release, gate) = std::sync::mpsc::channel();
    let server = thread::spawn(move || {
        for request in 0..=DATA.len().div_ceil(8) {
            let (stream, _) = listener.accept().unwrap();
            if request == 2 {
                gate.recv_timeout(Duration::from_secs(12)).unwrap();
            }
            respond(
                stream,
                true,
                &AtomicBool::new(false),
                &AtomicBool::new(false),
                &AtomicU64::new(0),
                &Mutex::new(Vec::new()),
            )
            .unwrap();
        }
    });
    let mut job = peer_job(
        destination.clone(),
        Config {
            upload_during: true,
            ..Config::default()
        },
    );
    job.sources
        .push(format!("http://{address}/file").parse().unwrap());
    let (port_tx, mut port) = tokio::sync::mpsc::unbounded_channel();
    let transfer = tokio::spawn(async move {
        engine()
            .fetch_with(job, &CancellationToken::new(), 1, &|progress| {
                if progress.phase == Phase::Transferring
                    && progress.bytes == 8
                    && let Some(address) = progress.peer_listener
                {
                    let _ = port_tx.send(address);
                }
            })
            .await
    });
    let address = tokio::time::timeout(Duration::from_secs(5), port.recv())
        .await
        .unwrap()
        .unwrap();
    let id = peer::artifact_id(DATA.len() as u64, &piece_hashes());
    let url = format!("http://{address}/v1/{id}");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let first = client.get(format!("{url}/0")).send().await.unwrap();
    assert!(first.status().is_success());
    let header = first.headers()["x-synkrisis-have"].to_str().unwrap();
    assert_eq!(
        header,
        format!("f{}", "0".repeat(piece_hashes().sha256.len() - 1))
    );
    assert_eq!(&first.bytes().await.unwrap()[..], &DATA[..8]);
    let missing = client.get(format!("{url}/1")).send().await.unwrap();
    assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);
    release.send(()).unwrap();
    let receipt = tokio::time::timeout(Duration::from_secs(8), transfer)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    server.join().unwrap();
    assert_eq!(receipt.uploaded_bytes, 8);
    assert_eq!(fs::read(destination).unwrap(), DATA);
    let after = client.get(format!("{url}/0")).send().await;
    assert!(!after.is_ok_and(|response| response.status().is_success()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_can_stop_an_active_seed_without_removing_the_completed_artifact() {
    use synkrisis::{
        Phase,
        peer::Config,
        queue::{Queue, Status},
    };
    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    fs::write(&destination, DATA).unwrap();
    let queue = Queue::open(
        scratch.0.join("desktop"),
        tokio::runtime::Handle::current(),
        Options::default(),
    )
    .unwrap();
    queue
        .add(vec![peer_job(
            destination.clone(),
            Config {
                seed_after: true,
                seed_seconds: 60,
                ..Default::default()
            },
        )])
        .unwrap();
    let id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let snapshot = queue.snapshot();
            let row = &snapshot.jobs[0];
            if row.progress.as_ref().is_some_and(|progress| {
                progress.phase == Phase::Seeding && progress.peer_listener.is_some()
            }) {
                break row.id;
            }
            assert_ne!(row.status, Status::Failed, "{:?}", row.detail);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    queue.stop_sharing(id).unwrap();
    tokio::time::timeout(Duration::from_secs(5), queue.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queue.snapshot().jobs[0].status, Status::Completed);
    assert_eq!(fs::read(destination).unwrap(), DATA);
}

#[tokio::test]
async fn seeding_expires_without_leaving_an_upload_listener() {
    use synkrisis::{CancellationToken, Phase, peer::Config};
    let scratch = Scratch::new();
    let destination = scratch.0.join("seed");
    fs::write(&destination, DATA).unwrap();
    let seeder = peer_job(
        destination,
        Config {
            seed_after: true,
            seed_seconds: 1,
            ..Default::default()
        },
    );
    let host = Mutex::new(None);
    let start = std::time::Instant::now();
    let receipt = tokio::time::timeout(
        Duration::from_secs(6),
        engine().fetch_with(seeder, &CancellationToken::new(), 1, &|progress| {
            if progress.phase == Phase::Seeding && progress.peer_listener.is_some() {
                *host.lock().unwrap() = progress.peer_listener;
            }
        }),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(start.elapsed() >= Duration::from_secs(1));
    assert_eq!(receipt.uploaded_bytes, 0);
    let host = host.into_inner().unwrap().unwrap();
    let artifact = synkrisis::peer::artifact_id(DATA.len() as u64, &piece_hashes());
    let response = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap()
        .get(format!("http://{host}/v1/{artifact}/0"))
        .send()
        .await;
    assert!(!response.is_ok_and(|response| response.status().is_success()));
}

#[tokio::test]
async fn download_bandwidth_is_shared_between_concurrent_jobs() {
    let scratch = Scratch::new();
    let first = Fixture::new(true);
    let second = Fixture::new(true);
    let engine = Engine::new(Options {
        bandwidth_bytes_per_second: Some(DATA.len() as u64 * 2),
        piece_bytes: 8,
        ..Options::default()
    })
    .unwrap();
    let start = std::time::Instant::now();
    let (one, two) = tokio::join!(
        engine.fetch(job(&first, scratch.0.join("one"))),
        engine.fetch(job(&second, scratch.0.join("two"))),
    );
    assert!(start.elapsed() >= Duration::from_secs(1));
    assert_eq!(one.unwrap().sources[0].bytes, DATA.len() as u64);
    assert_eq!(two.unwrap().sources[0].bytes, DATA.len() as u64);
}

#[cfg(feature = "desktop")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_transfer_limits_are_persisted_and_desktop_only() {
    use synkrisis::control::{Operation, cli_call};
    let scratch = Scratch::new();
    let root = scratch.0.join("desktop");
    let limits = Options {
        requests: 2,
        requests_per_origin: 1,
        buffer_bytes: 8192,
        piece_bytes: 512,
        timeout: Duration::from_secs(9),
        bandwidth_bytes_per_second: Some(4096),
    };
    let mut worker = DesktopProcess::start(&root);
    let desktop = attach_desktop(&root).await;
    assert_eq!(
        desktop
            .call(Operation::Status)
            .await
            .unwrap()
            .settings
            .limits,
        Some(Options::default())
    );
    assert_eq!(
        desktop
            .call(Operation::SetLimits { limits })
            .await
            .unwrap()
            .settings
            .limits,
        Some(limits)
    );
    desktop
        .call(Operation::SetCliAccess { enabled: true })
        .await
        .unwrap();
    let error = cli_call(
        &root,
        Operation::SetLimits {
            limits: Options::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(format!("{error:#}").contains("desktop settings"));
    desktop
        .call(Operation::SetCliAccess { enabled: false })
        .await
        .unwrap();
    drop(desktop);
    worker.join().await;

    let mut worker = DesktopProcess::start(&root);
    let desktop = attach_desktop(&root).await;
    assert_eq!(
        desktop
            .call(Operation::Status)
            .await
            .unwrap()
            .settings
            .limits,
        Some(limits)
    );
    drop(desktop);
    worker.join().await;
}

#[tokio::test]
async fn resume_repairs_damaged_staging_without_refetching_intact_pieces() {
    use std::io::{Seek, SeekFrom};

    let scratch = Scratch::new();
    let destination = scratch.0.join("artifact");
    let fixture = Fixture::new(true);
    let mut job = job(&fixture, destination.clone());
    job.pieces = Some(piece_hashes());
    let stop = synkrisis::CancellationToken::new();
    let first = engine()
        .fetch_with(job.clone(), &stop, 1, &|progress| {
            if progress.phase == synkrisis::Phase::Transferring && progress.bytes == 16 {
                stop.cancel();
            }
        })
        .await;
    assert!(first.unwrap_err().is::<synkrisis::Cancelled>());
    let mut part = fs::OpenOptions::new()
        .write(true)
        .open(scratch.0.join("artifact.synkrisis-part"))
        .unwrap();
    part.seek(SeekFrom::Start(8)).unwrap();
    part.write_all(&[0; 8]).unwrap();
    drop(part);
    fixture.requests.lock().unwrap().clear();

    let receipt = engine().fetch(job).await.unwrap();
    assert_eq!(receipt.reused_bytes, 8);
    let trace = fixture.requests.lock().unwrap();
    assert!(!trace.contains(&(0, 7)));
    assert!(trace.contains(&(8, 15)));
    assert_eq!(fs::read(destination).unwrap(), DATA);
}
