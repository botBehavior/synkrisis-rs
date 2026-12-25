//! The short form against a fake Hugging Face Hub on loopback.

use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::Duration,
};

use sha2::{Digest, Sha256};

const WEIGHTS: &[u8] = b"pretend these are many gigabytes of weights";
const CONFIG: &[u8] = b"{\"hidden\": 8}";
const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
static NEXT: AtomicU64 = AtomicU64::new(0);

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = std::env::var_os("SYNKRISIS_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let dir = root.join(format!(
            "synkrisis-hub-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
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

struct FakeHub {
    endpoint: String,
    /// Paths of every file download request (not API calls).
    downloads: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
}

impl Drop for FakeHub {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

fn tree() -> String {
    serde_json::json!([
        {"type": "directory", "path": "weights", "size": 0},
        {"type": "file", "path": "weights/model.gguf", "size": 134,
         "lfs": {"oid": format!("{:x}", Sha256::digest(WEIGHTS)), "size": WEIGHTS.len(), "pointerSize": 134}},
        {"type": "file", "path": "config.json", "size": CONFIG.len()},
    ])
    .to_string()
}

fn fake_hub() -> FakeHub {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let downloads = Arc::new(Mutex::new(Vec::new()));
    let stop = Arc::new(AtomicBool::new(false));
    let (seen, stopped) = (Arc::clone(&downloads), Arc::clone(&stop));
    thread::spawn(move || {
        while !stopped.load(Ordering::Relaxed) {
            let Ok((mut stream, _)) = listener.accept() else {
                thread::sleep(Duration::from_millis(2));
                continue;
            };
            stream.set_nonblocking(false).unwrap();
            let mut reader = BufReader::new(&stream);
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let target = request.split(' ').nth(1).unwrap_or("/").to_owned();
            let mut range = None;
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
                if let Some(bounds) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
                    let (start, end) = bounds.trim().split_once('-').unwrap();
                    range = Some((
                        start.parse::<usize>().unwrap(),
                        end.parse::<usize>().unwrap(),
                    ));
                }
                line.clear();
            }
            let path = target.split('?').next().unwrap();
            let json = |stream: &mut std::net::TcpStream, body: String| {
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            };
            if path == "/api/models/org/gated/revision/main" {
                json(&mut stream, format!("{{\"sha\":\"{COMMIT}\"}}"));
            } else if path == format!("/api/models/org/gated/tree/{COMMIT}") {
                json(
                    &mut stream,
                    serde_json::json!([{"type": "file", "path": "big.gguf", "size": 136,
                        "lfs": {"oid": "*".repeat(64), "size": WEIGHTS.len(), "pointerSize": 136}}])
                    .to_string(),
                );
            } else if path == "/api/models/org/noted/revision/main" {
                json(&mut stream, format!("{{\"sha\":\"{COMMIT}\"}}"));
            } else if path == format!("/api/models/org/noted/tree/{COMMIT}") {
                json(
                    &mut stream,
                    serde_json::json!([{"type": "file", "path": ".synkrisis.json", "size": CONFIG.len()}])
                        .to_string(),
                );
            } else if path == format!("/org/noted/resolve/{COMMIT}/.synkrisis.json") {
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    CONFIG.len()
                );
                let _ = stream.write_all(CONFIG);
            } else if path == "/api/models/org/repo/revision/main" {
                json(&mut stream, format!("{{\"sha\":\"{COMMIT}\"}}"));
            } else if path == format!("/api/models/org/repo/tree/{COMMIT}") {
                json(&mut stream, tree());
            } else if path == format!("/api/models/org/repo/tree/{COMMIT}/weights") {
                json(
                    &mut stream,
                    serde_json::to_string(
                        &serde_json::from_str::<Vec<serde_json::Value>>(&tree()).unwrap()[1..2],
                    )
                    .unwrap(),
                );
            } else if let Some(file) = path.strip_prefix(&format!("/org/repo/resolve/{COMMIT}/")) {
                let data = match file {
                    "weights/model.gguf" => WEIGHTS,
                    "config.json" => CONFIG,
                    _ => {
                        let _ = stream.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                        continue;
                    }
                };
                seen.lock().unwrap().push(file.to_owned());
                let (start, end) = range.unwrap_or((0, data.len() - 1));
                let end = end.min(data.len() - 1);
                let _ = write!(
                    stream,
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\nETag: \"{file}\"\r\nConnection: close\r\n\r\n",
                    data.len(),
                    end - start + 1
                );
                let _ = stream.write_all(&data[start..=end]);
            } else {
                let _ = stream.write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
            }
        }
    });
    FakeHub {
        endpoint,
        downloads,
        stop,
    }
}

fn synkrisis(hub: &FakeHub, state: &Path, cwd: &Path, arguments: &[&str]) -> Output {
    let executable = std::env::var_os("SYNKRISIS_TEST_BINARY")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_synkrisis")));
    let output = Command::new(executable)
        .current_dir(cwd)
        .env("HF_ENDPOINT", &hub.endpoint)
        .env("SYNKRISIS_STATE_DIR", state)
        .env_remove("HF_TOKEN")
        .env("HF_HOME", state.join("hf-home"))
        .args(arguments)
        .args(["--piece-bytes", "8"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "synkrisis {arguments:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[test]
fn pulls_a_repo_by_pattern_then_the_rest_pinned_to_one_commit() {
    let (scratch, state) = (Scratch::new(), Scratch::new());
    let hub = fake_hub();

    let planned = synkrisis(&hub, &state.0, &scratch.0, &["org/repo", "--dry-run"]);
    let plan = String::from_utf8(planned.stdout).unwrap();
    assert!(plan.contains("@ 0123456789ab (main)"), "{plan}");
    assert!(plan.contains("2 files"), "{plan}");
    assert!(hub.downloads.lock().unwrap().is_empty());

    synkrisis(&hub, &state.0, &scratch.0, &["org/repo", "*.gguf"]);
    let repo = scratch.0.join("repo");
    assert_eq!(fs::read(repo.join("weights/model.gguf")).unwrap(), WEIGHTS);
    assert!(!repo.join("config.json").exists());

    hub.downloads.lock().unwrap().clear();
    let output = synkrisis(&hub, &state.0, &scratch.0, &["org/repo"]);
    assert_eq!(fs::read(repo.join("config.json")).unwrap(), CONFIG);
    // The verified weights were kept, not fetched again.
    assert!(
        !hub.downloads
            .lock()
            .unwrap()
            .contains(&"weights/model.gguf".to_owned())
    );
    let summary = String::from_utf8(output.stdout).unwrap();
    assert!(summary.contains("1/2 sha256-verified"), "{summary}");
    let provenance: serde_json::Value =
        serde_json::from_slice(&fs::read(repo.join(".synkrisis.json")).unwrap()).unwrap();
    assert_eq!(provenance["commit"], COMMIT);
    assert_eq!(provenance["files"].as_array().unwrap().len(), 2);
    let sidecars: Vec<_> = fs::read_dir(&repo)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.contains(".synkrisis-"))
        .collect();
    assert!(sidecars.is_empty(), "{sidecars:?}");
}

#[test]
fn a_blob_link_fetches_that_one_file_into_the_named_directory() {
    let (scratch, state) = (Scratch::new(), Scratch::new());
    let hub = fake_hub();
    let link = format!("{}/org/repo/blob/main/weights/model.gguf", hub.endpoint);
    synkrisis(&hub, &state.0, &scratch.0, &[&link, "models/"]);
    assert_eq!(
        fs::read(scratch.0.join("models/model.gguf")).unwrap(),
        WEIGHTS
    );
    assert_eq!(fs::read_dir(scratch.0.join("models")).unwrap().count(), 1);
    let status = Command::new(env!("CARGO_BIN_EXE_synkrisis"))
        .env("SYNKRISIS_STATE_DIR", &state.0)
        .output()
        .unwrap();
    let status = String::from_utf8(status.stdout).unwrap();
    assert!(status.starts_with("+ model.gguf"), "{status}");
}

#[test]
fn a_gated_repo_says_what_is_missing_and_fetches_nothing() {
    let (scratch, state) = (Scratch::new(), Scratch::new());
    let hub = fake_hub();
    let planned = synkrisis(&hub, &state.0, &scratch.0, &["org/gated", "--dry-run"]);
    let plan = String::from_utf8(planned.stdout).unwrap();
    assert!(
        plan.contains("big.gguf") && plan.contains("hidden"),
        "{plan}"
    );
    assert!(plan.contains("org/gated is gated"), "{plan}");

    let executable = env!("CARGO_BIN_EXE_synkrisis");
    let refused = Command::new(executable)
        .current_dir(&scratch.0)
        .env("HF_ENDPOINT", &hub.endpoint)
        .env("SYNKRISIS_STATE_DIR", &state.0)
        .env_remove("HF_TOKEN")
        .env("HF_HOME", scratch.0.join("no-hf-home"))
        .arg("org/gated")
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("Accept the terms"));
    assert!(hub.downloads.lock().unwrap().is_empty());
    assert!(!scratch.0.join("gated").exists());
}

#[test]
fn a_release_that_ships_its_own_note_keeps_it() {
    let (scratch, state) = (Scratch::new(), Scratch::new());
    let hub = fake_hub();
    synkrisis(&hub, &state.0, &scratch.0, &["org/noted"]);
    let repo = scratch.0.join("noted");
    assert_eq!(fs::read(repo.join(".synkrisis.json")).unwrap(), CONFIG);
    let ours: serde_json::Value =
        serde_json::from_slice(&fs::read(repo.join(".synkrisis-pull.json")).unwrap()).unwrap();
    assert_eq!(ours["repo"], "org/noted");
}
