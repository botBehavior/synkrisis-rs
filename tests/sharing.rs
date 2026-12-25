use librqbit::{AddTorrent, AddTorrentOptions, Session, SessionOptions};
use std::{fs, process::Command, time::Duration};
use synkrisis::sharing;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_exit_then_local_peer_download_then_stop() {
    let root = std::env::temp_dir().join(sharing::nonce().unwrap());
    let data = root.join("model");
    fs::create_dir_all(&data).unwrap();
    let payload = vec![42u8; 256 * 1024];
    fs::write(data.join("weights.bin"), &payload).unwrap();
    let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
    let created = librqbit::create_torrent(&data, Default::default(), &spawner)
        .await
        .unwrap();
    let file = root.join("model.torrent");
    fs::write(&file, created.as_bytes().unwrap()).unwrap();
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let cli = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_synkrisis"));
        cmd.env("SYNKRISIS_STATE_DIR", &root);
        cmd
    };
    let start = || {
        cli()
            .args([
                "seed",
                "--background",
                "--loopback",
                "--seed-seconds",
                "35",
                "--listen-port",
                &addr.port().to_string(),
            ])
            .arg(&file)
            .arg(&data)
            .output()
            .unwrap()
    };
    let result = start();
    assert!(result.status.success(), "{:?}", result);
    let share = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(s) = sharing::list(&root).unwrap().into_iter().find(|s| s.ready) {
                break s;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(share.background && share.loopback);
    assert!(!start().status.success());
    let result = cli().arg("shares").output().unwrap();
    assert!(String::from_utf8_lossy(&result.stdout).contains(&share.hash));
    let out = root.join("copy");
    let peer = Session::new_with_opts(
        out.clone(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            listen: None,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let handle = peer
        .add_torrent(
            AddTorrent::from_local_filename(file.to_str().unwrap()).unwrap(),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![addr]),
                output_folder: Some(out.display().to_string()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), handle.wait_until_completed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fs::read(out.join("weights.bin")).unwrap(), payload);
    peer.stop().await;
    assert!(
        cli()
            .args(["stop-seed", &share.hash])
            .status()
            .unwrap()
            .success()
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while sharing::live(&root, &share.hash).unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(50)).await
        }
    })
    .await
    .unwrap();
    assert_eq!(fs::read(data.join("weights.bin")).unwrap(), payload);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn stale_state_is_not_a_seed() {
    let root = std::env::temp_dir().join(sharing::nonce().unwrap());
    let hash = "ab".repeat(20);
    let share = sharing::Share {
        hash: hash.clone(),
        session: sharing::nonce().unwrap(),
        directory: root.clone(),
        background: true,
        ready: true,
        uploaded: 0,
        loopback: true,
    };
    let owner = sharing::Owner::open(&root, share.clone()).unwrap();
    assert!(sharing::Owner::open(&root, share.clone()).is_err());
    drop(owner);
    fs::write(
        root.join("shares").join(format!("{hash}.json")),
        serde_json::to_vec(&share).unwrap(),
    )
    .unwrap();
    assert!(sharing::list(&root).unwrap().is_empty());
    assert!(share.stop(&root).is_err());
    assert!(sharing::live(&root, "../invalid").is_err());
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_contents_are_never_announced_as_ready() {
    let root = std::env::temp_dir().join(sharing::nonce().unwrap());
    let data = root.join("model");
    fs::create_dir_all(&data).unwrap();
    let file = data.join("weights.bin");
    fs::write(&file, b"original").unwrap();
    let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
    let created = librqbit::create_torrent(&data, Default::default(), &spawner)
        .await
        .unwrap();
    let source = root.join("model.torrent");
    fs::write(&source, created.as_bytes().unwrap()).unwrap();
    fs::write(&file, b"modified").unwrap();
    let state = root.join("state");
    let result = tokio::time::timeout(
        Duration::from_secs(12),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_synkrisis"))
            .env("SYNKRISIS_STATE_DIR", &state)
            .args(["seed", "--loopback", "--seed-seconds", "1"])
            .arg(&source)
            .arg(&data)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!result.status.success());
    assert!(
        String::from_utf8_lossy(&result.stderr).contains("does not match"),
        "{result:?}"
    );
    assert!(sharing::list(&state).unwrap().is_empty());
    assert_eq!(fs::read(&file).unwrap(), b"modified");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&state).unwrap().permissions().mode() & 0o077,
            0
        );
    }
    fs::remove_dir_all(root).unwrap();
}
