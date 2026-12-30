use std::path::Path;
use std::time::Duration;

use sha2::{Digest, Sha256};
use synkrisis::{CancellationToken, torrent};

/// No peers, no network: the staged data is already complete, so the session finds it
/// and the whole pipeline — gate, delivery, receipt — runs locally.
#[tokio::test(flavor = "multi_thread")]
async fn a_complete_torrent_passes_the_gate_and_delivers() {
    let root = std::env::temp_dir().join(format!("synkrisis-torrent-e2e-{}", std::process::id()));
    tokio::fs::remove_dir_all(&root).await.ok();
    let data = root.join("seed");
    tokio::fs::create_dir_all(&data).await.unwrap();
    let content = b"hello from the gate\n";
    tokio::fs::write(data.join("gated.txt"), content)
        .await
        .unwrap();

    let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
    let created =
        librqbit::create_torrent(&data, librqbit::CreateTorrentOptions::default(), &spawner)
            .await
            .unwrap();
    let source = root.join("gated.torrent");
    tokio::fs::write(&source, created.as_bytes().unwrap())
        .await
        .unwrap();
    let source = source.to_str().unwrap().to_owned();

    let state = root.join("state");
    let plan = torrent::plan(&source).await.unwrap();
    let staging = state.join("torrents").join(plan.name.clone().unwrap());
    tokio::fs::create_dir_all(&staging).await.unwrap();
    tokio::fs::write(staging.join("gated.txt"), content)
        .await
        .unwrap();

    let destination = root.join("out");
    tokio::fs::create_dir_all(&destination).await.unwrap();
    let stop = CancellationToken::new();
    let seen = std::sync::atomic::AtomicBool::new(false);
    let receipt = tokio::time::timeout(
        Duration::from_secs(60),
        torrent::fetch_with_seed(
            &source,
            destination.clone(),
            &state,
            &torrent::SeedConfig {
                loopback: true,
                ..Default::default()
            },
            None,
            &stop,
            &|p| {
                if let Some(map) = p.piece_map
                    && p.phase == synkrisis::Phase::Verifying
                {
                    assert!(map.valid() && map.checked);
                    assert_eq!(map.local, vec![1]);
                    assert!(matches!(
                        map.supply,
                        synkrisis::pieces::Supply::Swarm { seeds: 0, .. }
                    ));
                    seen.store(true, std::sync::atomic::Ordering::Relaxed);
                }
            },
        ),
    )
    .await
    .expect("the local torrent did not complete")
    .unwrap();

    assert!(seen.load(std::sync::atomic::Ordering::Relaxed));
    assert_eq!(receipt.files.len(), 1);
    let file = &receipt.files[0];
    let mut hash = Sha256::new();
    hash.update(content);
    assert_eq!(file.sha256, format!("{:x}", hash.finalize()));
    assert_eq!(file.content, "text");
    assert_eq!(file.verdict, "ok");
    let delivered = file.delivered.as_ref().unwrap();
    assert_eq!(delivered.method, "hardlink");
    assert_eq!(
        tokio::fs::read(&delivered.path).await.unwrap(),
        content,
        "the delivered file carries the content"
    );
    let receipt_path = destination.join(".synkrisis-torrent.json");
    assert!(
        Path::new(&receipt_path).is_file(),
        "the receipt landed next to the files"
    );
    tokio::fs::remove_dir_all(&root).await.ok();
}

#[tokio::test(flavor = "multi_thread")]
async fn seed_existing_verifies_and_enters_seeding_phase() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let root = std::env::temp_dir().join(format!("synkrisis-torrent-seed-{}", std::process::id()));
    tokio::fs::remove_dir_all(&root).await.ok();
    let data = root.join("model");
    tokio::fs::create_dir_all(&data).await.unwrap();
    tokio::fs::write(data.join("weights.bin"), b"open-weights-payload\n")
        .await
        .unwrap();

    let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
    let created =
        librqbit::create_torrent(&data, librqbit::CreateTorrentOptions::default(), &spawner)
            .await
            .unwrap();
    let source = root.join("model.torrent");
    tokio::fs::write(&source, created.as_bytes().unwrap())
        .await
        .unwrap();
    let source = source.to_str().unwrap().to_owned();

    let state = root.join("state");
    let stop = CancellationToken::new();
    let saw_seeding = AtomicBool::new(false);
    let seed = torrent::SeedConfig {
        loopback: true,
        expected_hash: None,
        seed_after: true,
        seed_seconds: Some(1),
        seed_ratio_milli: None,
        upload_bytes_per_second: None,
        listen_port: Some(0),
    };
    let uploaded = tokio::time::timeout(
        Duration::from_secs(60),
        torrent::seed_existing(&source, data, &state, &seed, &stop, &|progress| {
            if progress.phase == synkrisis::Phase::Seeding {
                saw_seeding.store(true, Ordering::Relaxed);
            }
        }),
    )
    .await
    .expect("seed_existing timed out")
    .unwrap();
    assert_eq!(uploaded, 0);
    assert!(saw_seeding.load(Ordering::Relaxed));
    tokio::fs::remove_dir_all(&root).await.ok();
}

/// One file out of a multi-file torrent: the selection reaches the session, the
/// unselected placeholders never reach the gate, and the receipt records both.
#[tokio::test(flavor = "multi_thread")]
async fn only_selection_delivers_a_single_file() {
    let root = std::env::temp_dir().join(format!("synkrisis-only-e2e-{}", std::process::id()));
    tokio::fs::remove_dir_all(&root).await.ok();
    let data = root.join("bundle");
    tokio::fs::create_dir_all(data.join("nested"))
        .await
        .unwrap();
    let wanted = b"the one file we need\n";
    let unwanted = b"everything else\n";
    tokio::fs::write(data.join("wanted.bin"), wanted)
        .await
        .unwrap();
    tokio::fs::write(data.join("nested/unwanted.bin"), unwanted)
        .await
        .unwrap();

    let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
    let created =
        librqbit::create_torrent(&data, librqbit::CreateTorrentOptions::default(), &spawner)
            .await
            .unwrap();
    let source = root.join("bundle.torrent");
    tokio::fs::write(&source, created.as_bytes().unwrap())
        .await
        .unwrap();
    let source = source.to_str().unwrap().to_owned();

    let state = root.join("state");
    let plan = torrent::plan(&source).await.unwrap();
    let name = plan.name.clone().unwrap();
    // librqbit roots a multi-file torrent under a `<name>/` subfolder of the
    // session's output folder, so the complete data goes there, not at its root.
    let staging = state.join("torrents").join(&name).join(&name);
    tokio::fs::create_dir_all(staging.join("nested"))
        .await
        .unwrap();
    tokio::fs::write(staging.join("wanted.bin"), wanted)
        .await
        .unwrap();
    tokio::fs::write(staging.join("nested/unwanted.bin"), unwanted)
        .await
        .unwrap();

    let destination = root.join("out");
    tokio::fs::create_dir_all(&destination).await.unwrap();
    let stop = CancellationToken::new();
    let selection = r"(^|/)wanted\.bin$".to_owned();
    let receipt = tokio::time::timeout(
        Duration::from_secs(60),
        torrent::fetch_with_seed(
            &source,
            destination.clone(),
            &state,
            &torrent::SeedConfig {
                loopback: true,
                ..Default::default()
            },
            Some(selection.clone()),
            &stop,
            &|_| {},
        ),
    )
    .await
    .expect("the local torrent did not complete")
    .unwrap();

    assert_eq!(receipt.files.len(), 1, "only the selected file is gated");
    assert_eq!(receipt.files[0].name, "bundle/wanted.bin");
    assert_eq!(receipt.files[0].verdict, "ok");
    assert_eq!(receipt.selection, Some(selection.clone()));
    assert_eq!(receipt.piece_check, Some("full"));
    let delivered = receipt.files[0].delivered.as_ref().unwrap();
    assert_eq!(
        delivered.path,
        destination
            .join("bundle")
            .join("wanted.bin")
            .display()
            .to_string()
    );
    assert_eq!(tokio::fs::read(&delivered.path).await.unwrap(), wanted);
    assert!(
        !destination.join("bundle/nested").exists(),
        "the unselected placeholder never crossed into the destination"
    );
    tokio::fs::remove_dir_all(&root).await.ok();
}

/// A server that goes quiet, first before the torrent file and then after it.
/// It must stop when asked either way.
#[tokio::test(flavor = "multi_thread")]
async fn waiting_on_a_silent_server_can_be_stopped() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = std::env::temp_dir().join(format!("synkrisis-quiet-{}", std::process::id()));
    let data = root.join("data");
    tokio::fs::create_dir_all(&data).await.unwrap();
    tokio::fs::write(data.join("a.txt"), "hello").await.unwrap();
    let made = root.join("a.torrent");
    torrent::create_announced(&data, &made, Some("a"), vec![], None)
        .await
        .unwrap();
    let file = tokio::fs::read(&made).await.unwrap();
    for answers in [0, 1] {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = server.local_addr().unwrap();
        let stop = CancellationToken::new();
        let later = stop.clone();
        let file = file.clone();
        tokio::spawn(async move {
            for _ in 0..answers {
                let (mut stream, _) = server.accept().await.unwrap();
                let _ = stream.read(&mut [0; 4096]).await;
                let head = format!(
                    "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
                    file.len()
                );
                stream.write_all(head.as_bytes()).await.unwrap();
                stream.write_all(&file).await.unwrap();
            }
            let _held = server.accept().await.unwrap();
            later.cancel();
            std::future::pending::<()>().await;
        });
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            torrent::fetch_with_seed(
                &format!("http://{address}/quiet.torrent"),
                root.join("out"),
                &root.join("state"),
                &torrent::SeedConfig {
                    loopback: true,
                    ..Default::default()
                },
                None,
                &stop,
                &|_| {},
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("still waiting after {answers} answers"));
        let error = result.unwrap_err();
        assert!(error.is::<synkrisis::Cancelled>(), "{error:#}");
    }
    let _ = tokio::fs::remove_dir_all(&root).await;
}

/// One scanner run for all files, and only a file cleared by name counts as clean.
#[cfg(unix)]
#[tokio::test]
async fn files_are_scanned_together_and_cleared_by_name() {
    use std::os::unix::fs::PermissionsExt;
    let root = std::env::temp_dir().join(format!("synkrisis-scan-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let files: Vec<_> = ["good", "bad", "also good"].map(|n| root.join(n)).into();
    for file in &files {
        std::fs::write(file, "x").unwrap();
    }
    let scanner = root.join("scanner");
    std::fs::write(
        &scanner,
        r#"#!/bin/sh
echo run >> "$(dirname "$0")/runs"
one() { case "$1" in */bad) echo "$1: Test FOUND"; found=1;; *) echo "$1: OK";; esac; }
found=0
case "$2" in
  --file-list=*) while IFS= read -r f; do one "$f"; done < "${2#--file-list=}";;
  *) one "$2";;
esac
exit $found
"#,
    )
    .unwrap();
    std::fs::set_permissions(&scanner, PermissionsExt::from_mode(0o755)).unwrap();
    let scans = synkrisis::gate::scan_files(&files, Some(&scanner))
        .await
        .unwrap();
    assert_eq!((scans[0].as_str(), scans[2].as_str()), ("clean", "clean"));
    assert!(scans[1].starts_with("infected"), "{}", scans[1]);
    let runs = std::fs::read_to_string(root.join("runs")).unwrap();
    assert_eq!(
        runs.lines().count(),
        2,
        "one for everything, one to confirm the bad file"
    );
    std::fs::remove_dir_all(root).unwrap();
}
