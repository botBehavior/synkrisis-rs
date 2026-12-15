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
    tokio::fs::write(data.join("gated.txt"), content).await.unwrap();

    let spawner = librqbit::spawn_utils::BlockingSpawner::new(1);
    let created = librqbit::create_torrent(
        &data,
        librqbit::CreateTorrentOptions::default(),
        &spawner,
    )
    .await
    .unwrap();
    let source = root.join("gated.torrent");
    tokio::fs::write(&source, created.as_bytes().unwrap()).await.unwrap();
    let source = source.to_str().unwrap().to_owned();

    let state = root.join("state");
    let plan = torrent::plan(&source).await.unwrap();
    let staging = state.join("torrents").join(plan.name.clone().unwrap());
    tokio::fs::create_dir_all(&staging).await.unwrap();
    tokio::fs::write(staging.join("gated.txt"), content).await.unwrap();

    let destination = root.join("out");
    tokio::fs::create_dir_all(&destination).await.unwrap();
    let stop = CancellationToken::new();
    let receipt = tokio::time::timeout(
        Duration::from_secs(60),
        torrent::fetch(&source, destination.clone(), &state, &stop, &|_| {}),
    )
    .await
    .expect("the local torrent did not complete")
    .unwrap();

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
    assert!(Path::new(&receipt_path).is_file(), "the receipt landed next to the files");
    tokio::fs::remove_dir_all(&root).await.ok();
}