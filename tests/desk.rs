//! The library end to end, on this machine only: get, pause, resume, fail, share, stop.
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use axum::{Router, body::Body, http::HeaderMap, response::Response, routing::get};
use synkrisis::{
    desk::{Desk, Item, Status, Workers},
    runs, sharing,
};

fn content() -> Vec<u8> {
    (0..12_000_000u32)
        .flat_map(|i| (i.wrapping_mul(2_654_435_761) >> 24).to_le_bytes()[..1].to_vec())
        .collect()
}

/// Serves one file with ranges, slowly enough to be interrupted.
async fn serve() -> String {
    let app = Router::new().route(
        "/weights.bin",
        get(|headers: HeaderMap| async move {
            let all = content();
            let range = headers
                .get("range")
                .and_then(|v| v.to_str().ok()?.strip_prefix("bytes=")?.split_once('-'))
                .map(|(a, b)| {
                    let start: usize = a.parse().unwrap();
                    (
                        start,
                        b.parse()
                            .map_or(all.len(), |e: usize| (e + 1).min(all.len())),
                    )
                });
            // Later pieces take longer, so there is always a middle to pause in.
            let start = range.map_or(0, |(start, _)| start as u64);
            tokio::time::sleep(Duration::from_millis(200 + start / 4000)).await;
            let reply = Response::builder()
                .header("accept-ranges", "bytes")
                .header("etag", "\"one\"");
            match range {
                Some((start, end)) => reply
                    .status(206)
                    .header(
                        "content-range",
                        format!("bytes {start}-{}/{}", end - 1, all.len()),
                    )
                    .body(Body::from(all[start..end].to_vec())),
                None => reply.body(Body::from(all)),
            }
            .unwrap()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{address}")
}

fn setup(name: &str) -> (PathBuf, Workers, Desk) {
    let root = std::env::temp_dir().join(format!("synkrisis-desk-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let workers = Workers {
        state: root.join("state"),
        program: env!("CARGO_BIN_EXE_synkrisis").into(),
        loopback: true,
    };
    let mut desk = Desk::load(&workers.state).unwrap();
    desk.folder = root.join("library");
    (root, workers, desk)
}

async fn until(desk: &mut Desk, workers: &Workers, done: impl Fn(&Item) -> bool) {
    let end = Instant::now() + Duration::from_secs(40);
    while !done(&desk.items[0]) {
        assert!(Instant::now() < end, "still {:?}", desk.items[0]);
        let seen = runs::list(&workers.state).unwrap();
        desk.settle(workers, &seen, &HashMap::new(), &HashSet::new());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn item(what: String) -> Item {
    Item {
        name: "org/weights".into(),
        what,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn get_pause_resume_share_and_stop() {
    let base = serve().await;
    let (root, workers, mut desk) = setup("whole");
    desk.get(&workers, item(format!("{base}/weights.bin")))
        .unwrap();
    assert_eq!(desk.items[0].place, root.join("library/weights"));
    assert!(
        desk.get(&workers, item(format!("{base}/weights.bin")))
            .is_err(),
        "the same thing twice"
    );
    until(&mut desk, &workers, |i| {
        i.have > 0 || i.status != Status::Getting
    })
    .await;
    assert_eq!(desk.items[0].status, Status::Getting, "too fast to pause");
    // Someone clicks Pause just as another item ends: finished must win over paused.
    let mut done = desk.items[0].clone();
    workers.pause(&mut desk.items[0]).unwrap();
    assert_eq!(desk.items[0].status, Status::Paused);
    assert!(!root.join("library/weights/weights.bin").exists());

    // A window opened later knows what the last one knew.
    desk.save(&workers.state).unwrap();
    let mut desk = Desk::load(&workers.state).unwrap();
    workers.resume(&mut desk.items[0]).unwrap();
    until(&mut desk, &workers, |i| i.status == Status::Here).await;
    done.pid = runs::list(&workers.state).unwrap()[0].run.pid.into();
    done.added = 0;
    workers.pause(&mut done).unwrap();
    assert_eq!(
        done.status,
        Status::Getting,
        "left for the library to settle"
    );
    let file = root.join("library/weights/weights.bin");
    assert!(std::fs::read(&file).unwrap() == content(), "bytes changed");
    assert_eq!(desk.items[0].bytes, content().len() as u64);

    let made = workers.share(&desk.items[0], vec![], false).await.unwrap();
    assert!(Path::new(&made).is_file());
    let online = Desk::online(&workers.state, &desk.items);
    assert!(online[&desk.items[0].id].ready && online[&desk.items[0].id].loopback);
    workers.unshare(&desk.items[0]).unwrap();
    let end = Instant::now() + Duration::from_secs(20);
    while !sharing::list(&workers.state).unwrap().is_empty() {
        assert!(Instant::now() < end, "still online");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The same swarm again, after the file changed under it.
    desk.items[0].swarm = Some(made);
    let mut bytes = content();
    bytes[7_000_000] ^= 1;
    std::fs::write(&file, bytes).unwrap();
    let refused = workers.share(&desk.items[0], vec![], false).await;
    assert!(refused.is_err(), "one changed byte must not go online");
    assert!(Desk::online(&workers.state, &desk.items).is_empty());

    desk.remove(&desk.items[0].id.clone());
    desk.save(&workers.state).unwrap();
    assert!(
        Desk::load(&workers.state).unwrap().items.is_empty(),
        "removed means removed"
    );
    assert!(file.is_file(), "removing keeps the files");
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_says_why() {
    let base = serve().await;
    let (root, workers, mut desk) = setup("refused");
    desk.get(&workers, item(format!("{base}/missing.bin")))
        .unwrap();
    until(&mut desk, &workers, |i| i.status != Status::Getting).await;
    let Status::Failed(why) = &desk.items[0].status else {
        panic!("{:?}", desk.items[0].status)
    };
    assert!(why.contains("404"), "{why}");
    std::fs::remove_dir_all(root).unwrap();
}
