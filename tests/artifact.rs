use std::{fs, path::Path, sync::atomic::AtomicBool};
use synkrisis::artifact::{
    Artifact, Body, Copy, Part, Reading, Torrent, Verdict, Watch, from_folder,
};

const BIG: usize = 700_001;

fn data(n: usize, seed: u32) -> Vec<u8> {
    let mut x = seed;
    (0..n)
        .map(|_| {
            x = x.wrapping_mul(1664525).wrapping_add(1013904223);
            (x >> 24) as u8
        })
        .collect()
}
fn fixture(root: &Path) {
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::write(root.join("a.json"), data(700, 1)).unwrap();
    fs::write(root.join("model.bin"), data(BIG, 2)).unwrap();
    fs::write(root.join("sub/z.txt"), data(90_000, 3)).unwrap();
}
fn command(program: &str, path: &Path) -> String {
    let out = std::process::Command::new(program)
        .args(if program == "git" {
            vec!["hash-object", "--no-filters"]
        } else {
            vec![]
        })
        .arg(path)
        .output()
        .unwrap();
    assert!(out.status.success());
    String::from_utf8(out.stdout)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .into()
}
fn copy(source: &str, body: Body) -> Copy {
    Copy {
        source: source.into(),
        body,
        size: None,
        torrent: None,
        seeds: None,
        commit: None,
        link: None,
        seen: 1,
    }
}
fn read(dir: &Path, torrents: &[Torrent]) -> Reading {
    let stop = AtomicBool::new(false);
    Reading::take(
        dir,
        torrents,
        &Watch {
            stop: &stop,
            progress: &|_, _| {},
        },
    )
    .unwrap()
}
fn scratch(name: &str) -> std::path::PathBuf {
    let root =
        std::env::temp_dir().join(format!("synkrisis-artifact-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    fs::canonicalize(root).unwrap()
}
async fn world(root: &Path) -> (Artifact, std::path::PathBuf) {
    let dir = root.join("model");
    fixture(&dir);
    let file = root.join("m.torrent");
    let made = synkrisis::torrent::create(
        &dir,
        &file,
        None,
        vec!["https://t.example/a".into()],
        Some(16384),
    )
    .await
    .unwrap();
    let part = |p: &str, lfs: bool| {
        let path = dir.join(p);
        Part {
            path: p.into(),
            size: fs::metadata(&path).unwrap().len(),
            sha256: lfs.then(|| command("sha256sum", &path)),
            git: (!lfs).then(|| command("git", &path)),
        }
    };
    let listing = vec![
        part("a.json", false),
        part("model.bin", true),
        part("sub/z.txt", false),
    ];
    let mut art = from_folder(&dir).unwrap();
    art.copies.push(copy("Hub", Body::Listing(listing)));
    let mut torrent = copy("Torrent", Body::Torrent(file));
    torrent.torrent = Some(made.info_hash.clone());
    art.copies.push(torrent);
    let mut twin = copy("Index", Body::Entry);
    twin.torrent = Some(made.info_hash);
    art.copies.push(twin);
    let mut size = copy("Size only", Body::Entry);
    size.size = Some(made.total_bytes);
    art.copies.push(size);
    (art, dir)
}
fn torrents(art: &Artifact) -> Vec<Torrent> {
    art.copies
        .iter()
        .filter_map(|c| match &c.body {
            Body::Torrent(p) => Some(Torrent::open(p).unwrap()),
            _ => None,
        })
        .collect()
}

/// Digests come from sha256sum and git, not from the code under test.
#[tokio::test]
async fn one_reading_proves_hub_and_torrent_alike() {
    let root = scratch("same");
    let (art, dir) = world(&root).await;
    let before = art.compare(&[]);
    assert!(!before.read);
    assert!(
        before.lanes.iter().all(|l| l.verdict() != Verdict::Proven),
        "nothing is proven before reading"
    );
    let result = art.compare(&[read(&dir, &torrents(&art))]);
    let verdicts: Vec<_> = result
        .lanes
        .iter()
        .map(|l| (art.copies[l.copy].source.as_str(), l.verdict()))
        .collect();
    assert_eq!(
        verdicts,
        [
            ("This machine", Verdict::Proven),
            ("Hub", Verdict::Proven),
            ("Torrent", Verdict::Proven),
            ("Index", Verdict::Proven),
            ("Size only", Verdict::SizeOnly)
        ]
    );
    assert_eq!(result.headline, "3 of 4 proven the same as yours");
    for lane in &result.lanes {
        assert_eq!(lane.spans.first().unwrap().start, 0);
        assert_eq!(lane.spans.last().unwrap().end, result.total);
        assert!(
            lane.spans.windows(2).all(|w| w[0].end == w[1].start),
            "lanes cover the axis without gaps"
        );
    }
    fs::remove_dir_all(root).unwrap();
}

/// The control: one flipped byte, same length, must turn every lane that can know.
#[tokio::test]
async fn one_flipped_byte_is_caught_and_located() {
    let root = scratch("flip");
    let (art, dir) = world(&root).await;
    let at = 400_000;
    let mut bytes = fs::read(dir.join("model.bin")).unwrap();
    bytes[at] ^= 1;
    fs::write(dir.join("model.bin"), bytes).unwrap();
    let result = art.compare(&[read(&dir, &torrents(&art))]);
    let lane = |name: &str| {
        result
            .lanes
            .iter()
            .find(|l| art.copies[l.copy].source == name)
            .unwrap()
    };
    assert_eq!(
        lane("Hub").files,
        [Verdict::Proven, Verdict::Differs, Verdict::Proven]
    );
    assert_eq!(
        lane("Size only").verdict(),
        Verdict::SizeOnly,
        "a size can't notice"
    );
    let bad: Vec<_> = lane("Torrent")
        .spans
        .iter()
        .filter(|s| s.verdict == Verdict::Differs)
        .collect();
    assert_eq!(bad.len(), 1);
    let hit = result.files[1].start + at as u64;
    assert!(
        bad[0].start <= hit && hit < bad[0].end && bad[0].end - bad[0].start <= 16384,
        "{bad:?} should pin offset {hit}"
    );
    assert_eq!(
        result.headline,
        "Yours is the odd one out: 3 sources disagree with it"
    );
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn a_missing_file_and_a_stale_reading() {
    let root = scratch("missing");
    let (art, dir) = world(&root).await;
    let reading = read(&dir, &torrents(&art));
    reading.save(&root.join("state")).unwrap();
    assert_eq!(
        Reading::load(&root.join("state"), &dir).as_ref(),
        Some(&reading)
    );
    fs::write(dir.join("a.json"), data(700, 9)).unwrap();
    assert!(
        Reading::load(&root.join("state"), &dir).is_none(),
        "an edited folder needs a new reading"
    );
    fs::remove_file(dir.join("sub/z.txt")).unwrap();
    let result = art.compare(&[read(&dir, &torrents(&art))]);
    assert_eq!(result.elsewhere, (1, 90_000));
    assert_eq!(result.files.len(), 2);
    fs::remove_dir_all(root).unwrap();
}
