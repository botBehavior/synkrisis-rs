//! Time the actual disk readers behind desktop refresh with synthetic records.
use std::{
    fs,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use synkrisis::{runs, sharing, torrent};

fn sample(mut f: impl FnMut() -> usize, n: usize) {
    assert_eq!(f(), n);
    let mut times = [0u128; 31];
    for t in &mut times {
        let started = Instant::now();
        assert_eq!(f(), n);
        *t = started.elapsed().as_micros();
    }
    times.sort_unstable();
    println!(
        "{n:5} records    p50 {:8} us    p95 {:8} us",
        times[15], times[29]
    );
}

fn main() -> anyhow::Result<()> {
    let state = std::env::temp_dir().join(sharing::nonce()?);
    let runs_dir = runs::directory(&state);
    fs::create_dir_all(&runs_dir)?;
    fs::create_dir_all(state.join("torrents"))?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let mut catalog = Vec::new();
    for i in 1..=10_000 {
        catalog.push(torrent::TorrentRecord {
            name: format!("dataset-{i}"),
            info_hash: format!("{i:040x}"),
            magnet: String::new(),
            torrent_path: None,
            directory: state.join(format!("item-{i}")),
            total_bytes: 1 << 25,
            uploaded_bytes: 0,
            seeding: false,
            updated: now - i as u64,
        });
        if matches!(i, 100 | 1000 | 10_000) {
            fs::write(
                torrent::catalog_path(&state),
                serde_json::to_vec_pretty(&catalog)?,
            )?;
            print!("Catalog   ");
            sample(|| torrent::read_catalog(&state).unwrap().len(), i);
        }
        if i <= 1000 {
            let run = runs::Run {
                version: 1,
                pid: 0,
                name: format!("model-{i}"),
                started: now - i as u64,
                updated: now,
                finished: true,
                jobs: vec![runs::RunJob {
                    uploaded_bytes: 0,
                    sources: vec![],
                    piece_map: None,
                    destination: state.join(format!("model-{i}")),
                    state: runs::State::Done,
                    bytes: 1 << 25,
                    reused_bytes: 0,
                    total: Some(1 << 25),
                    bytes_per_second: 0,
                    verified: Some(true),
                    error: None,
                }],
            };
            fs::write(
                runs_dir.join(format!("{i}.json")),
                serde_json::to_vec(&run)?,
            )?;
            if matches!(i, 100 | 1000) {
                print!("History   ");
                sample(|| runs::list(&state).unwrap().len(), i);
            }
        }
    }
    fs::remove_dir_all(state)?;
    Ok(())
}
