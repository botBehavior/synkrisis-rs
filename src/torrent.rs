//! Torrent fetching: a librqbit session per invocation, staged under the state
//! directory, the safe-file gate over the finished files, then delivery.
//!
//! Resumption is librqbit's own: the session-state folder keeps torrent metadata and
//! bitfields, so an interrupted download continues where it left off. The HTTP
//! checkpoint engine is untouched.

use std::{
    net::SocketAddr,
    num::NonZeroU32,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::{Cancelled, Phase, Progress, gate, registry::SeedingPolicy};
use librqbit::{
    AddTorrent, AddTorrentOptions, DhtSessionConfig, ListenerOptions, ManagedTorrent,
    PeerConnectionOptions, Session, SessionOptions, SessionPersistenceConfig, limits::LimitsConfig,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TorrentRecord {
    pub name: String,
    pub info_hash: String,
    pub magnet: String,
    pub torrent_path: Option<PathBuf>,
    pub directory: PathBuf,
    pub total_bytes: u64,
    pub uploaded_bytes: u64,
    pub seeding: bool,
    pub updated: u64,
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn catalog_path(state: &Path) -> PathBuf {
    state.join("torrents").join("catalog.json")
}

pub fn list_catalog(state: &Path) -> Vec<TorrentRecord> {
    read_catalog(state).unwrap_or_default()
}

pub fn read_catalog(state: &Path) -> Result<Vec<TorrentRecord>> {
    let mut items: Vec<TorrentRecord> = match std::fs::read(catalog_path(state)) {
        Ok(bytes) => serde_json::from_slice(&bytes)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    items.sort_by_key(|r| std::cmp::Reverse(r.updated));
    Ok(items)
}

pub fn upsert_catalog(state: &Path, mut record: TorrentRecord) -> Result<()> {
    let dir = state.join("torrents");
    std::fs::create_dir_all(&dir)?;
    let lock = std::fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("catalog.lock"))?;
    fs2::FileExt::lock_exclusive(&lock)?;
    let mut items = read_catalog(state)?;
    record.updated = now_secs();
    if let Some(existing) = items
        .iter_mut()
        .find(|item| item.info_hash == record.info_hash)
    {
        if record.torrent_path.is_none() {
            record.torrent_path = existing.torrent_path.clone();
        }
        if record.magnet.is_empty() {
            record.magnet = existing.magnet.clone();
        }
        *existing = record;
    } else {
        items.push(record);
    }
    let path = catalog_path(state);
    let tmp = dir.join("catalog.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(&items)?)?;
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

pub fn magnet_from_plan(plan: &Plan) -> Option<String> {
    let hash = plan.info_hash.as_deref()?;
    let mut magnet = format!("magnet:?xt=urn:btih:{hash}");
    if let Some(name) = &plan.name {
        magnet.push_str("&dn=");
        magnet.push_str(&percent_encode(name));
    }
    for tracker in &plan.trackers {
        magnet.push_str("&tr=");
        magnet.push_str(&percent_encode(tracker));
    }
    Some(magnet)
}

/// Seeding configuration for torrent downloads and `synkrisis seed`.
#[derive(Clone, Debug, Default)]
pub struct SeedConfig {
    pub loopback: bool,
    pub expected_hash: Option<String>,
    pub seed_after: bool,
    pub seed_seconds: Option<u64>,
    pub seed_ratio_milli: Option<u64>,
    pub upload_bytes_per_second: Option<u64>,
    pub listen_port: Option<u16>,
}

impl From<&SeedingPolicy> for SeedConfig {
    fn from(policy: &SeedingPolicy) -> Self {
        Self {
            loopback: false,
            expected_hash: None,
            seed_after: policy.enabled,
            seed_seconds: policy.seed_seconds,
            seed_ratio_milli: policy.seed_ratio_milli,
            upload_bytes_per_second: policy.upload_bytes_per_second,
            listen_port: policy.listen_port,
        }
    }
}

/// What a torrent resolves to, before anything is downloaded.
pub struct Plan {
    pub name: Option<String>,
    pub info_hash: Option<String>,
    pub trackers: Vec<String>,
    pub files: Vec<(String, u64)>,
}

pub struct Magnet {
    /// The v1 (btih, SHA-1) identity; empty when the link carries only btmh.
    pub info_hash: String,
    /// The v2 (btmh, SHA-256 `1220…`) identity, lowercase hex without the prefix.
    pub multi_hash: Option<String>,
    pub display_name: Option<String>,
    pub trackers: Vec<String>,
}

/// Parse `magnet:?...` by hand: btih, btmh, dn and tr are all we need to show or
/// stage. librqbit parses the same link natively, including v2-only magnets.
pub fn parse_magnet(link: &str) -> Result<Magnet> {
    let query = link
        .strip_prefix("magnet:?")
        .with_context(|| format!("{link:?} is not a magnet link"))?;
    let mut info_hash = None;
    let mut multi_hash = None;
    let mut display_name = None;
    let mut trackers = Vec::new();
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            continue;
        };
        match key {
            "xt" => {
                let value = crate::hub::percent_decode(value)?;
                let urn = value.to_ascii_lowercase();
                if let Some(hash) = urn.strip_prefix("urn:btih:")
                    && hash.len() == 40
                    && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                {
                    info_hash = Some(hash.to_ascii_lowercase());
                } else if let Some(hash) = urn.strip_prefix("urn:btmh:1220")
                    && hash.len() == 64
                    && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                {
                    multi_hash = Some(hash.to_ascii_lowercase());
                }
            }
            "dn" => display_name = Some(crate::hub::percent_decode(value)?),
            "tr" => trackers.push(crate::hub::percent_decode(value)?),
            _ => {}
        }
    }
    ensure!(
        info_hash.is_some() || multi_hash.is_some(),
        "the magnet link carries no btih or btmh info hash"
    );
    Ok(Magnet {
        info_hash: info_hash.unwrap_or_default(),
        multi_hash,
        display_name,
        trackers,
    })
}

/// Does WHAT name a torrent source: a magnet, a bare info hash, or a .torrent file?
pub fn is_torrent(what: &str) -> bool {
    what.starts_with("magnet:")
        || (what.len() == 40 && what.bytes().all(|byte| byte.is_ascii_hexdigit()))
        || Path::new(what)
            .extension()
            .is_some_and(|extension| extension.eq_ignore_ascii_case("torrent"))
}

/// The `what` string a fetch-subcommand URL names, when it is a torrent source.
pub fn source_url(url: &reqwest::Url) -> Option<String> {
    match url.scheme() {
        "magnet" => Some(url.as_str().to_owned()),
        "file" => {
            let path = url.to_file_path().ok()?;
            // Return the PATH, not the URL string: plan()/fetch open `what` on the
            // filesystem, and File::open("file:///…") is an ENOENT waiting to happen.
            is_torrent(&path.display().to_string()).then(|| path.to_string_lossy().into_owned())
        }
        _ => None,
    }
}

/// Resolve a torrent source into a plan: files and sizes when parseable, metadata
/// names otherwise. Nothing is downloaded.
pub async fn plan(what: &str) -> Result<Plan> {
    if what.starts_with("magnet:") {
        let magnet = parse_magnet(what)?;
        // Identity prefers the v1 hash (the library joins on btih); a v2-only
        // link still routes, carrying its btmh as the plan identity.
        let identity = (!magnet.info_hash.is_empty())
            .then(|| magnet.info_hash.clone())
            .or_else(|| magnet.multi_hash.clone());
        return Ok(Plan {
            name: magnet.display_name,
            info_hash: identity,
            trackers: magnet.trackers,
            files: Vec::new(),
        });
    }
    if what.len() == 40 && what.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Ok(Plan {
            name: None,
            info_hash: Some(what.to_ascii_lowercase()),
            trackers: Vec::new(),
            files: Vec::new(),
        });
    }
    let bytes: bytes::Bytes = if what.starts_with("http://") || what.starts_with("https://") {
        reqwest::get(what)
            .await
            .and_then(|response| response.error_for_status())
            .with_context(|| format!("fetch {what}"))?
            .bytes()
            .await?
    } else {
        tokio::fs::read(what)
            .await
            .with_context(|| format!("open {what:?}"))?
            .into()
    };
    let torrent = librqbit::torrent_from_bytes(&bytes).context("decode the .torrent file")?;
    let info_hash = torrent.info_hash.as_string();
    let trackers = torrent
        .iter_announce()
        .filter_map(|announce| String::from_utf8(announce.as_ref().to_vec()).ok())
        .collect();
    let info = torrent
        .info
        .data
        .validate()
        .context("the .torrent info dict did not validate")?;
    let files = info
        .iter_file_details()
        // BEP 47 padding is generated by librqbit. Never require fake
        // files on disk or count them as payload in the user's plan.
        .filter(|file| !file.attrs().padding)
        .map(|file| (file.filename.to_string(), file.len))
        .collect();
    Ok(Plan {
        name: info.name().map(|name| name.into_owned()),
        info_hash: Some(info_hash),
        trackers,
        files,
    })
}

fn slugify(name: &str) -> String {
    let slug: String = name
        .chars()
        .map(|ch| {
            if ch.is_alphanumeric() || ch == ' ' || ch == '.' || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    slug.trim().chars().take(64).collect()
}

/// Combine repeatable `--only` patterns into the single regex librqbit takes.
/// Each pattern is used as-is when it compiles as a regex, and escaped to a
/// literal when it does not, so a plain name still selects by substring.
pub fn only_regex(patterns: &[String]) -> Option<String> {
    if patterns.is_empty() {
        return None;
    }
    let parts: Vec<String> = patterns
        .iter()
        .map(|pattern| match regex::Regex::new(pattern) {
            Ok(_) => format!("(?:{pattern})"),
            Err(_) => format!("(?:{})", regex::escape(pattern)),
        })
        .collect();
    Some(parts.join("|"))
}

/// Keep only the staged files the session selected, when a selection is in play.
/// librqbit opens every file of a torrent up front, so unselected ones sit in
/// the staging folder as zero-byte placeholders and must not reach the gate.
fn keep_selected(
    staging: &Path,
    staged: Vec<(PathBuf, u64)>,
    selected: Option<&[PathBuf]>,
) -> Vec<(PathBuf, u64)> {
    match selected {
        Some(wanted) => staged
            .into_iter()
            .filter(|(relative, _)| wanted.contains(&staging.join(relative)))
            .collect(),
        None => staged,
    }
}

async fn staged_files(root: &Path) -> Result<Vec<(PathBuf, u64)>> {
    let mut files = Vec::new();
    visit(root, root, &mut files).await?;
    files.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(files)
}

async fn visit(root: &Path, directory: &Path, files: &mut Vec<(PathBuf, u64)>) -> Result<()> {
    let mut entries = tokio::fs::read_dir(directory)
        .await
        .with_context(|| format!("read {}", directory.display()))?;
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let metadata = entry.metadata().await?;
        if metadata.is_dir() {
            Box::pin(visit(root, &path, files)).await?;
        } else if metadata.is_file() {
            files.push((
                path.strip_prefix(root).unwrap_or(&path).to_owned(),
                metadata.len(),
            ));
        }
    }
    Ok(())
}

fn build_session_options(
    session_folder: PathBuf,
    seed: &SeedConfig,
    stop: &CancellationToken,
) -> SessionOptions {
    let upload_bps = seed
        .upload_bytes_per_second
        .and_then(|bps| NonZeroU32::new(bps.min(u32::MAX as u64) as u32));
    let listen = if seed.seed_after || seed.listen_port.is_some() {
        Some(ListenerOptions {
            listen_addr: SocketAddr::from((
                if seed.loopback {
                    [127, 0, 0, 1]
                } else {
                    [0, 0, 0, 0]
                },
                seed.listen_port.unwrap_or(0),
            )),
            enable_upnp_port_forwarding: !seed.loopback,
            ..ListenerOptions::default()
        })
    } else {
        None
    };
    SessionOptions {
        persistence: Some(SessionPersistenceConfig::Json {
            folder: Some(session_folder),
        }),
        disable_trackers: seed.loopback,
        disable_local_service_discovery: seed.loopback,
        dht: (!seed.loopback).then_some(DhtSessionConfig {
            bootstrap_addrs: None,
            port: None,
            persistence: None,
        }),
        fastresume: true,
        listen,
        // No-seed transfers must not upload pieces to peers during the transfer either.
        disable_upload: !seed.seed_after,
        concurrent_init_limit: Some(4),
        ratelimits: LimitsConfig {
            upload_bps,
            download_bps: None,
        },
        // A child, because the session cancels whatever it is given when it stops itself.
        cancellation_token: Some(stop.child_token()),
        ..SessionOptions::default()
    }
}

fn torrent_map(
    api: &librqbit::Api,
    handle: &ManagedTorrent,
    stats: &librqbit::TorrentStats,
    checked: bool,
) -> Option<crate::pieces::Map> {
    use crate::pieces::{CELLS, Map, Supply};
    let (have, count) = api.api_dump_haves(handle.id().into()).ok()?;
    if count == 0 || have.len() < count as usize {
        return None;
    }
    let piece_bytes = handle
        .with_metadata(|meta| meta.info.lengths().default_piece_length() as u64)
        .ok()?;
    let peers = &stats.live.as_ref()?.snapshot.peer_stats;
    let mut map = Map {
        count,
        piece_bytes,
        checked,
        local: vec![0; CELLS.min(count as usize)],
        supply: Supply::Swarm {
            connected: peers.live,
            seeds: peers.live_seeders,
        },
    };
    for i in 0..map.local.len() {
        let range = map.bounds(i);
        map.local[i] = have[range.start as usize..range.end as usize].count_ones() as u32;
    }
    Some(map)
}

async fn run_seeding(
    handle: &Arc<ManagedTorrent>,
    total_bytes: u64,
    seed: &SeedConfig,
    stop: &CancellationToken,
    progress: &(dyn Fn(Progress) + Send + Sync),
) -> u64 {
    let start_uploaded = handle.stats().uploaded_bytes;
    let deadline = seed
        .seed_seconds
        .map(|secs| tokio::time::sleep(Duration::from_secs(secs)));
    tokio::pin!(deadline);
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        let stats = handle.stats();
        let uploaded = stats.uploaded_bytes;
        progress(Progress {
            piece_map: None,
            phase: Phase::Seeding,
            bytes: total_bytes,
            reused_bytes: 0,
            total: Some(total_bytes),
            peer_bytes: 0,
            uploaded_bytes: uploaded,
            peer_listener: None,
            sources: Vec::new(),
        });
        if let Some(ratio_milli) = seed.seed_ratio_milli
            && total_bytes > 0
            && uploaded.saturating_sub(start_uploaded).saturating_mul(1000)
                >= total_bytes.saturating_mul(ratio_milli)
        {
            return uploaded;
        }
        tokio::select! {
            _ = stop.cancelled() => return handle.stats().uploaded_bytes,
            _ = async {
                if let Some(dl) = deadline.as_mut().as_pin_mut() {
                    dl.await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => return handle.stats().uploaded_bytes,
            _ = tick.tick() => {}
        }
    }
}

/// Download one torrent, gate every finished file, deliver them under `destination`,
/// and write the receipt next to the delivered files.
#[allow(clippy::too_many_arguments)]
pub async fn fetch(
    what: &str,
    destination: PathBuf,
    state: &Path,
    stop: &CancellationToken,
    progress: &(dyn Fn(Progress) + Send + Sync),
) -> Result<gate::Receipt> {
    fetch_with_seed(
        what,
        destination,
        state,
        &SeedConfig::default(),
        None,
        stop,
        progress,
    )
    .await
}

/// Download one torrent with optional post-completion seeding. `only` is the
/// combined `--only` regex: when set, the session downloads only the files
/// whose in-torrent path matches it, and the gate and delivery see only those.
#[allow(clippy::too_many_arguments)]
pub async fn fetch_with_seed(
    what: &str,
    destination: PathBuf,
    state: &Path,
    seed: &SeedConfig,
    only: Option<String>,
    stop: &CancellationToken,
    progress: &(dyn Fn(Progress) + Send + Sync),
) -> Result<gate::Receipt> {
    let plan = tokio::select! {
        plan = plan(what) => plan?,
        _ = stop.cancelled() => return Err(Cancelled.into()),
    };
    let hash = plan.info_hash.clone().unwrap_or_default();
    let slug = plan
        .name
        .as_deref()
        .map(slugify)
        .filter(|slug| !slug.is_empty())
        .unwrap_or_else(|| hash.chars().take(12).collect());
    let root = state.join("torrents");
    let staging = staging_folder(&root, &slug, &destination);
    tokio::fs::create_dir_all(&staging)
        .await
        .with_context(|| format!("create {}", staging.display()))?;

    let session_folder = root.join("session").join(&slug);
    // Persisted state means a resume: librqbit then re-samples the bitmap instead
    // of re-hashing every piece, so "present" is not yet "verified".
    let resumed = session_folder.join("session.json").exists()
        || (!hash.is_empty() && session_folder.join(format!("{hash}.bitv")).exists());
    let checked = !resumed;

    let options = build_session_options(session_folder.clone(), seed, stop);
    let session = Session::new_with_opts(staging.clone(), options)
        .await
        .context("start the torrent session")?;
    let add = if Path::new(what).is_file() {
        AddTorrent::from_local_filename(what)?
    } else {
        AddTorrent::from_url(what)
    };
    let adding = session.add_torrent(
        add,
        Some(AddTorrentOptions {
            overwrite: true,
            only_files_regex: only.clone(),
            // Speed knobs (Carter 2026-12-31: "fix synkrisis so it downloads
            // faster"): the peer cap was librqbit's inherited 128, the request
            // window a 256 hardcode, tracker refresh at default interval.
            peer_limit: Some(600),
            force_tracker_interval: Some(std::time::Duration::from_secs(300)),
            peer_opts: Some(PeerConnectionOptions {
                max_request_window: Some(1024),
                ..Default::default()
            }),
            ..AddTorrentOptions::default()
        }),
    );
    // A magnet can wait here for as long as nobody answers.
    let response = tokio::select! {
        added = adding => added,
        _ = stop.cancelled() => {
            session.stop().await;
            return Err(Cancelled.into());
        }
    }
    .context("add the torrent")?;
    let handle = response
        .into_handle()
        .context("the torrent produced no live handle")?;

    let api = librqbit::Api::new(session.clone(), None);
    let sample = |phase| {
        let stats = handle.stats();
        if let Some(error) = &stats.error {
            anyhow::bail!("torrent error: {error}")
        }
        // Until its check of the disk is over, the session counts bytes looked at, not bytes held.
        let checking = matches!(
            stats.state,
            librqbit::TorrentStatsState::Initializing { .. }
        );
        progress(Progress {
            piece_map: torrent_map(&api, &handle, &stats, checked),
            phase: if checking { Phase::Probing } else { phase },
            bytes: if checking { 0 } else { stats.progress_bytes },
            reused_bytes: 0,
            total: Some(stats.total_bytes),
            peer_bytes: 0,
            uploaded_bytes: stats.uploaded_bytes,
            peer_listener: None,
            sources: Vec::new(),
        });
        Ok::<_, anyhow::Error>(())
    };
    let done = handle.wait_until_completed();
    tokio::pin!(done);
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(500));
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => {
                session.stop().await;
                return Err(Cancelled.into());
            }
            result = &mut done => {
                result?;
                break;
            }
            _ = tick.tick() => {
                sample(Phase::Transferring)?;
            }
        }
    }
    if stop.is_cancelled() {
        return Err(Cancelled.into());
    }
    sample(Phase::Verifying)?;
    let total_bytes = handle.stats().total_bytes;
    // The selection as librqbit resolved it, while the handle is still live: file
    // ids index the metadata's file list, padding included. The paths are absolute
    // under the session's own output folder — a multi-file torrent lands in a
    // `<name>/` subfolder there, which the metadata's relative filenames lack.
    let selected: Option<Vec<PathBuf>> = handle.only_files().map(|ids| {
        let output = handle.output_folder().to_path_buf();
        handle
            .with_metadata(|meta| {
                ids.iter()
                    .filter_map(|id| meta.file_infos.get(*id))
                    .filter(|info| !info.attrs.padding)
                    .map(|info| output.join(info.relative_filename.clone()))
                    .collect()
            })
            .unwrap_or_default()
    });
    if !seed.seed_after {
        session.stop().await;
    }

    let staged = keep_selected(&staging, staged_files(&staging).await?, selected.as_deref());
    let empty = if selected.is_some() {
        "the --only selection matched no files on disk"
    } else {
        "the torrent delivered no files"
    };
    ensure!(!staged.is_empty(), "{empty}");
    let clamscan = gate::find("clamscan");
    let concurrency = std::thread::available_parallelism()
        .map(|n| n.get().clamp(2, 8))
        .unwrap_or(4);
    let mut results: Vec<Option<(String, gate::Inspection)>> =
        (0..staged.len()).map(|_| None).collect();
    let paths: Vec<PathBuf> = staged.iter().map(|(path, _)| staging.join(path)).collect();
    let scans = tokio::select! {
        scans = gate::scan_files(&paths, clamscan.as_deref()) => scans?,
        _ = stop.cancelled() => {
            session.stop().await;
            return Err(Cancelled.into());
        }
    };
    let mut tasks = stream::iter(staged.iter().enumerate())
        .map(|(index, (relative, _))| {
            let path = staging.join(relative);
            let name = relative.display().to_string();
            let scan = &scans[index];
            async move {
                let inspection = gate::inspect(&path, scan).await?;
                Ok::<_, anyhow::Error>((index, name, inspection))
            }
        })
        .buffer_unordered(concurrency);
    while let Some(item) = tasks.next().await {
        if stop.is_cancelled() {
            drop(tasks);
            session.stop().await;
            return Err(Cancelled.into());
        }
        let (index, name, inspection) = item?;
        results[index] = Some((name, inspection));
    }
    let inspections: Vec<_> = results.into_iter().flatten().collect();
    let mut receipt =
        gate::Receipt::assemble(plan.info_hash.clone(), plan.name.clone(), inspections)?;
    receipt.selection = only;
    receipt.piece_check = Some(if resumed { "sampled" } else { "full" });
    let failed = receipt.failed();
    ensure!(
        failed.is_empty(),
        "{} of {} files failed the safe-file gate: {}",
        failed.len(),
        receipt.files.len(),
        failed
            .iter()
            .map(|file| format!(
                "{} ({})",
                file.name,
                file.failure.as_deref().unwrap_or("failed")
            ))
            .collect::<Vec<_>>()
            .join("; ")
    );

    let multi = staged.len() > 1;
    let into_directory =
        multi || destination.is_dir() || destination.as_os_str().to_string_lossy().ends_with('/');
    let directory = if into_directory {
        destination.clone()
    } else {
        destination
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .to_owned()
    };
    tokio::fs::create_dir_all(&directory)
        .await
        .with_context(|| format!("create {}", directory.display()))?;

    for (index, (relative, _)) in staged.iter().enumerate() {
        let source = staging.join(relative);
        let target = if into_directory {
            directory.join(relative)
        } else {
            let name = source
                .file_name()
                .context("a staged file has no name")?
                .to_owned();
            directory.join(name)
        };
        if let Some(parent) = target
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("create {}", parent.display()))?;
        }
        // Hardlinks fail on some filesystems (CIFS, for one). Moving works there too, but
        // not while the session still seeds from the staged file. Copy only as a last resort.
        let method = match tokio::fs::hard_link(&source, &target).await {
            Ok(()) => "hardlink",
            Err(_) if !seed.seed_after && tokio::fs::rename(&source, &target).await.is_ok() => {
                "move"
            }
            Err(_) => {
                tokio::fs::copy(&source, &target)
                    .await
                    .with_context(|| format!("copy {} → {}", source.display(), target.display()))?;
                "copy"
            }
        };
        receipt.files[index].delivered = Some(gate::Delivered {
            path: target.display().to_string(),
            method,
        });
    }

    let receipt_path = directory.join(".synkrisis-torrent.json");
    tokio::fs::write(&receipt_path, serde_json::to_vec_pretty(&receipt)?).await?;

    if seed.seed_after {
        run_seeding(&handle, total_bytes, seed, stop, progress).await;
        session.stop().await;
    }
    // Everything staged is delivered. A leftover copy would hold as much disk as the release,
    // and a resume record for files that are gone would claim they are complete.
    let _ = tokio::fs::remove_file(session_folder.join("session.json")).await;
    let _ = tokio::fs::remove_file(session_folder.join(format!("{hash}.bitv"))).await;
    let _ = tokio::fs::remove_dir_all(&staging).await;
    // Only ours when it was made beside the destination, and only once it is empty.
    let _ = tokio::fs::remove_dir(directory.join(NEAR)).await;
    Ok(receipt)
}

const NEAR: &str = ".synkrisis-part";

/// Where pieces land before the gate. On the destination's own disk, so delivering never
/// needs room for the release twice. Downloads already begun in the profile stay there.
fn staging_folder(root: &Path, slug: &str, destination: &Path) -> PathBuf {
    let kept = root.join(slug);
    let begun = std::fs::read_dir(&kept).is_ok_and(|mut entries| entries.next().is_some());
    let folder = if destination.is_dir() || destination.to_string_lossy().ends_with('/') {
        destination
    } else {
        destination.parent().unwrap_or(Path::new("."))
    };
    if begun || same_disk(root, folder) {
        kept
    } else {
        folder.join(NEAR).join(slug)
    }
}

#[cfg(unix)]
fn same_disk(a: &Path, b: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    let disk = |path: &Path| {
        let path = std::path::absolute(path).ok()?;
        path.ancestors()
            .find_map(|p| std::fs::metadata(p).ok())
            .map(|m| m.dev())
    };
    disk(a) == disk(b)
}

#[cfg(not(unix))]
fn same_disk(_: &Path, _: &Path) -> bool {
    true
}

pub const DEFAULT_OPEN_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
    "https://tracker.tamersunion.org:443/announce",
];

pub struct CreatedTorrent {
    pub output: PathBuf,
    pub info_hash: String,
    pub magnet: String,
    pub total_bytes: u64,
    pub piece_bytes: u32,
}

/// Create a `.torrent` file and magnet link for `directory` using `trackers` (or
/// `DEFAULT_OPEN_TRACKERS` when empty).
pub async fn create(
    directory: &Path,
    output: &Path,
    name: Option<&str>,
    trackers: Vec<String>,
    piece_bytes: Option<u32>,
) -> Result<CreatedTorrent> {
    ensure!(
        directory.is_dir(),
        "source directory {} does not exist",
        directory.display()
    );
    ensure!(
        !staged_files(directory).await?.is_empty(),
        "source directory has no files"
    );
    let trackers = if trackers.is_empty() {
        DEFAULT_OPEN_TRACKERS
            .iter()
            .map(|url| (*url).to_owned())
            .collect()
    } else {
        trackers
    };
    create_announced(directory, output, name, trackers, piece_bytes).await
}

/// Like `create`, but announces only where told. No trackers means peers find it by DHT.
pub async fn create_announced(
    directory: &Path,
    output: &Path,
    name: Option<&str>,
    trackers: Vec<String>,
    piece_bytes: Option<u32>,
) -> Result<CreatedTorrent> {
    let staged = staged_files(directory).await?;
    let total_bytes: u64 = staged.iter().map(|(_, size)| *size).sum();
    let piece_bytes = piece_bytes.unwrap_or(match total_bytes >> 30 {
        16.. => 16 << 20,
        1..=15 => 4 << 20,
        0 => 1 << 20,
    });
    let display_name = name
        .map(str::to_owned)
        .or_else(|| {
            directory
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| "artifact".to_owned());

    let workers = std::thread::available_parallelism()
        .map(|n| n.get().clamp(2, 8))
        .unwrap_or(4);
    let spawner = librqbit::spawn_utils::BlockingSpawner::new(workers);
    let created = librqbit::create_torrent(
        directory,
        librqbit::CreateTorrentOptions {
            name: Some(&display_name),
            trackers: trackers.clone(),
            piece_length: Some(piece_bytes),
        },
        &spawner,
    )
    .await
    .context("create .torrent metadata")?;

    let info_hash = created.info_hash().as_string();
    let bytes = created.as_bytes().context("serialize .torrent bytes")?;
    if let Some(parent) = output.parent().filter(|p| !p.as_os_str().is_empty()) {
        tokio::fs::create_dir_all(parent).await?;
    }
    tokio::fs::write(output, &bytes)
        .await
        .with_context(|| format!("write {}", output.display()))?;

    let mut magnet = format!(
        "magnet:?xt=urn:btih:{info_hash}&dn={}",
        percent_encode(&display_name)
    );
    for tracker in &trackers {
        magnet.push_str("&tr=");
        magnet.push_str(&percent_encode(tracker));
    }
    Ok(CreatedTorrent {
        output: output.to_owned(),
        info_hash,
        magnet,
        total_bytes,
        piece_bytes,
    })
}

fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// Seed an already-present local directory (e.g. a downloaded model folder) against a
/// `.torrent` file, magnet link, or info hash without duplicating data.
pub async fn seed_existing(
    what: &str,
    directory: PathBuf,
    state: &Path,
    seed: &SeedConfig,
    stop: &CancellationToken,
    progress: &(dyn Fn(Progress) + Send + Sync),
) -> Result<u64> {
    ensure!(
        directory.is_dir(),
        "seed directory {} does not exist",
        directory.display()
    );
    let directory = directory.canonicalize()?;
    let plan = tokio::select! {
        plan = plan(what) => plan?,
        _ = stop.cancelled() => return Err(Cancelled.into()),
    };
    if let Some(expected) = &seed.expected_hash {
        ensure!(
            plan.info_hash.as_ref() == Some(expected),
            "torrent identity changed"
        );
    }
    for (relative, size) in &plan.files {
        let path = directory.join(relative);
        let actual = path.canonicalize().context("missing seed file")?;
        ensure!(
            actual.starts_with(&directory)
                && actual == path
                && actual.is_file()
                && actual.metadata()?.len() == *size,
            "seed files must match local torrent metadata"
        );
    }
    let hash = plan.info_hash.clone().unwrap_or_default();
    let slug: String = hash.chars().take(12).collect();
    let session_folder = state.join("torrents").join("seed-session").join(&hash);
    let mut seed_cfg = seed.clone();
    seed_cfg.seed_after = true;
    let mut options = build_session_options(session_folder, &seed_cfg, stop);
    // Never restore unrelated sessions or trust cached checks for a local share.
    options.persistence = None;
    options.fastresume = false;
    let output_folder = directory.to_string_lossy().into_owned();
    let session = Session::new_with_opts(directory.clone(), options)
        .await
        .context("start the torrent seeding session")?;
    let add = if Path::new(what).is_file() {
        let bytes = bytes::Bytes::from(tokio::fs::read(what).await?);
        ensure!(
            librqbit::torrent_from_bytes(&bytes)?.info_hash.as_string() == hash,
            "torrent changed during startup"
        );
        AddTorrent::from_bytes(bytes)
    } else {
        AddTorrent::from_url(what)
    };
    let adding = session.add_torrent(
        add,
        Some(AddTorrentOptions {
            paused: true,
            overwrite: true,
            output_folder: Some(output_folder),
            peer_opts: Some(PeerConnectionOptions {
                max_request_window: Some(256),
                ..Default::default()
            }),
            ..AddTorrentOptions::default()
        }),
    );
    // A magnet can wait here for as long as nobody answers.
    let response = tokio::select! {
        added = adding => added,
        _ = stop.cancelled() => {
            session.stop().await;
            return Err(Cancelled.into());
        }
    }
    .context("add torrent for seeding")?;
    let handle = response
        .into_handle()
        .context("the torrent produced no live handle")?;
    tokio::select! {
        result=handle.wait_until_initialized()=>result?,
        _=stop.cancelled()=>{session.stop().await;return Err(Cancelled.into())}
    }
    if stop.is_cancelled() {
        session.stop().await;
        return Err(Cancelled.into());
    }
    if !handle.stats().finished {
        let stats = handle.stats();
        // Materialise the resolved metadata so the file path (trackers, DHT,
        // repeat seeds) can be retried without re-resolving.
        if let Ok(bytes) = handle.with_metadata(|metadata| metadata.torrent_bytes.clone()) {
            let dir = state.join("torrents").join("seed-session").join(&hash);
            let _ = tokio::fs::create_dir_all(&dir).await;
            let _ = tokio::fs::write(dir.join(format!("{hash}.torrent")), bytes).await;
        }
        session.stop().await;
        anyhow::bail!(
            "local content does not match torrent pieces ({stats}; per-file progress {stats:?}) \
             — the directory must be the torrent's own root folder, with the \
             torrent's files directly inside it, exactly as a download lays them out"
        );
    }
    session.unpause(&handle).await?;
    let total_bytes = handle.stats().total_bytes;
    let magnet = magnet_from_plan(&plan).unwrap_or_default();
    let torrent_path = Path::new(what).canonicalize().ok();
    let _ = upsert_catalog(
        state,
        TorrentRecord {
            name: plan.name.clone().unwrap_or_else(|| slug.clone()),
            info_hash: hash.clone(),
            magnet: magnet.clone(),
            torrent_path: torrent_path.clone(),
            directory: directory.clone(),
            total_bytes,
            uploaded_bytes: 0,
            seeding: true,
            updated: 0,
        },
    );
    let uploaded = run_seeding(&handle, total_bytes, &seed_cfg, stop, progress).await;
    let _ = upsert_catalog(
        state,
        TorrentRecord {
            name: plan.name.unwrap_or(slug),
            info_hash: hash,
            magnet,
            torrent_path,
            directory,
            total_bytes,
            uploaded_bytes: uploaded,
            seeding: false,
            updated: 0,
        },
    );
    session.stop().await;
    Ok(uploaded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn magnets_yield_hash_name_and_trackers() {
        let magnet = parse_magnet(
            "magnet:?xt=urn:btih:0123456789abcdef0123456789ABCDEF01234567&dn=Some%20Show%20S01E02&tr=udp%3A%2F%2Ftracker.example%3A6969",
        )
        .unwrap();
        assert_eq!(magnet.info_hash, "0123456789abcdef0123456789abcdef01234567");
        assert_eq!(magnet.display_name.as_deref(), Some("Some Show S01E02"));
        assert_eq!(
            magnet.trackers,
            vec!["udp://tracker.example:6969".to_owned()]
        );
    }

    #[test]
    fn a_magnet_without_btih_fails() {
        assert!(parse_magnet("magnet:?dn=nothing").is_err());
        assert!(parse_magnet("https://example.com/x").is_err());
    }

    #[test]
    fn v2_btmh_magnets_route_with_their_own_identity() {
        let magnet = parse_magnet(
            "magnet:?xt=urn:btmh:12207f9ab2a12b2f07c2ba6e86fe7c3cce7fb3a0b200fe102905b94f101c71548c0b&tr=https%3A%2F%2Ftr1.bitface.co%2Fannounce",
        )
        .unwrap();
        assert_eq!(magnet.info_hash, "");
        assert_eq!(
            magnet.multi_hash.as_deref(),
            Some("7f9ab2a12b2f07c2ba6e86fe7c3cce7fb3a0b200fe102905b94f101c71548c0b")
        );
        assert_eq!(
            magnet.trackers,
            vec!["https://tr1.bitface.co/announce".to_owned()]
        );
        // A wrong-length or non-hex btmh is not an identity.
        assert!(parse_magnet("magnet:?xt=urn:btmh:1220abcd").is_err());
        assert!(parse_magnet("magnet:?xt=urn:btmh:12217f9ab2a12b2f07c2ba6e86fe7c3cce7fb3a0b200fe102905b94f101c71548c0b").is_err());
        // Twins keep both identities.
        let both = parse_magnet(
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&xt=urn:btmh:12207f9ab2a12b2f07c2ba6e86fe7c3cce7fb3a0b200fe102905b94f101c71548c0b",
        )
        .unwrap();
        assert_eq!(both.info_hash, "0123456789abcdef0123456789abcdef01234567");
        assert!(both.multi_hash.is_some());
    }

    #[test]
    fn torrent_sources_are_recognised() {
        assert!(is_torrent("magnet:?xt=urn:btih:x"));
        assert!(is_torrent(&"a".repeat(40)));
        assert!(is_torrent("some/file.torrent"));
        assert!(is_torrent("some/file.TORRENT"));
        assert!(!is_torrent("org/repo"));
        assert!(!is_torrent("https://example.com/a.mkv"));
    }

    #[test]
    fn slugs_stay_path_safe() {
        assert_eq!(
            slugify("Some Show: S01E02 [1080p]"),
            "Some Show_ S01E02 _1080p_"
        );
        assert_eq!(slugify(""), "");
        assert_eq!(slugify("../../etc/passwd"), ".._.._etc_passwd");
    }

    #[test]
    fn no_seed_disables_upload_and_listener() {
        let options = build_session_options(
            PathBuf::from("unused"),
            &SeedConfig::default(),
            &CancellationToken::new(),
        );
        assert!(options.disable_upload);
        assert!(options.listen.is_none());

        let seed = SeedConfig {
            seed_after: true,
            ..SeedConfig::default()
        };
        let options =
            build_session_options(PathBuf::from("unused"), &seed, &CancellationToken::new());
        assert!(!options.disable_upload);
        assert!(options.listen.is_some());
    }

    #[test]
    fn only_patterns_combine_into_one_regex() {
        assert_eq!(only_regex(&[]), None);
        let combined = only_regex(&[
            "fg-03".to_owned(),
            "setup\\.exe".to_owned(),
            "unclosed(".to_owned(),
        ])
        .unwrap();
        let regex = regex::Regex::new(&combined).unwrap();
        assert!(regex.is_match("Big/fg-03.bin"));
        assert!(regex.is_match("Big/setup.exe"));
        // The uncompilable pattern falls back to a literal, still matching itself.
        assert!(regex.is_match("x/unclosed(y"));
        assert!(!regex.is_match("fg-04.bin"));
        // A pattern with top-level alternation keeps its own grouping.
        let combined = only_regex(&["a|b".to_owned(), "c".to_owned()]).unwrap();
        let regex = regex::Regex::new(&combined).unwrap();
        assert!(regex.is_match("a") && regex.is_match("b") && regex.is_match("c"));
        assert!(!regex.is_match("d"));
    }

    #[test]
    fn unselected_placeholders_stay_out_of_the_gate() {
        let staging = PathBuf::from("/staging");
        let staged = vec![
            (PathBuf::from("bundle/fg-03.bin"), 100),
            (PathBuf::from("bundle/fg-04.bin"), 0),
            (PathBuf::from("bundle/setup.exe"), 0),
        ];
        // No selection: everything staged is delivered.
        assert_eq!(keep_selected(&staging, staged.clone(), None).len(), 3);
        // A selection: only the chosen files survive; zero-byte placeholders do not.
        let selected = keep_selected(
            &staging,
            staged,
            Some(&[
                PathBuf::from("/staging/bundle/fg-03.bin"),
                PathBuf::from("/staging/bundle/missing.bin"),
            ]),
        );
        assert_eq!(selected, vec![(PathBuf::from("bundle/fg-03.bin"), 100)]);
    }
}

#[tokio::test]
async fn plan_skips_only_explicit_padding() {
    let root = std::env::temp_dir().join(crate::sharing::nonce().unwrap());
    std::fs::create_dir(&root).unwrap();
    let file = root.join("test.torrent");
    std::fs::write(&file,b"d4:infod5:filesld6:lengthi1e4:pathl1:aeed4:attr1:p6:lengthi16383e4:pathl4:.pad5:16383eed6:lengthi2e4:pathl4:.pad4:realeee4:name4:test12:piece lengthi16384e6:pieces40:0123456789012345678901234567890123456789ee").unwrap();
    let result = plan(file.to_str().unwrap()).await.unwrap();
    assert_eq!(result.files.len(), 2);
    assert_eq!(result.files[0].1, 1);
    assert_eq!(result.files[1].1, 2);
    std::fs::remove_dir_all(root).unwrap();
}
