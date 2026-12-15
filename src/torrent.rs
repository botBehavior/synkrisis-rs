//! Torrent fetching: a librqbit session per invocation, staged under the state
//! directory, the safe-file gate over the finished files, then delivery.
//!
//! Resumption is librqbit's own: the session-state folder keeps torrent metadata and
//! bitfields, so an interrupted download continues where it left off. The HTTP
//! checkpoint engine is untouched.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use tokio_util::sync::CancellationToken;

use crate::{Cancelled, Phase, Progress, gate};
use librqbit::{
    AddTorrent, AddTorrentOptions, DhtSessionConfig, Session, SessionOptions,
    SessionPersistenceConfig,
};

/// What a torrent resolves to, before anything is downloaded.
pub struct Plan {
    pub name: Option<String>,
    pub info_hash: Option<String>,
    pub trackers: Vec<String>,
    pub files: Vec<(String, u64)>,
}

pub struct Magnet {
    pub info_hash: String,
    pub display_name: Option<String>,
    pub trackers: Vec<String>,
}

/// Parse `magnet:?...` by hand: btih, dn and tr are all we need to show or stage.
pub fn parse_magnet(link: &str) -> Result<Magnet> {
    let query = link
        .strip_prefix("magnet:?")
        .with_context(|| format!("{link:?} is not a magnet link"))?;
    let mut info_hash = None;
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
                }
            }
            "dn" => display_name = Some(crate::hub::percent_decode(value)?),
            "tr" => trackers.push(crate::hub::percent_decode(value)?),
            _ => {}
        }
    }
    ensure!(info_hash.is_some(), "the magnet link carries no btih info hash");
    Ok(Magnet {
        info_hash: info_hash.unwrap_or_default(),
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
            is_torrent(&path.display().to_string()).then(|| url.as_str().to_owned())
        }
        _ => None,
    }
}

/// Resolve a torrent source into a plan: files and sizes when parseable, metadata
/// names otherwise. Nothing is downloaded.
pub async fn plan(what: &str) -> Result<Plan> {
    if what.starts_with("magnet:") {
        let magnet = parse_magnet(what)?;
        return Ok(Plan {
            name: magnet.display_name,
            info_hash: Some(magnet.info_hash),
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

async fn staged_files(root: &Path) -> Result<Vec<(PathBuf, u64)>> {
    let mut files = Vec::new();
    visit(root, root, &mut files).await?;
    files.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(files)
}

async fn visit(
    root: &Path,
    directory: &Path,
    files: &mut Vec<(PathBuf, u64)>,
) -> Result<()> {
    let mut entries = tokio::fs::read_dir(directory)
        .await
        .with_context(|| format!("read {}", directory.display()))?;
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let metadata = entry.metadata().await?;
        if metadata.is_dir() {
            Box::pin(visit(root, &path, files)).await?;
        } else if metadata.is_file() {
            files.push((path.strip_prefix(root).unwrap_or(&path).to_owned(), metadata.len()));
        }
    }
    Ok(())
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
    let plan = plan(what).await?;
    let hash = plan.info_hash.clone().unwrap_or_default();
    let slug = plan
        .name
        .as_deref()
        .map(slugify)
        .filter(|slug| !slug.is_empty())
        .unwrap_or_else(|| hash.chars().take(12).collect());
    let root = state.join("torrents");
    let staging = root.join(&slug);
    tokio::fs::create_dir_all(&staging)
        .await
        .with_context(|| format!("create {}", staging.display()))?;

    let options = SessionOptions {
        persistence: Some(SessionPersistenceConfig::Json {
            folder: Some(root.join("session").join(&slug)),
        }),
        dht: Some(DhtSessionConfig {
            bootstrap_addrs: None,
            port: None,
            persistence: None,
        }),
        fastresume: true,
        cancellation_token: Some(stop.clone()),
        ..SessionOptions::default()
    };
    let session = Session::new_with_opts(staging.clone(), options)
        .await
        .context("start the torrent session")?;
    let add = if Path::new(what).is_file() {
        AddTorrent::from_local_filename(what)?
    } else {
        AddTorrent::from_url(what)
    };
    let response = session
        .add_torrent(
            add,
            Some(AddTorrentOptions {
                overwrite: true,
                ..AddTorrentOptions::default()
            }),
        )
        .await
        .context("add the torrent")?;
    let handle = response
        .into_handle()
        .context("the torrent produced no live handle")?;

    let done = handle.wait_until_completed();
    tokio::pin!(done);
    let mut tick = tokio::time::interval(std::time::Duration::from_millis(500));
    loop {
        tokio::select! {
            result = &mut done => {
                result?;
                break;
            }
            _ = tick.tick() => {
                let stats = handle.stats();
                if let Some(error) = &stats.error {
                    anyhow::bail!("torrent error: {error}");
                }
                progress(Progress {
                    phase: Phase::Transferring,
                    bytes: stats.progress_bytes,
                    reused_bytes: 0,
                    total: Some(stats.total_bytes),
                    peer_bytes: 0,
                    uploaded_bytes: stats.uploaded_bytes,
                    peer_listener: None,
                    sources: Vec::new(),
                });
            }
        }
    }
    if stop.is_cancelled() {
        return Err(Cancelled.into());
    }
    session.stop().await;

    let staged = staged_files(&staging).await?;
    ensure!(!staged.is_empty(), "the torrent delivered no files");
    let clamscan = gate::find("clamscan");
    let mut inspections = Vec::new();
    for (relative, _) in &staged {
        let path = staging.join(relative);
        let scan = gate::scan_file(&path, clamscan.as_deref()).await?;
        let inspection = gate::inspect(&path, &scan).await?;
        inspections.push((relative.display().to_string(), inspection));
    }
    let mut receipt = gate::Receipt::assemble(plan.info_hash.clone(), plan.name.clone(), inspections)?;
    let failed = receipt.failed();
    ensure!(
        failed.is_empty(),
        "{} of {} files failed the safe-file gate: {}",
        failed.len(),
        receipt.files.len(),
        failed
            .iter()
            .map(|file| format!("{} ({})", file.name, file.failure.as_deref().unwrap_or("failed")))
            .collect::<Vec<_>>()
            .join("; ")
    );

    let multi = staged.len() > 1;
    let into_directory = multi
        || destination.is_dir()
        || destination.as_os_str().to_string_lossy().ends_with('/');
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
        if let Some(parent) = target.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("create {}", parent.display()))?;
        }
        // Hardlinks fail across filesystems (the CIFS destination, for one); copy on any error.
        let method = match tokio::fs::hard_link(&source, &target).await {
            Ok(()) => "hardlink",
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
    Ok(receipt)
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
        assert_eq!(slugify("Some Show: S01E02 [1080p]"), "Some Show_ S01E02 _1080p_");
        assert_eq!(slugify(""), "");
        assert_eq!(slugify("../../etc/passwd"), ".._.._etc_passwd");
    }
}