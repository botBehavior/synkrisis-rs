//! Decode user-supplied artifact descriptions into ordinary download jobs.

use anyhow::{Context, Result, ensure};
use reqwest::Url;
use serde::Deserialize;
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};

use crate::{Job, PieceHashes};

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum Format {
    Json,
    Metalink,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u8,
    jobs: Vec<Artifact>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Artifact {
    path: String,
    #[serde(default)]
    sources: Vec<String>,
    length: Option<u64>,
    sha256: Option<String>,
    pieces: Option<PieceHashes>,
    #[serde(default)]
    peer: crate::peer::Config,
}

#[derive(Deserialize)]
struct Metalink {
    #[serde(rename = "file", default)]
    files: Vec<MetalinkFile>,
}

#[derive(Deserialize)]
struct MetalinkFile {
    #[serde(rename = "@name")]
    name: String,
    size: Option<u64>,
    #[serde(rename = "hash", default)]
    hashes: Vec<MetalinkHash>,
    #[serde(rename = "pieces", default)]
    pieces: Vec<MetalinkPieces>,
    #[serde(rename = "url", default)]
    urls: Vec<MetalinkUrl>,
}

#[derive(Deserialize)]
struct MetalinkHash {
    #[serde(rename = "@type")]
    algorithm: String,
    #[serde(rename = "$text")]
    digest: String,
}

#[derive(Deserialize)]
struct MetalinkPieces {
    #[serde(rename = "@type")]
    algorithm: String,
    #[serde(rename = "@length")]
    bytes: usize,
    #[serde(rename = "hash")]
    hashes: Vec<String>,
}

#[derive(Deserialize)]
struct MetalinkUrl {
    #[serde(rename = "@priority", default = "default_priority")]
    priority: u32,
    #[serde(rename = "$text")]
    url: String,
}

fn default_priority() -> u32 {
    999_999
}

pub fn parse(bytes: &str, root: &Path, format: Format) -> Result<Vec<Job>> {
    let artifacts = match format {
        Format::Json => {
            let input: Manifest =
                serde_json::from_str(bytes).context("invalid JSON job manifest")?;
            ensure!(input.version == 1, "unsupported job manifest version");
            input.jobs
        }
        Format::Metalink => {
            validate_metalink_root(bytes)?;
            let input: Metalink = quick_xml::de::from_str(bytes).context("invalid Metalink")?;
            input.files.into_iter().map(Artifact::from).collect()
        }
    };
    ensure!(!artifacts.is_empty(), "manifest has no artifacts");
    let mut seen = HashSet::new();
    artifacts
        .into_iter()
        .map(|artifact| {
            let relative = relative_path(&artifact.path)?;
            let portable_key = artifact.path.to_lowercase();
            ensure!(
                seen.insert(portable_key),
                "manifest contains a duplicated destination"
            );
            let sources = artifact
                .sources
                .iter()
                .enumerate()
                .map(|(index, source)| {
                    let url = source
                        .trim()
                        .parse::<Url>()
                        .with_context(|| format!("invalid source URL {}", index + 1))?;
                    ensure!(
                        matches!(url.scheme(), "http" | "https")
                            && url.username().is_empty()
                            && url.password().is_none(),
                        "source URLs must use HTTP(S) without embedded credentials"
                    );
                    Ok(url)
                })
                .collect::<Result<Vec<_>>>()?;
            ensure!(
                !sources.is_empty() || artifact.peer.receive || artifact.peer.seed_after,
                "artifact has no supported sources"
            );
            Ok(Job {
                sources,
                destination: root.join(relative),
                length: artifact.length,
                sha256: artifact.sha256,
                pieces: artifact.pieces,
                peer: artifact.peer,
            })
        })
        .collect()
}

fn validate_metalink_root(input: &str) -> Result<()> {
    use quick_xml::{NsReader, events::Event, name::ResolveResult};
    let mut reader = NsReader::from_str(input);
    loop {
        let (namespace, event) = reader.read_resolved_event()?;
        match event {
            Event::Start(ref element) | Event::Empty(ref element) => {
                ensure!(
                    element.local_name().as_ref() == b"metalink"
                        && matches!(namespace, ResolveResult::Bound(ns)
                            if ns.as_ref() == b"urn:ietf:params:xml:ns:metalink"),
                    "expected a Metalink 4 document"
                );
                return Ok(());
            }
            Event::DocType(_) => anyhow::bail!("Metalink doctype is unsupported"),
            Event::Eof => anyhow::bail!("Metalink document is empty"),
            _ => {}
        }
    }
}

pub(crate) fn relative_path(path: &str) -> Result<PathBuf> {
    let mut output = PathBuf::new();
    for name in path.split('/') {
        ensure!(
            !name.is_empty()
                && name != "."
                && name != ".."
                && !name.ends_with(['.', ' '])
                && !name
                    .chars()
                    .any(|character| character.is_control() || "\\:<>\"|?*".contains(character)),
            "manifest contains an invalid destination path"
        );
        let stem = name
            .split('.')
            .next()
            .unwrap_or_default()
            .to_ascii_uppercase();
        let device = matches!(
            stem.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
        ) || ["COM", "LPT"].iter().any(|prefix| {
            stem.strip_prefix(prefix).is_some_and(|n| {
                matches!(
                    n,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
        });
        ensure!(!device, "manifest destination uses a reserved device name");
        ensure!(
            ![
                ".synkrisis-lock",
                ".synkrisis-part",
                ".synkrisis-state",
                ".synkrisis-next"
            ]
            .iter()
            .any(|suffix| name.to_ascii_lowercase().ends_with(suffix)),
            "manifest destination conflicts with a transfer sidecar"
        );
        output.push(name);
    }
    Ok(output)
}

impl From<MetalinkFile> for Artifact {
    fn from(mut file: MetalinkFile) -> Self {
        file.urls.sort_by_key(|source| source.priority);
        Self {
            path: file.name,
            peer: crate::peer::Config::default(),
            sources: file
                .urls
                .into_iter()
                .filter_map(|item| {
                    let url = item.url.trim();
                    (url.starts_with("https://") || url.starts_with("http://"))
                        .then(|| url.to_owned())
                })
                .collect(),
            length: file.size,
            sha256: file
                .hashes
                .into_iter()
                .find(|hash| hash.algorithm.eq_ignore_ascii_case("sha-256"))
                .map(|hash| hash.digest.trim().to_owned()),
            pieces: file
                .pieces
                .into_iter()
                .find(|pieces| pieces.algorithm.eq_ignore_ascii_case("sha-256"))
                .map(|pieces| PieceHashes {
                    bytes: pieces.bytes,
                    sha256: pieces
                        .hashes
                        .into_iter()
                        .map(|hash| hash.trim().to_owned())
                        .collect(),
                }),
        }
    }
}

pub fn prepare_parent(root: &Path, destination: &Path) -> Result<()> {
    let relative = destination.strip_prefix(root)?;
    let mut directory = root.to_path_buf();
    for name in relative.parent().context("destination path")?.components() {
        directory.push(name.as_os_str());
        match std::fs::create_dir(&directory) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        if !std::fs::symlink_metadata(&directory)?.file_type().is_dir()
            || std::fs::canonicalize(&directory)? != directory
        {
            anyhow::bail!("a batch destination traverses a redirected directory");
        }
    }
    Ok(())
}
