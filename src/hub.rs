//! Hugging Face Hub repositories as download targets.
//!
//! Turns `org/repo`, `hf:org/repo@rev`, or any huggingface.co URL (repo page, `/tree/`,
//! `/blob/`, `/resolve/`) into a pinned file list: the revision is resolved to its commit
//! once, and every file is fetched from that commit, with the LFS SHA-256 as its trusted
//! digest. Small non-LFS files carry no SHA-256 in the listing and are checked by length.

use std::path::PathBuf;

use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    Client, Url,
    header::{AUTHORIZATION, HeaderValue, LINK},
};
use serde::Deserialize;

/// The token variable huggingface_hub uses; sent to the hub origin over HTTPS only.
pub const TOKEN_ENV: &str = "HF_TOKEN";

/// Where `hf auth login` keeps the token: `$HF_HOME/token`, else ~/.cache/huggingface/token.
pub fn token_file() -> Option<PathBuf> {
    match std::env::var_os("HF_HOME") {
        Some(home) => Some(PathBuf::from(home).join("token")),
        None => std::env::var_os("HOME")
            .map(|home| PathBuf::from(home).join(".cache/huggingface/token")),
    }
}

/// `HF_TOKEN`, else the token file. Never logged.
pub fn token() -> Option<String> {
    std::env::var(TOKEN_ENV)
        .ok()
        .or_else(|| std::fs::read_to_string(token_file()?).ok())
        .map(|token| token.trim().to_owned())
        .filter(|token| !token.is_empty())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Model,
    Dataset,
}

impl Kind {
    fn api(self) -> &'static str {
        match self {
            Self::Model => "models",
            Self::Dataset => "datasets",
        }
    }

    fn prefix(self) -> &'static str {
        match self {
            Self::Model => "",
            Self::Dataset => "datasets/",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reference {
    pub kind: Kind,
    /// `org/name`.
    pub repo: String,
    pub revision: Option<String>,
    /// A file or directory inside the repository, from a `/blob/`, `/resolve/` or `/tree/` URL.
    pub path: Option<String>,
}

/// The hub endpoint: `HF_ENDPOINT` (as huggingface_hub reads it), else huggingface.co.
pub fn endpoint() -> Result<Url> {
    let value =
        std::env::var("HF_ENDPOINT").unwrap_or_else(|_| "https://huggingface.co".to_owned());
    let url: Url = value.parse().context("HF_ENDPOINT is not a URL")?;
    ensure!(
        url.path() == "/" && url.query().is_none(),
        "HF_ENDPOINT must be an origin"
    );
    Ok(url)
}

fn is_hub_host(url: &Url, endpoint: &Url) -> bool {
    url.origin() == endpoint.origin()
        || (endpoint.host_str() == Some("huggingface.co")
            && matches!(url.host_str(), Some("hf.co" | "www.huggingface.co")))
}

fn repo_part(part: &str) -> bool {
    !part.is_empty()
        && part != "."
        && part != ".."
        && part
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

/// `org/repo`, `org/repo@rev`, `datasets/org/repo@rev`, with or without `hf:`.
pub fn parse_short(input: &str) -> Option<Reference> {
    let explicit = input.strip_prefix("hf:");
    let body = explicit.unwrap_or(input);
    let (body, revision) = match body.split_once('@') {
        Some((body, revision)) if !revision.is_empty() => (body, Some(revision.to_owned())),
        Some(_) => return None,
        None => (body, None),
    };
    let (kind, body) = match body.strip_prefix("datasets/") {
        Some(rest) => (Kind::Dataset, rest),
        None => (Kind::Model, body),
    };
    let (org, name) = body.split_once('/')?;
    (repo_part(org) && repo_part(name)).then(|| Reference {
        kind,
        repo: format!("{org}/{name}"),
        revision,
        path: None,
    })
}

/// A huggingface.co URL of a repo page, tree, blob or resolve link. `None` for other hosts.
pub fn parse_url(url: &Url, endpoint: &Url) -> Result<Option<Reference>> {
    if !is_hub_host(url, endpoint) {
        return Ok(None);
    }
    let mut parts: Vec<String> = url
        .path_segments()
        .context("hub URL has no path")?
        .filter(|part| !part.is_empty())
        .map(|part| {
            percent_decode(part).with_context(|| format!("hub URL segment {part:?} is not UTF-8"))
        })
        .collect::<Result<_>>()?;
    let kind = if parts.first().is_some_and(|part| part == "datasets") {
        parts.remove(0);
        Kind::Dataset
    } else {
        Kind::Model
    };
    ensure!(
        parts.len() >= 2 && repo_part(&parts[0]) && repo_part(&parts[1]),
        "not a Hugging Face repository URL: {url}"
    );
    let repo = format!("{}/{}", parts[0], parts[1]);
    let (revision, path) = match parts.get(2).map(String::as_str) {
        None => (None, None),
        Some("blob" | "resolve" | "tree") => {
            let revision = parts.get(3).context("hub URL names no revision")?.clone();
            let path = parts[4..].join("/");
            (Some(revision), (!path.is_empty()).then_some(path))
        }
        Some(other) => bail!("unsupported Hugging Face URL section {other:?}: {url}"),
    };
    Ok(Some(Reference {
        kind,
        repo,
        revision,
        path,
    }))
}

pub fn percent_decode(part: &str) -> Result<String> {
    let bytes = part.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3])?;
            out.push(u8::from_str_radix(hex, 16)?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    Ok(String::from_utf8(out)?)
}

#[derive(Clone, Debug)]
pub struct File {
    pub path: String,
    pub size: u64,
    pub sha256: Option<String>,
    /// Git blob id. The hub lists one for every file it stores outside LFS.
    pub git: Option<String>,
    /// The hub masked this file's digest: it does that on gated repos it won't serve to
    /// the caller.
    pub withheld: bool,
    pub url: Url,
}

#[derive(Debug)]
pub struct Plan {
    pub reference: Reference,
    /// The commit every file is fetched from.
    pub commit: String,
    pub files: Vec<File>,
    /// True when the reference named a single file.
    pub single_file: bool,
}

impl Plan {
    pub fn bytes(&self) -> u64 {
        self.files.iter().map(|file| file.size).sum()
    }
}

#[derive(Deserialize)]
struct Revision {
    sha: String,
}

#[derive(Deserialize)]
struct Entry {
    #[serde(rename = "type")]
    kind: String,
    path: String,
    #[serde(default)]
    oid: String,
    #[serde(default)]
    size: u64,
    lfs: Option<Lfs>,
}

#[derive(Deserialize)]
struct Lfs {
    oid: String,
    size: u64,
}

/// The Hugging Face token belongs to huggingface.co, or to the hub named by `HF_ENDPOINT`.
/// Mirrors and other registries never see it, even when they answer the same API.
fn takes_token(endpoint: &Url, chosen: Option<&Url>) -> bool {
    endpoint.scheme() == "https"
        && (endpoint.host_str() == Some("huggingface.co")
            && endpoint.port_or_known_default() == Some(443)
            || chosen.is_some_and(|chosen| chosen.origin() == endpoint.origin()))
}

pub struct Hub {
    client: Client,
    endpoint: Url,
    token: Option<HeaderValue>,
}

impl Hub {
    pub fn new(endpoint: Url) -> Result<Self> {
        let token = match token() {
            Some(token) if takes_token(&endpoint, self::endpoint().ok().as_ref()) => {
                let mut value = HeaderValue::try_from(format!("Bearer {token}"))
                    .context("HF_TOKEN contains invalid characters")?;
                value.set_sensitive(true);
                Some(value)
            }
            _ => None,
        };
        Ok(Self {
            client: Client::builder()
                .user_agent(concat!("synkrisis/", env!("CARGO_PKG_VERSION")))
                .timeout(std::time::Duration::from_secs(30))
                .build()?,
            endpoint,
            token,
        })
    }

    /// A client that never sends a token, for comparisons.
    pub fn anonymous(endpoint: Url) -> Result<Self> {
        let mut hub = Self::new(endpoint)?;
        hub.token = None;
        Ok(hub)
    }

    /// Whether transfers from the hub origin should carry the token too.
    pub fn authenticated(&self) -> bool {
        self.token.is_some()
    }

    /// The token for the transfer engine, scoped to the hub origin.
    pub fn bearer(&self) -> Option<(String, String)> {
        self.token.as_ref()?;
        Some((self.endpoint.origin().ascii_serialization(), token()?))
    }

    pub fn endpoint(&self) -> &Url {
        &self.endpoint
    }

    async fn get(&self, url: Url) -> Result<reqwest::Response> {
        let mut request = self.client.get(url.clone());
        if let Some(token) = &self.token
            && url.origin() == self.endpoint.origin()
        {
            request = request.header(AUTHORIZATION, token.clone());
        }
        let response = request.send().await.with_context(|| format!("GET {url}"))?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let hint = match status.as_u16() {
            401 | 403 if self.token.is_none() => {
                " (gated or private: accept the terms on the repo page, then give synkrisis a token)"
            }
            401 | 403 => " (the token lacks access: accept the terms on the repo page)",
            404 => " (no such repo, revision or path)",
            _ => "",
        };
        bail!("hub answered HTTP {status} for {url}{hint}")
    }

    fn api(&self, reference: &Reference, tail: &[&str]) -> Result<Url> {
        let mut url = self.endpoint.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|()| anyhow::anyhow!("hub endpoint cannot carry a path"))?;
            segments.clear().push("api").push(reference.kind.api());
            segments.extend(reference.repo.split('/'));
            for part in tail {
                segments.extend(part.split('/').filter(|part| !part.is_empty()));
            }
        }
        Ok(url)
    }

    fn file_url(&self, reference: &Reference, commit: &str, path: &str) -> Result<Url> {
        let mut url = self.endpoint.clone();
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|()| anyhow::anyhow!("hub endpoint cannot carry a path"))?;
            segments.clear();
            if reference.kind == Kind::Dataset {
                segments.push("datasets");
            }
            segments.extend(reference.repo.split('/'));
            segments.push("resolve").push(commit);
            segments.extend(path.split('/'));
        }
        Ok(url)
    }

    async fn tree(&self, reference: &Reference, commit: &str, path: &str) -> Result<Vec<Entry>> {
        let mut url = self.api(reference, &["tree", commit, path])?;
        url.query_pairs_mut().append_pair("recursive", "true");
        let mut entries = Vec::new();
        let mut next = Some(url);
        while let Some(url) = next.take() {
            let response = self.get(url).await?;
            next = response
                .headers()
                .get(LINK)
                .and_then(|link| link.to_str().ok())
                .and_then(next_link);
            let body = response.bytes().await?;
            let page: Vec<Entry> =
                serde_json::from_slice(&body).context("unexpected hub tree listing")?;
            entries.extend(page);
        }
        Ok(entries)
    }

    pub async fn resolve(&self, reference: Reference, include: &[String]) -> Result<Plan> {
        let revision = reference.revision.as_deref().unwrap_or("main");
        let body = self
            .get(self.api(&reference, &["revision", revision])?)
            .await?
            .bytes()
            .await?;
        let commit = serde_json::from_slice::<Revision>(&body)
            .context("unexpected hub revision answer")?
            .sha;
        ensure!(
            commit.len() == 40 && commit.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "hub returned an invalid commit id"
        );

        // A named path is a file (list its parent and pick it) or a directory.
        let mut single_file = false;
        let entries = match reference.path.as_deref() {
            None => self.tree(&reference, &commit, "").await?,
            Some(path) => {
                let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
                let siblings = self.tree(&reference, &commit, parent).await?;
                let file: Vec<Entry> = siblings
                    .into_iter()
                    .filter(|entry| entry.kind == "file" && entry.path == path)
                    .collect();
                if file.is_empty() {
                    self.tree(&reference, &commit, path).await?
                } else {
                    single_file = true;
                    file
                }
            }
        };
        let mut files = Vec::new();
        for entry in entries.into_iter().filter(|entry| entry.kind == "file") {
            if !include.is_empty()
                && !include.iter().any(|pattern| {
                    matches(pattern, &entry.path) || matches(pattern, name(&entry.path))
                })
            {
                continue;
            }
            crate::manifest::relative_path(&entry.path)
                .with_context(|| format!("hub path {:?} is not a safe file name", entry.path))?;
            let (size, sha256, withheld) = match entry.lfs {
                Some(lfs) if lfs.oid.bytes().all(|byte| byte == b'*') => (lfs.size, None, true),
                Some(lfs) => {
                    ensure!(
                        lfs.oid.len() == 64 && lfs.oid.bytes().all(|byte| byte.is_ascii_hexdigit()),
                        "hub listed an invalid LFS digest for {}",
                        entry.path
                    );
                    (lfs.size, Some(lfs.oid.to_ascii_lowercase()), false)
                }
                None => (entry.size, None, false),
            };
            // An LFS entry's own oid names the pointer file, not the content.
            let git = (sha256.is_none() && !withheld && entry.oid.len() == 40)
                .then(|| entry.oid.to_ascii_lowercase());
            files.push(File {
                git,
                url: self.file_url(&reference, &commit, &entry.path)?,
                path: entry.path,
                size,
                sha256,
                withheld,
            });
        }
        ensure!(
            !files.is_empty(),
            "nothing to fetch: {}@{} has no files{}",
            reference.repo,
            &commit[..12],
            if include.is_empty() {
                String::new()
            } else {
                format!(" matching {}", include.join(" "))
            }
        );
        files.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(Plan {
            reference,
            commit,
            files,
            single_file,
        })
    }

    /// Where a repo pull lands by default: `./<name>`.
    pub fn default_directory(reference: &Reference) -> PathBuf {
        PathBuf::from(name(&reference.repo))
    }

    pub fn page(&self, reference: &Reference) -> String {
        format!(
            "{}{}{}",
            self.endpoint,
            reference.kind.prefix(),
            reference.repo
        )
    }
}

fn name(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn next_link(header: &str) -> Option<Url> {
    header.split(',').find_map(|part| {
        let (target, parameters) = part.split_once(';')?;
        parameters
            .split(';')
            .any(|parameter| parameter.trim().replace(' ', "") == "rel=\"next\"")
            .then(|| {
                target
                    .trim()
                    .trim_start_matches('<')
                    .trim_end_matches('>')
                    .parse()
                    .ok()
            })
            .flatten()
    })
}

/// Shell-style `*` and `?` matching, the whole string.
pub fn matches(pattern: &str, text: &str) -> bool {
    let (pattern, text): (Vec<char>, Vec<char>) =
        (pattern.chars().collect(), text.chars().collect());
    let (mut p, mut t) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while t < text.len() {
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            star = Some((p, t));
            p += 1;
        } else if let Some((star_p, star_t)) = star {
            p = star_p + 1;
            t = star_t + 1;
            star = Some((star_p, star_t + 1));
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|&c| c == '*')
}

pub fn is_pattern(argument: &str) -> bool {
    argument.contains(['*', '?'])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hub() -> Url {
        "https://huggingface.co".parse().unwrap()
    }

    #[test]
    fn the_token_stays_with_the_hub_it_belongs_to() {
        let url = |s: &str| s.parse::<Url>().unwrap();
        let hub = url("https://huggingface.co");
        assert!(takes_token(&hub, Some(&hub)));
        assert!(takes_token(&hub, None));
        // Every other registry that ships, and lookalikes.
        for entry in crate::registry::RegistryConfig::default().registries {
            let own = entry.name == "huggingface";
            assert_eq!(
                takes_token(&url(&entry.endpoint), Some(&hub)),
                own,
                "{}",
                entry.name
            );
        }
        for other in [
            "http://huggingface.co",
            "https://huggingface.co:8443",
            "https://huggingface.co.example.org",
        ] {
            assert!(!takes_token(&url(other), Some(&hub)), "{other}");
        }
        // Someone who names their own hub means it.
        let own = url("https://hub.example.org");
        assert!(takes_token(&own, Some(&own)));
        assert!(!takes_token(
            &url("http://hub.example.org"),
            Some(&url("http://hub.example.org"))
        ));
    }

    #[test]
    fn reads_every_way_of_naming_a_repo_or_file() {
        let blob: Url = "https://huggingface.co/orcarouter/Qwen4-35B-A3B-abliterated-GGUF/blob/main/Qwen4-35B-A3B-abliterated-Mix-33G.gguf".parse().unwrap();
        assert_eq!(
            parse_url(&blob, &hub()).unwrap().unwrap(),
            Reference {
                kind: Kind::Model,
                repo: "orcarouter/Qwen4-35B-A3B-abliterated-GGUF".into(),
                revision: Some("main".into()),
                path: Some("Qwen4-35B-A3B-abliterated-Mix-33G.gguf".into()),
            }
        );
        let resolve: Url =
            "https://hf.co/datasets/org/set/resolve/abc123/dir/a%20b.json?download=true"
                .parse()
                .unwrap();
        let parsed = parse_url(&resolve, &hub()).unwrap().unwrap();
        assert_eq!(parsed.kind, Kind::Dataset);
        assert_eq!(parsed.path.as_deref(), Some("dir/a b.json"));
        let page: Url = "https://huggingface.co/org/repo".parse().unwrap();
        assert_eq!(parse_url(&page, &hub()).unwrap().unwrap().revision, None);
        let other: Url = "https://example.org/org/repo".parse().unwrap();
        assert!(parse_url(&other, &hub()).unwrap().is_none());

        assert_eq!(parse_short("org/repo").unwrap().repo, "org/repo");
        assert_eq!(
            parse_short("hf:org/repo@v1.0").unwrap().revision.as_deref(),
            Some("v1.0")
        );
        assert_eq!(parse_short("datasets/org/set").unwrap().kind, Kind::Dataset);
        for not_a_repo in [
            "file.json",
            "a/b/c",
            "./x",
            "../a/b",
            "org/",
            "a b/c",
            "org/repo@",
        ] {
            assert!(parse_short(not_a_repo).is_none(), "{not_a_repo}");
        }
    }

    #[test]
    fn globs_match_whole_names() {
        assert!(matches("*Q4_K_M*", "Qwen4-UD-Q4_K_M-00001-of-00002.gguf"));
        assert!(matches("*.gguf", "a.gguf"));
        assert!(!matches("*.gguf", "a.gguf.part"));
        assert!(matches(
            "model-0000?-of-*",
            "model-00003-of-00033.safetensors"
        ));
        assert!(!matches("config", "config.json"));
    }

    #[test]
    fn follows_the_next_page_link() {
        assert_eq!(
            next_link(r#"<https://huggingface.co/api/models/a/b/tree/x?cursor=abc>; rel="next""#)
                .unwrap()
                .as_str(),
            "https://huggingface.co/api/models/a/b/tree/x?cursor=abc"
        );
        assert!(next_link(r#"<https://x/y>; rel="prev""#).is_none());
    }
}
