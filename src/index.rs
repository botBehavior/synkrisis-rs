//! Opt-in catalog queries. No registry fallback, ambient tokens or background lookups.
use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value;
use std::{path::Path, time::Duration};

#[derive(Clone, Copy, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Hub,
    OpenFace,
    HuggingBay,
    NostrFace,
    BitFace,
    Torznab,
    Json,
}
#[derive(Clone, Debug, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub name: String,
    pub kind: Kind,
    pub endpoint: String,
    #[serde(default)]
    pub enabled: bool,
}
pub fn https(s: &str) -> Result<Url> {
    let u = Url::parse(s)?;
    ensure!(
        u.scheme() == "https"
            && u.username().is_empty()
            && u.password().is_none()
            && u.fragment().is_none(),
        "use HTTPS without embedded credentials or fragments"
    );
    Ok(u)
}
pub fn load(path: &Path) -> Result<Vec<Source>> {
    let data = match std::fs::read(path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(e.into()),
    };
    let rows: Vec<Source> = serde_json::from_slice(&data)?;
    validate(&rows)?;
    Ok(rows)
}
pub fn save(path: &Path, rows: &[Source]) -> Result<()> {
    crate::artifact::write(path, &serde_json::to_vec_pretty(rows)?)
}
pub fn validate(rows: &[Source]) -> Result<()> {
    ensure!(rows.len() <= 24, "at most 24 discovery sources");
    let mut names = std::collections::HashSet::new();
    for s in rows {
        ensure!(
            s.name.len() <= 36
                && !s.name.trim().is_empty()
                && !s.name.contains(char::is_control)
                && names.insert(&s.name),
            "use short unique source names"
        );
        ensure!(
            https(&s.endpoint)?.query().is_none(),
            "source addresses cannot contain queries"
        );
    }
    Ok(())
}
impl std::fmt::Display for Kind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Self::Hub => "Hub API",
                Self::Json => "JSON feed",
                Self::Torznab => "Torznab",
                Self::OpenFace => "OpenFace",
                Self::HuggingBay => "Hugging Bay",
                Self::NostrFace => "NostrFace",
                Self::BitFace => "Bit Face",
            }
        )
    }
}
#[derive(Clone, Debug)]
pub struct Hit {
    pub name: String,
    pub link: String,
    pub magnet: Option<(String, String)>,
    pub source: String,
    pub kind: Kind,
    pub size: Option<u64>,
    pub seeds: Option<u64>,
    pub trend: Option<i64>,
    pub downloads: Option<u64>,
    /// Commit or release the index says it holds.
    pub revision: Option<String>,
}
#[derive(Default, Debug, Clone)]
pub struct Results {
    pub hits: Vec<Hit>,
    pub errors: Vec<String>,
    pub term: String,
    pub trending: bool,
}

/// One platform's claim on a release. Seed counts, trend scores and sizes are
/// per-platform metrics and are never blended into one number.
#[derive(Clone, Debug)]
pub struct Platform {
    pub source: String,
    pub kind: Kind,
    pub link: String,
    pub seeds: Option<u64>,
    pub size: Option<u64>,
    pub trend: Option<i64>,
    pub downloads: Option<u64>,
    pub magnet: Option<(String, String)>,
}

/// A release collected across sources, in first-seen (interleaved rank) order.
#[derive(Clone, Debug)]
pub struct Group {
    pub name: String,
    pub platforms: Vec<Platform>,
}

/// Group hits by release name (case- and whitespace-insensitive), keeping each
/// platform's own metrics side by side.
pub fn aggregate(hits: &[Hit]) -> Vec<Group> {
    let mut names: Vec<String> = Vec::new();
    let mut groups: std::collections::HashMap<String, Group> = std::collections::HashMap::new();
    for h in hits {
        let name = h.name.trim();
        if name.is_empty() {
            continue;
        }
        let key = name.to_ascii_lowercase();
        let entry = groups.entry(key).or_insert_with(|| {
            names.push(name.to_owned());
            Group {
                name: name.to_owned(),
                platforms: Vec::new(),
            }
        });
        entry.platforms.push(Platform {
            source: h.source.clone(),
            kind: h.kind,
            link: h.link.clone(),
            seeds: h.seeds,
            size: h.size,
            trend: h.trend,
            downloads: h.downloads,
            magnet: h.magnet.clone(),
        });
    }
    names
        .iter()
        .map(|name| groups.remove(&name.to_ascii_lowercase()).unwrap())
        .collect()
}
fn safe_id(id: &str) -> bool {
    id.len() <= 200
        && id.split('/').count() <= 2
        && id.split('/').all(|p| {
            !p.is_empty()
                && !matches!(p, "." | "..")
                && p.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        })
}
#[derive(Deserialize)]
struct Rss {
    channel: Channel,
}
#[derive(Deserialize)]
struct Channel {
    #[serde(default)]
    item: Vec<Item>,
}
#[derive(Deserialize)]
struct Item {
    title: String,
    link: Option<String>,
    size: Option<u64>,
    #[serde(default)]
    attr: Vec<Attr>,
}
#[derive(Deserialize)]
struct Attr {
    #[serde(rename = "@name")]
    name: String,
    #[serde(rename = "@value")]
    value: String,
}

/// The v1 twin of a Bit Face entry's torrents, if present.
fn bitface_v1_magnet(item: &Value) -> Option<&str> {
    item["current_version"]["torrents"]
        .as_array()?
        .iter()
        .find(|torrent| torrent["type"].as_str() == Some("v1"))
        .and_then(|torrent| torrent["bt_link"].as_str())
}

// Only join by a BTIH identity. Model names can denote different releases.
fn association(hash: Option<&str>, magnet: Option<&str>) -> Option<(String, String)> {
    let hash = hash
        .filter(|v| v.len() == 40 && v.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_ascii_lowercase);
    if let Some(link) = magnet {
        if link.len() > 8192 || link.contains(char::is_control) {
            return None;
        }
        let parsed = crate::torrent::parse_magnet(link).ok()?;
        if hash.as_ref().is_some_and(|h| h != &parsed.info_hash) {
            return None;
        }
        let url = Url::parse(link).ok()?;
        if url
            .query_pairs()
            .filter(|(k, v)| k == "xt" && v.to_ascii_lowercase().starts_with("urn:btih:"))
            .count()
            != 1
        {
            return None;
        }
        return Some((parsed.info_hash, link.to_owned()));
    }
    hash.map(|h| {
        let link = format!("magnet:?xt=urn:btih:{h}");
        (h, link)
    })
}
fn parse(s: &Source, base: &Url, bytes: &[u8], term: &str) -> Result<Vec<Hit>> {
    use Kind::*;
    let root: Value = if s.kind == Torznab {
        let rss: Rss = quick_xml::de::from_reader(bytes)?;
        Value::Array(rss.channel.item.into_iter().map(|i|{
 let attr=|name:&str|i.attr.iter().find(|a|a.name==name).map(|a|a.value.as_str());
 let number=|name:&str|attr(name).and_then(|v|v.parse::<u64>().ok());
 let magnet=attr("magneturl");
 serde_json::json!({"name":i.title,"url":i.link.as_deref().or(magnet),"size":i.size.or_else(||number("size")),"seeds":number("seeders"),"hash":attr("infohash"),"magnet":magnet})
 }).collect())
    } else {
        serde_json::from_slice(bytes)?
    };
    let rows = match s.kind {
        Hub | Json | Torznab => &root,
        OpenFace => &root["items"],
        HuggingBay => &root["rows"],
        NostrFace => &root["archives"],
        BitFace => &root["data"]["items"],
    }
    .as_array()
    .context("unexpected catalog format")?;
    let needle = term.to_lowercase();
    let mut hits = Vec::new();
    for r in rows {
        let m = &r["manifest"];
        let (name, link, size, seeds) = match s.kind {
            Hub => {
                let id = r["id"]
                    .as_str()
                    .or_else(|| r["modelId"].as_str())
                    .unwrap_or("");
                if !safe_id(id) {
                    continue;
                }
                (id, base.join(id)?.to_string(), None, None)
            }
            OpenFace => {
                let hash = m["infohash_v2"].as_str().unwrap_or("");
                if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                    continue;
                }
                (
                    m["repo_id"].as_str().unwrap_or(""),
                    base.join(&format!("api/v1/torrents/{hash}.torrent"))?
                        .to_string(),
                    m["total_size_bytes"].as_u64(),
                    r["tracker_seeders"]
                        .as_u64()
                        .or_else(|| r["seeder_count"].as_u64()),
                )
            }
            HuggingBay => (
                r["repo"].as_str().unwrap_or(""),
                r["webUrl"].as_str().unwrap_or("").into(),
                r["sizeBytes"].as_u64(),
                None,
            ),
            NostrFace => (
                r["modelId"].as_str().unwrap_or(""),
                r["url"].as_str().unwrap_or("").into(),
                r["totalSize"].as_u64(),
                r["seeders"].as_u64(),
            ),
            BitFace => {
                let version = &r["current_version"];
                (
                    r["repo_id"].as_str().unwrap_or(""),
                    r["huggingface_url"].as_str().unwrap_or("").into(),
                    version["size_bytes"].as_u64(),
                    version["seeder_count"].as_u64(),
                )
            }
            Json | Torznab => (
                r["name"].as_str().unwrap_or(""),
                r["url"].as_str().unwrap_or("").into(),
                r["size"].as_u64(),
                r["seeds"].as_u64(),
            ),
        };
        if name.trim().is_empty()
            || name.len() > 300
            || name.contains(char::is_control)
            || link.len() > 4096
            || link.contains(char::is_control)
        {
            continue;
        }
        if matches!(s.kind, NostrFace | Json) && !name.to_lowercase().contains(&needle) {
            continue;
        }
        let Ok(url) = base.join(&link) else { continue };
        if link.is_empty()
            || (https(url.as_str()).is_err() && !link.starts_with("magnet:?xt=urn:bt"))
        {
            continue;
        }
        let magnet = match s.kind {
            OpenFace => association(m["infohash_v1"].as_str(), m["magnet_uri"].as_str()),
            NostrFace => association(r["infoHashHex"].as_str(), None),
            // Bit Face serves v1 and v2 twins; the v1 btih link carries the
            // identity the library joins on. v2-only links now route through
            // the engine; joins stay on btih.
            BitFace => association(None, bitface_v1_magnet(&r)),
            Json | Torznab => association(
                r["hash"].as_str(),
                r["magnet"]
                    .as_str()
                    .or_else(|| link.starts_with("magnet:?").then_some(link.as_str())),
            ),
            _ => None,
        };
        hits.push(Hit {
            magnet,
            name: name.into(),
            link: url.into(),
            source: s.name.clone(),
            kind: s.kind,
            size,
            seeds,
            revision: r["current_version"]["revision"]
                .as_str()
                .or_else(|| m["revision"].as_str())
                .or_else(|| r["sha"].as_str())
                .filter(|v| v.len() == 40 && v.bytes().all(|b| b.is_ascii_hexdigit()))
                .map(str::to_owned),
            trend: r["trendingScore"].as_i64(),
            downloads: r["downloadCount"]
                .as_u64()
                .or_else(|| r["downloads"].as_u64()),
        });
    }
    if s.kind == NostrFace {
        hits.sort_by_key(|h| std::cmp::Reverse(h.seeds))
    }
    hits.truncate(100);
    Ok(hits)
}
pub async fn lookup(s: &Source, term: &str, trending: bool) -> Result<Vec<Hit>> {
    use Kind::*;
    let mut base = https(&s.endpoint)?;
    let mut url = base.clone();
    if !matches!(s.kind, Json | Torznab) {
        base.path_segments_mut().unwrap().pop_if_empty().push("");
        url = base.join(match s.kind {
            Hub => "api/models",
            OpenFace => "api/v1/repos",
            HuggingBay => "api/v1/search",
            NostrFace => "api/stats.json",
            BitFace => "api/v1/models",
            _ => unreachable!(),
        })?;
    }
    if !matches!(s.kind, Json | NostrFace) {
        let mut q = url.query_pairs_mut();
        q.append_pair("limit", "40");
        if s.kind == Torznab {
            q.append_pair("t", "search");
        }
        if !term.is_empty() {
            q.append_pair(if s.kind == Hub { "search" } else { "q" }, term);
        }
        if trending && s.kind == Hub {
            q.append_pair("sort", "trendingScore");
        }
        if s.kind == OpenFace {
            q.append_pair("slim", "1");
            if trending {
                q.append_pair("sort", "seeders_desc");
            }
        }
        if s.kind == BitFace {
            // The API honors page_size (default 12) and ignores unknown params.
            q.append_pair("page_size", "40");
        }
    }
    let data = read(url).await?;
    parse(s, &base, &data, term)
}
pub async fn search(sources: Vec<Source>, term: String, trending: bool) -> Results {
    let mut out = Results {
        term: term.clone(),
        trending,
        ..Default::default()
    };
    let mut responses = stream::iter(sources.into_iter().filter(|s| s.enabled))
        .map(|s| {
            let t = term.clone();
            async move {
                let r = lookup(&s, &t, trending).await;
                (s.name, r)
            }
        })
        .buffered(4);
    let mut ranked = vec![];
    while let Some((name, result)) = responses.next().await {
        match result {
            Ok(mut rows) => {
                if trending {
                    rows.sort_by_key(|h| std::cmp::Reverse((h.trend, h.seeds, h.downloads)))
                }
                ranked.extend(rows.into_iter().enumerate())
            }
            Err(e) => out.errors.push(format!("{name} · {e}")),
        }
    }
    // Each index has a different metric. Interleave by position within its own results.
    ranked.sort_by_key(|(rank, _)| *rank);
    out.hits = ranked.into_iter().map(|(_, h)| h).collect();
    out
}
pub async fn read(url: Url) -> Result<Vec<u8>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        // Some catalog APIs (Bit Face) answer a missing User-Agent with 403.
        .user_agent(concat!(
            "synkrisis/",
            env!("CARGO_PKG_VERSION"),
            " (discovery)"
        ))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut response = client.get(url).send().await.context("connection failed")?;
    ensure!(response.status().is_success(), "HTTP {}", response.status());
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            bytes.len() + chunk.len() <= 8 * 1024 * 1024,
            "results too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub async fn files(base: String, id: String) -> Result<Vec<(String, String)>> {
    let mut url = Url::parse(&base)?;
    ensure!(
        url.scheme() == "https" && url.path().ends_with(&format!("/{id}")),
        "unexpected model link"
    );
    let prefix = url.path().strip_suffix(&id).unwrap().to_owned();
    url.set_path(&format!("{prefix}api/models/{id}"));
    let bytes = read(url).await?;
    links(&base, &bytes)
}

fn links(base: &str, bytes: &[u8]) -> Result<Vec<(String, String)>> {
    #[derive(serde::Deserialize)]
    struct File {
        rfilename: String,
    }
    #[derive(serde::Deserialize)]
    struct Metadata {
        sha: String,
        siblings: Vec<File>,
    }
    let meta: Metadata = serde_json::from_slice(bytes)?;
    ensure!(
        matches!(meta.sha.len(), 40 | 64) && meta.sha.bytes().all(|b| b.is_ascii_hexdigit()),
        "missing immutable revision"
    );
    let mut out = vec![];
    for file in meta.siblings {
        let path = file.rfilename;
        if path.len() > 1024
            || path.contains(char::is_control)
            || path.contains('\\')
            || path.split('/').any(|part| matches!(part, "" | "." | ".."))
        {
            continue;
        }
        let mut url = Url::parse(base)?;
        url.path_segments_mut()
            .unwrap()
            .push("resolve")
            .push(&meta.sha)
            .extend(path.split('/'));
        out.push((path, url.to_string()));
    }
    out.sort();
    Ok(out)
}

#[test]
fn file_links_are_revision_pinned_and_encoded() {
    let rows=links("https://example.org/pub/name",br#"{"sha":"1111111111111111111111111111111111111111","siblings":[{"rfilename":"dir/my #1.gguf"},{"rfilename":"../private"},{"rfilename":"/escape"}]}"#).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].1,
        "https://example.org/pub/name/resolve/1111111111111111111111111111111111111111/dir/my%20%231.gguf"
    );
}

#[test]
fn aggregate_groups_releases_across_platforms_without_blending() {
    let mk = |name: &str, source: &str, kind: Kind, seeds: Option<u64>| Hit {
        name: name.into(),
        link: format!("https://{source}.example/x"),
        magnet: None,
        source: source.into(),
        kind,
        size: None,
        seeds,
        trend: None,
        downloads: None,
        revision: None,
    };
    let hits = vec![
        mk("Qwen/Qwen3-32B", "Bit Face", Kind::BitFace, Some(13)),
        mk("qwen/qwen3-32b", "OpenFace", Kind::OpenFace, Some(36)),
        mk("EleutherAI/pythia-160m", "Hub API", Kind::Hub, None),
    ];
    let groups = aggregate(&hits);
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].name, "Qwen/Qwen3-32B");
    assert_eq!(groups[0].platforms.len(), 2);
    assert_eq!(groups[0].platforms[0].seeds, Some(13));
    assert_eq!(groups[0].platforms[1].seeds, Some(36));
    assert_eq!(groups[1].platforms.len(), 1);
}

#[test]
fn catalogs_are_opt_in_and_validate_links() {
    assert!(
        load(Path::new("missing-discovery-source.json"))
            .unwrap()
            .is_empty()
    );
    let mut s = Source {
        name: "Example".into(),
        kind: Kind::Hub,
        endpoint: "https://index.example".into(),
        enabled: true,
    };
    let base = https(&s.endpoint).unwrap();
    let hits=parse(&s,&base,br#"[{"id":"org/release"},{"modelId":"model"},{"id":"../x"},{"id":"//elsewhere"},{"id":"a?b"}]"#,"").unwrap();
    assert_eq!(hits.len(), 2);
    s.kind = Kind::Torznab;
    let hits=parse(&s,&base,br#"<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel><item><title>Model</title><link>https://index.example/release</link><torznab:attr name="seeders" value="14"/></item></channel></rss>"#,"").unwrap();
    assert_eq!(hits[0].seeds, Some(14));
    s.kind = Kind::Json;
    let hits=parse(&s,&base,br#"[{"name":"book","url":"file:///etc/passwd"},{"name":"Book","url":"https://index.example/a"},{"name":"other","url":"https://index.example/b"}]"#,"book").unwrap();
    assert_eq!(hits.len(), 1)
}
#[tokio::test]
#[ignore = "explicit network test with operator-supplied catalog file"]
async fn configured_catalogs() {
    let sources = load(Path::new(
        &std::env::var("SYNKRISIS_TEST_CATALOGS").unwrap(),
    ))
    .unwrap();
    for trend in [false, true] {
        let r = search(
            sources.clone(),
            if trend { String::new() } else { "qwen".into() },
            trend,
        )
        .await;
        println!("trending={trend} errors {:?}", r.errors);
        for s in sources.iter().filter(|s| s.enabled) {
            println!(
                "{}: {} hits",
                s.name,
                r.hits.iter().filter(|h| h.source == s.name).count()
            )
        }
        assert!(!r.hits.is_empty())
    }
}

#[test]
fn bitface_entries_map_counts_and_v1_identity() {
    let src = Source {
        name: "Bit Face".into(),
        kind: Kind::BitFace,
        enabled: true,
        endpoint: "https://api.bitface.co".into(),
    };
    let data = br#"{"data":{"items":[
      {"repo_id":"org/model","huggingface_url":"https://huggingface.co/org/model",
       "current_version":{"size_bytes":123,"seeder_count":2,"torrents":[
         {"type":"v2","bt_link":"magnet:?xt=urn:btmh:1220aa"},
         {"type":"v1","bt_link":"magnet:?xt=urn:btih:0123456789012345678901234567890123456789&tr=https%3A%2F%2Ftr1.bitface.co%2Fannounce"}]}},
      {"repo_id":"org/nameless","huggingface_url":"https://huggingface.co/org/nameless",
       "current_version":{"torrents":[{"type":"v2","bt_link":"magnet:?xt=urn:btmh:1220bb"}]}}
    ]}}"#;
    let hits = parse(&src, &https(&src.endpoint).unwrap(), data, "model").unwrap();
    assert_eq!(hits.len(), 2);
    let model = &hits[0];
    assert_eq!(model.name, "org/model");
    assert_eq!(model.link, "https://huggingface.co/org/model");
    assert_eq!(model.size, Some(123));
    assert_eq!(model.seeds, Some(2));
    let (hash, link) = model.magnet.as_ref().unwrap();
    assert_eq!(hash, "0123456789012345678901234567890123456789");
    assert!(link.contains("&tr="));
    assert!(hits[1].magnet.is_none());
}

#[test]
fn torznab_magnets_retain_trackers_and_require_consistent_hashes() {
    let src = Source {
        name: "Index".into(),
        kind: Kind::Torznab,
        enabled: true,
        endpoint: "https://index.example/api".into(),
    };
    let data=br#"<rss xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel><item><title>Weights</title><torznab:attr name="infohash" value="0123456789012345678901234567890123456789"/><torznab:attr name="magneturl" value="magnet:?xt=urn:btih:0123456789012345678901234567890123456789&amp;tr=https%3A%2F%2Ftracker.example"/></item></channel></rss>"#;
    let rows = parse(&src, &https(&src.endpoint).unwrap(), data, "").unwrap();
    let (hash, link) = rows[0].magnet.as_ref().unwrap();
    assert_eq!(hash, "0123456789012345678901234567890123456789");
    assert!(link.contains("&tr="));
    assert!(association(Some(&"f".repeat(40)), Some(link)).is_none());
    assert!(association(None, Some(&format!("{link}&xt=urn:btih:{hash}"))).is_none());
}
