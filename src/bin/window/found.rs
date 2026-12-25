//! What a search turned up, and what a pasted link turns out to be.
use std::path::Path;

use reqwest::Url;
use synkrisis::{
    hub,
    index::{self, Hit, Kind, Platform},
    torrent,
};

/// One release and every way to get it.
#[derive(Debug, Clone, Default)]
pub struct Found {
    pub name: String,
    pub platforms: Vec<Platform>,
    /// Its repository on the Hub, when it has one.
    pub repo: Option<String>,
    /// A plain file at an address.
    pub file: Option<String>,
}

impl Found {
    pub fn new(name: String, platforms: Vec<Platform>) -> Self {
        let endpoint = hub::endpoint().ok();
        let repo = platforms.iter().find_map(|p| {
            let url = Url::parse(&p.link).ok()?;
            let found = hub::parse_url(&url, endpoint.as_ref()?).ok()??;
            found.path.is_none().then(|| p.link.clone())
        });
        // Model indexes name things the way the Hub does, link or no link.
        let models = platforms
            .iter()
            .any(|p| !matches!(p.kind, Kind::Json | Kind::Torznab));
        let repo =
            repo.or_else(|| (models && hub::parse_short(&name).is_some()).then(|| name.clone()));
        let file = platforms
            .iter()
            .filter(|p| matches!(p.kind, Kind::Json | Kind::Torznab))
            .find(|p| p.link.starts_with("https://") && !torrent::is_torrent(&p.link))
            .map(|p| p.link.clone());
        Self {
            name,
            platforms,
            repo,
            file,
        }
    }

    /// What someone pasted. `None` means it reads like a search.
    pub fn pasted(what: &str) -> Option<Result<Self, String>> {
        let named = |name: &str| Self {
            name: name.to_owned(),
            ..Default::default()
        };
        if torrent::is_torrent(what) {
            let magnet = torrent::parse_magnet(what).ok();
            let hash = magnet
                .as_ref()
                .map(|m| m.info_hash.clone())
                .filter(|h| !h.is_empty())
                .or_else(|| (what.len() == 40).then(|| what.to_ascii_lowercase()));
            let name = magnet
                .and_then(|m| m.display_name)
                .or_else(|| hash.as_ref().map(|h| h[..12].to_owned()))
                .or_else(|| Some(Path::new(what).file_stem()?.to_string_lossy().into_owned()))
                .unwrap_or_else(|| "Torrent".into());
            let mut found = named(&name);
            found.platforms.push(Platform {
                source: "Your link".into(),
                kind: Kind::Torznab,
                link: what.into(),
                seeds: None,
                size: None,
                trend: None,
                downloads: None,
                magnet: hash.map(|h| (h, what.to_owned())),
            });
            return Some(Ok(found));
        }
        let url = Url::parse(what)
            .ok()
            .filter(|u| matches!(u.scheme(), "http" | "https" | "git" | "ssh" | "rad"))?;
        if !matches!(url.scheme(), "http" | "https") || url.path().ends_with(".git") {
            return Some(Err("Synkrisis can't get git repositories yet".into()));
        }
        if let Ok(endpoint) = hub::endpoint() {
            match hub::parse_url(&url, &endpoint) {
                Ok(Some(reference)) => {
                    let mut found = named(&reference.repo);
                    match reference.path {
                        Some(path) => {
                            found.name = path.rsplit('/').next().unwrap_or(&path).to_owned();
                            found.file = Some(what.into())
                        }
                        None => found.repo = Some(what.into()),
                    }
                    return Some(Ok(found));
                }
                Err(e) => return Some(Err(format!("{e:#}"))),
                Ok(None) => {}
            }
        }
        let last = url
            .path_segments()
            .and_then(|mut parts| parts.rfind(|p| !p.is_empty()))
            .and_then(|p| hub::percent_decode(p).ok())
            .unwrap_or_else(|| url.host_str().unwrap_or("Download").to_owned());
        let mut found = named(&last);
        found.file = Some(what.into());
        Some(Ok(found))
    }

    /// Exactly what was typed, with or without who published it.
    pub fn is(&self, term: &str) -> bool {
        let last = self.name.rsplit('/').next().unwrap_or_default();
        self.name.eq_ignore_ascii_case(term) || last.eq_ignore_ascii_case(term)
    }

    /// The best attended swarm: its link, and how many are seeding it.
    pub fn swarm(&self) -> Option<(String, Option<u64>)> {
        self.platforms
            .iter()
            .filter_map(|p| {
                let link = match &p.magnet {
                    Some((_, link)) => link.clone(),
                    None if torrent::is_torrent(&p.link) => p.link.clone(),
                    None => return None,
                };
                Some((link, p.seeds))
            })
            // On a tie a magnet beats a file that has to be fetched first.
            .max_by_key(|(link, seeds)| (*seeds, link.starts_with("magnet:")))
    }

    /// People seeding it, across separate swarms. Two indexes that watch one swarm see the
    /// same people, so only the higher count of the two is used.
    pub fn seeders(&self) -> Option<u64> {
        let mut swarms: Vec<(&str, u64)> = Vec::new();
        for p in &self.platforms {
            let Some(seeds) = p.seeds else { continue };
            let key = p
                .magnet
                .as_ref()
                .map_or(p.source.as_str(), |(hash, _)| hash);
            match swarms.iter_mut().find(|(k, _)| *k == key) {
                Some((_, most)) => *most = seeds.max(*most),
                None => swarms.push((key, seeds)),
            }
        }
        (!swarms.is_empty()).then(|| swarms.iter().map(|(_, n)| n).sum())
    }

    pub fn size(&self) -> Option<u64> {
        self.platforms.iter().filter_map(|p| p.size).max()
    }

    fn wanted(&self) -> u64 {
        self.platforms
            .iter()
            .filter_map(|p| p.downloads)
            .max()
            .unwrap_or(0)
    }
}

/// Each index measures something different, so take turns by position in its own list.
pub fn gather(answers: &[(String, Vec<Hit>)]) -> Vec<Found> {
    let longest = answers
        .iter()
        .map(|(_, hits)| hits.len())
        .max()
        .unwrap_or(0);
    let mut hits = Vec::new();
    for rank in 0..longest {
        hits.extend(answers.iter().filter_map(|(_, all)| all.get(rank)).cloned());
    }
    index::aggregate(&hits)
        .into_iter()
        .map(|g| Found::new(g.name, g.platforms))
        .collect()
}

/// Fewest people first, and among those the ones most people want.
/// Only where an index actually counted, because not listed isn't the same as nobody.
pub fn fading(all: &[Found]) -> Vec<Found> {
    let mut few: Vec<Found> = all
        .iter()
        .filter(|f| f.seeders().is_some_and(|n| n <= 3))
        .cloned()
        .collect();
    few.sort_by_key(|f| (f.seeders(), std::cmp::Reverse(f.wanted())));
    few
}

#[cfg(test)]
mod tests {
    use super::*;

    fn platform(source: &str, hash: &str, seeds: u64) -> Platform {
        Platform {
            source: source.into(),
            kind: Kind::BitFace,
            link: "https://index.example/x".into(),
            seeds: Some(seeds),
            size: None,
            trend: None,
            downloads: None,
            magnet: Some((hash.into(), format!("magnet:?xt=urn:btih:{hash}"))),
        }
    }

    #[test]
    fn one_swarm_seen_twice_is_not_counted_twice() {
        let (a, b) = ("a".repeat(40), "b".repeat(40));
        let found = Found::new(
            "org/model".into(),
            vec![
                platform("X", &a, 5),
                platform("Y", &a, 7),
                platform("Z", &b, 2),
            ],
        );
        assert_eq!(found.seeders(), Some(9));
        assert!(found.swarm().unwrap().0.ends_with(&a));
    }

    #[test]
    fn pasted_links_are_told_apart_from_searches() {
        let read = |s: &str| Found::pasted(s).map(|r| r.unwrap());
        assert!(read("qwen 32b").is_none());
        assert!(read("Qwen/Qwen3-32B").is_none());
        let hash = "0123456789012345678901234567890123456789";
        assert_eq!(read(hash).unwrap().name, "012345678901");
        let magnet = format!("magnet:?xt=urn:btih:{hash}&dn=Weights");
        assert_eq!(read(&magnet).unwrap().name, "Weights");
        assert!(read(&magnet).unwrap().swarm().is_some());
        let repo = read("https://huggingface.co/org/model").unwrap();
        assert_eq!(
            (repo.name.as_str(), repo.repo.is_some()),
            ("org/model", true)
        );
        let one = read("https://huggingface.co/org/model/resolve/main/a/b.gguf").unwrap();
        assert_eq!((one.name.as_str(), one.repo.is_none()), ("b.gguf", true));
        let file = read("https://example.org/iso/big%20disc.iso").unwrap();
        assert_eq!(
            (file.name.as_str(), file.file.is_some()),
            ("big disc.iso", true)
        );
        assert!(Found::pasted("https://example.org/a.git").unwrap().is_err());
    }
}
