//! Configurable model/artifact registries and seeding policy.
//!
//! Persists `<state>/registries.json` with ordered providers (`huggingface`, `openface`,
//! `huggingbay`, `pirateface`, `nostrface`) and default seeding settings so users can
//! enable/disable mirrors, point at custom endpoints or Nostr relays, and opt into
//! seeding open models after download.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use reqwest::Url;
use serde::{Deserialize, Serialize};

const VERSION: u8 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    /// Standard Hugging Face Hub API (`/api/models/...`, `/resolve/...`).
    HfHub,
    /// OpenFace drop-in `HF_ENDPOINT` + deterministic BitTorrent v2 + WebSeeds.
    OpenFace,
    /// Hugging Bay catalog/mirror registry.
    HuggingBay,
    /// Pirate Face magnet + BEP-19 WebSeed mirror.
    PirateFace,
    /// NostrFace decentralized Nostr (`kind:2003`) + BitTorrent archive.
    NostrFace,
}

impl ProviderKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::HfHub => "hf_hub",
            Self::OpenFace => "openface",
            Self::HuggingBay => "huggingbay",
            Self::PirateFace => "pirateface",
            Self::NostrFace => "nostrface",
        }
    }

    pub fn supports_hf_api(self) -> bool {
        matches!(self, Self::HfHub | Self::OpenFace)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct RegistryEntry {
    pub name: String,
    pub kind: ProviderKind,
    pub endpoint: String,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub relays: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default)]
pub struct SeedingPolicy {
    pub enabled: bool,
    pub seed_seconds: Option<u64>,
    pub seed_ratio_milli: Option<u64>,
    pub upload_bytes_per_second: Option<u64>,
    pub listen_port: Option<u16>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default)]
pub struct RegistryConfig {
    pub version: u8,
    pub registries: Vec<RegistryEntry>,
    pub seeding: SeedingPolicy,
}

impl Default for RegistryConfig {
    fn default() -> Self {
        Self {
            version: VERSION,
            registries: vec![
                RegistryEntry {
                    name: "huggingface".into(),
                    kind: ProviderKind::HfHub,
                    endpoint: "https://huggingface.co".into(),
                    enabled: true,
                    relays: Vec::new(),
                },
                RegistryEntry {
                    name: "openface".into(),
                    kind: ProviderKind::OpenFace,
                    endpoint: "https://openface.co".into(),
                    enabled: true,
                    relays: Vec::new(),
                },
                RegistryEntry {
                    name: "huggingbay".into(),
                    kind: ProviderKind::HuggingBay,
                    endpoint: "https://huggingbay.xyz".into(),
                    enabled: false,
                    relays: Vec::new(),
                },
                RegistryEntry {
                    name: "pirateface".into(),
                    kind: ProviderKind::PirateFace,
                    endpoint: "https://pirateface.co".into(),
                    enabled: false,
                    relays: Vec::new(),
                },
                RegistryEntry {
                    name: "nostrface".into(),
                    kind: ProviderKind::NostrFace,
                    endpoint: "https://nostrface.co".into(),
                    enabled: false,
                    relays: vec![
                        "wss://relay.damus.io".into(),
                        "wss://nos.lol".into(),
                        "wss://relay.nostr.band".into(),
                    ],
                },
            ],
            seeding: SeedingPolicy::default(),
        }
    }
}

impl RegistryConfig {
    pub fn path(state: &Path) -> PathBuf {
        state.join("registries.json")
    }

    pub fn load(state: &Path) -> Result<Self> {
        let path = Self::path(state);
        match std::fs::read(&path) {
            Ok(bytes) => {
                let config: Self =
                    serde_json::from_slice(&bytes).context("parse registries.json")?;
                ensure!(
                    config.version == VERSION,
                    "unsupported registries.json version {}",
                    config.version
                );
                Ok(config)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error).context("read registries.json"),
        }
    }

    pub fn save(&self, state: &Path) -> Result<()> {
        std::fs::create_dir_all(state).with_context(|| format!("create {}", state.display()))?;
        let path = Self::path(state);
        let temp = state.join("registries.json.tmp");
        let bytes = serde_json::to_vec_pretty(self)?;
        std::fs::write(&temp, bytes).context("write registries.json.tmp")?;
        std::fs::rename(&temp, &path).context("publish registries.json")?;
        Ok(())
    }

    pub fn find_mut(&mut self, name: &str) -> Result<&mut RegistryEntry> {
        self.registries
            .iter_mut()
            .find(|entry| entry.name.eq_ignore_ascii_case(name))
            .with_context(|| format!("unknown registry {name:?}"))
    }

    pub fn set_enabled(&mut self, name: &str, enabled: bool) -> Result<()> {
        self.find_mut(name)?.enabled = enabled;
        Ok(())
    }

    pub fn set_endpoint(&mut self, name: &str, endpoint: &str) -> Result<()> {
        let url: Url = endpoint.parse().context("invalid registry endpoint URL")?;
        ensure!(
            matches!(url.scheme(), "http" | "https") && url.host().is_some(),
            "registry endpoint must be an HTTP(S) URL"
        );
        self.find_mut(name)?.endpoint = endpoint.trim_end_matches('/').to_owned();
        Ok(())
    }

    /// Ordered `HF_ENDPOINT`-compatible URLs for `org/repo` pulls.
    /// If `preferred` is `Some`, only that named registry is returned.
    /// If `HF_ENDPOINT` is set in the environment and no `preferred` is specified,
    /// it takes top priority ahead of configured registries.
    pub fn hf_endpoints(&self, preferred: Option<&str>) -> Result<Vec<(String, Url)>> {
        let mut out = Vec::new();
        if let Some(name) = preferred {
            let entry = self
                .registries
                .iter()
                .find(|entry| entry.name.eq_ignore_ascii_case(name))
                .with_context(|| format!("unknown registry {name:?}"))?;
            ensure!(
                entry.kind.supports_hf_api(),
                "registry {:?} ({}) does not expose an HF-compatible API",
                entry.name,
                entry.kind.label()
            );
            let url: Url = entry
                .endpoint
                .parse()
                .with_context(|| format!("invalid endpoint for {}", entry.name))?;
            out.push((entry.name.clone(), url));
            return Ok(out);
        }

        if let Ok(env_endpoint) = std::env::var("HF_ENDPOINT") {
            let url: Url = env_endpoint.parse().context("HF_ENDPOINT is not a URL")?;
            out.push(("HF_ENDPOINT".into(), url));
        }

        for entry in &self.registries {
            if !entry.enabled || !entry.kind.supports_hf_api() {
                continue;
            }
            let url: Url = entry
                .endpoint
                .parse()
                .with_context(|| format!("invalid endpoint for {}", entry.name))?;
            if !out.iter().any(|(_, existing)| existing == &url) {
                out.push((entry.name.clone(), url));
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_includes_all_open_registries_and_roundtrips() {
        let dir = std::env::temp_dir().join(format!("synkrisis-reg-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        let mut cfg = RegistryConfig::load(&dir).unwrap();
        assert_eq!(cfg.registries.len(), 5);
        assert!(
            cfg.registries
                .iter()
                .any(|r| r.name == "openface" && r.enabled)
        );
        assert!(
            cfg.registries
                .iter()
                .any(|r| r.name == "huggingbay" && !r.enabled)
        );
        assert!(
            cfg.registries
                .iter()
                .any(|r| r.name == "pirateface" && !r.enabled)
        );
        assert!(
            cfg.registries
                .iter()
                .any(|r| r.name == "nostrface" && !r.enabled)
        );

        cfg.set_enabled("huggingbay", true).unwrap();
        cfg.set_endpoint("openface", "https://mirror.openface.co/")
            .unwrap();
        cfg.seeding.enabled = true;
        cfg.seeding.seed_ratio_milli = Some(2000);
        cfg.save(&dir).unwrap();

        let reloaded = RegistryConfig::load(&dir).unwrap();
        assert_eq!(reloaded, cfg);
        assert_eq!(
            reloaded
                .registries
                .iter()
                .find(|r| r.name == "openface")
                .unwrap()
                .endpoint,
            "https://mirror.openface.co"
        );
        let endpoints = reloaded.hf_endpoints(None).unwrap();
        assert!(endpoints.iter().any(|(name, _)| name == "huggingface"));
        assert!(endpoints.iter().any(|(name, _)| name == "openface"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
