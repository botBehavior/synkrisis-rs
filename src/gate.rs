//! The safe-file pass: hash, content sniffing, malware scan, verdict, receipt.
//!
//! Runs over every completed torrent file before delivery. Verdicts are hard failures
//! only on an extension-vs-content mismatch for a sniffable type or a clamscan hit;
//! everything else is recorded as a warning. `file(1)` is cross-checked when present
//! and never required; neither is clamscan.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use serde::Serialize;
use sha2::{Digest, Sha256};

/// Files over this size are delivered, but warned about.
pub const BIG_FILE_BYTES: u64 = 20 << 30;

const HEAD_BYTES: usize = 8 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Mkv,
    Mp4,
    Zip,
    Rar,
    SevenZ,
    Gzip,
    Xz,
    Zstd,
    Elf,
    Pe,
    Png,
    Jpeg,
    Text,
    Unknown,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Mkv => "mkv",
            Self::Mp4 => "mp4",
            Self::Zip => "zip",
            Self::Rar => "rar",
            Self::SevenZ => "7z",
            Self::Gzip => "gzip",
            Self::Xz => "xz",
            Self::Zstd => "zstd",
            Self::Elf => "elf",
            Self::Pe => "pe",
            Self::Png => "png",
            Self::Jpeg => "jpeg",
            Self::Text => "text",
            Self::Unknown => "unknown",
        }
    }

    fn archive(self) -> bool {
        matches!(
            self,
            Self::Zip | Self::Rar | Self::SevenZ | Self::Gzip | Self::Xz | Self::Zstd
        )
    }

    fn executable(self) -> bool {
        matches!(self, Self::Elf | Self::Pe)
    }
}

/// Magic-byte sniffing over the head of a file (and its whole-buffer text check).
pub fn sniff(head: &[u8]) -> Kind {
    if head.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
        return Kind::Mkv;
    }
    if head.len() >= 12 && &head[4..8] == b"ftyp" {
        return Kind::Mp4;
    }
    if head.starts_with(b"PK\x03\x04")
        || head.starts_with(b"PK\x05\x06")
        || head.starts_with(b"PK\x07\x08")
    {
        return Kind::Zip;
    }
    if head.starts_with(b"Rar!\x1a\x07") {
        return Kind::Rar;
    }
    if head.starts_with(&[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c]) {
        return Kind::SevenZ;
    }
    if head.starts_with(&[0x1f, 0x8b]) {
        return Kind::Gzip;
    }
    if head.starts_with(&[0xfd, b'7', b'z', 0xbc, 0xaf, 0x27, 0x1c]) {
        return Kind::Xz;
    }
    if head.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
        return Kind::Zstd;
    }
    if head.starts_with(&[0x7f, b'E', b'L', b'F']) {
        return Kind::Elf;
    }
    if head.starts_with(b"MZ") {
        return Kind::Pe;
    }
    if head.starts_with(&[0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a]) {
        return Kind::Png;
    }
    if head.starts_with(&[0xff, 0xd8, 0xff]) {
        return Kind::Jpeg;
    }
    if is_plain_text(head) {
        return Kind::Text;
    }
    Kind::Unknown
}

fn is_plain_text(buffer: &[u8]) -> bool {
    if buffer.is_empty() {
        return true;
    }
    let mut printable = 0;
    let mut other = 0;
    for &byte in buffer {
        match byte {
            0 => return false,
            9 | 10 | 13 | 32..=126 | 127 => printable += 1,
            _ if byte >= 0x80 => printable += 1,
            _ => other += 1,
        }
    }
    printable * 4 >= other
}

/// The content kind an extension promises, when it promises one.
pub fn kind_for_extension(extension: &str) -> Option<Kind> {
    match extension.to_ascii_lowercase().as_str() {
        "mkv" | "webm" => Some(Kind::Mkv),
        "mp4" | "m4v" | "mov" | "m4a" | "mp4v" => Some(Kind::Mp4),
        "zip" => Some(Kind::Zip),
        "rar" => Some(Kind::Rar),
        "7z" => Some(Kind::SevenZ),
        "gz" | "tgz" => Some(Kind::Gzip),
        "xz" => Some(Kind::Xz),
        "zst" | "zstd" => Some(Kind::Zstd),
        "elf" | "so" => Some(Kind::Elf),
        "exe" | "dll" | "com" => Some(Kind::Pe),
        "png" => Some(Kind::Png),
        "jpg" | "jpeg" => Some(Kind::Jpeg),
        "txt" | "md" | "nfo" | "srt" | "csv" | "json" | "log" => Some(Kind::Text),
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Ok,
    Warn,
    Fail,
}

#[derive(Clone, Debug)]
pub struct Verdict {
    pub level: Level,
    pub warnings: Vec<String>,
    pub failure: Option<String>,
}

/// The gate rules, without touching the disk: content kind against extension, size,
/// and whatever the scan tool said.
pub fn judge(kind: Kind, extension: Option<&str>, bytes: u64, scan: &str) -> Verdict {
    let mut warnings = Vec::new();
    let mut failure = None;
    let mut level = Level::Ok;
    let mut fail = |message: String| {
        failure = Some(message);
        level = Level::Fail;
    };

    if let Some(ext_kind) = extension.and_then(kind_for_extension)
        && kind != Kind::Unknown
        && ext_kind != kind
    {
        fail(format!(
            "extension promises {}, content sniffs as {}",
            ext_kind.name(),
            kind.name()
        ));
    }
    if kind.executable() && extension.is_none_or(|ext| kind_for_extension(ext) != Some(kind)) {
        warnings.push("executable with no matching extension".into());
    }
    if kind.archive() {
        warnings.push("archive content".into());
    }
    if kind == Kind::Unknown {
        warnings.push("unknown binary content".into());
    }
    if bytes > BIG_FILE_BYTES {
        warnings.push(format!("over {} GB", BIG_FILE_BYTES / 1_000_000_000));
    }
    if scan.starts_with("infected") {
        fail(format!("scan: {scan}"));
    } else if scan.starts_with("error") {
        warnings.push(format!("scan: {scan}"));
    }
    if failure.is_none() && !warnings.is_empty() && level == Level::Ok {
        level = Level::Warn;
    }
    Verdict {
        level,
        warnings,
        failure,
    }
}

/// Where an external scan tool lives, if it does.
pub fn find(program: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|dir| dir.join(program))
        .find(|candidate| candidate.is_file())
}

/// One file, fully inspected: hashed, sniffed, scanned, judged.
pub struct Inspection {
    pub bytes: u64,
    pub sha256: String,
    pub kind: Kind,
    pub scan: String,
    pub verdict: Verdict,
}

pub async fn inspect(path: &Path, scan: &str) -> Result<Inspection> {
    let path = path.to_owned();
    let scan = scan.to_owned();
    tokio::task::spawn_blocking(move || {
        use std::io::Read;
        let mut file =
            std::fs::File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let mut head = vec![0; HEAD_BYTES];
        let first = file.read(&mut head)?;
        let mut hash = Sha256::new();
        let mut bytes = first as u64;
        hash.update(&head[..first]);
        let mut buffer = vec![0; 2 * 1024 * 1024];
        loop {
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            hash.update(&buffer[..count]);
            bytes += count as u64;
        }
        head.truncate(first);
        let kind = sniff(&head);
        Ok(Inspection {
            bytes,
            sha256: format!("{:x}", hash.finalize()),
            kind,
            verdict: judge(
                kind,
                path.extension().and_then(|e| e.to_str()),
                bytes,
                &scan,
            ),
            scan,
        })
    })
    .await?
}

/// Scan one file with clamscan when it is on PATH. Absence is recorded, not failed.
pub async fn scan_file(path: &Path, clamscan: Option<&Path>) -> Result<String> {
    let Some(clamscan) = clamscan else {
        return Ok("unavailable".into());
    };
    let output = tokio::process::Command::new(clamscan)
        .arg("--no-summary")
        .arg(path)
        .kill_on_drop(true)
        .output()
        .await;
    match output {
        Ok(output) => match output.status.code() {
            Some(0) => Ok("clean".into()),
            Some(1) => {
                let text = String::from_utf8_lossy(&output.stdout);
                let hit = text
                    .lines()
                    .find(|line| line.contains(':') && line.contains("FOUND"))
                    .map(|line| line.trim().to_owned())
                    .unwrap_or_else(|| "infected".into());
                Ok(format!("infected: {hit}"))
            }
            other => Ok(format!(
                "error (exit {})",
                other.map_or("signal".into(), |code| code.to_string())
            )),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok("unavailable".into()),
        Err(error) => Err(error).context("run clamscan"),
    }
}

/// Scan many files in one run, because loading the signatures takes far longer than most
/// files do. Answers come in the order asked. A file the scanner didn't clear by name is
/// scanned by itself, so nothing passes on the strength of a run it was only part of.
pub async fn scan_files(paths: &[PathBuf], clamscan: Option<&Path>) -> Result<Vec<String>> {
    let mut clean = std::collections::HashSet::new();
    let named = |path: &PathBuf| {
        path.to_str()
            .map(str::to_owned)
            .filter(|p| !p.contains('\n'))
    };
    if let Some(clamscan) = clamscan.filter(|_| paths.len() > 1) {
        let list: Vec<String> = paths.iter().filter_map(named).collect();
        let folder = std::env::temp_dir();
        let file = folder.join(format!("synkrisis-scan-{}", crate::sharing::nonce()?));
        tokio::fs::write(&file, list.join("\n") + "\n").await?;
        let output = tokio::process::Command::new(clamscan)
            .arg("--no-summary")
            .arg(format!("--file-list={}", file.display()))
            .kill_on_drop(true)
            .output()
            .await;
        let _ = tokio::fs::remove_file(&file).await;
        if let Ok(output) = output {
            clean.extend(
                String::from_utf8_lossy(&output.stdout)
                    .lines()
                    .filter_map(|line| line.strip_suffix(": OK"))
                    .map(str::to_owned),
            );
        }
    }
    let mut results = Vec::with_capacity(paths.len());
    for path in paths {
        results.push(if named(path).is_some_and(|p| clean.contains(&p)) {
            "clean".into()
        } else {
            scan_file(path, clamscan).await?
        });
    }
    Ok(results)
}

#[derive(Clone, Debug, Serialize)]
pub struct Delivered {
    pub path: String,
    /// "hardlink" or "copy".
    pub method: &'static str,
}

#[derive(Clone, Debug, Serialize)]
pub struct FileReport {
    pub name: String,
    pub bytes: u64,
    pub sha256: String,
    pub content: String,
    pub scan: String,
    pub verdict: String,
    pub warnings: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivered: Option<Delivered>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Receipt {
    pub version: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub info_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub files: Vec<FileReport>,
    /// The `--only` regex a torrent fetch was restricted to, when one was given.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selection: Option<String>,
    /// What the piece hashes were checked against before this receipt: `full` —
    /// every claimed piece hash-verified in this session; `sampled` — a resumed
    /// fastresume bitmap trusted after librqbit's sampled recheck only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub piece_check: Option<&'static str>,
}

impl Receipt {
    pub fn assemble(
        info_hash: Option<String>,
        name: Option<String>,
        inspections: Vec<(String, Inspection)>,
    ) -> Result<Self> {
        ensure!(!inspections.is_empty(), "the gate ran over no files");
        let files = inspections
            .into_iter()
            .map(|(name, inspection)| FileReport {
                name,
                bytes: inspection.bytes,
                sha256: inspection.sha256,
                content: inspection.kind.name().to_owned(),
                scan: inspection.scan,
                verdict: verdict_name(inspection.verdict.level),
                warnings: inspection.verdict.warnings,
                failure: inspection.verdict.failure,
                delivered: None,
            })
            .collect();
        Ok(Self {
            version: 1,
            info_hash,
            name,
            files,
            selection: None,
            piece_check: None,
        })
    }

    pub fn failed(&self) -> Vec<&FileReport> {
        self.files
            .iter()
            .filter(|file| file.verdict == "fail")
            .collect()
    }
}

fn verdict_name(level: Level) -> String {
    match level {
        Level::Ok => "ok".into(),
        Level::Warn => "warn".into(),
        Level::Fail => "fail".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sniffer_reads_magic_bytes() {
        assert_eq!(sniff(&[0x1a, 0x45, 0xdf, 0xa3, 0x00]), Kind::Mkv);
        assert_eq!(sniff(b"\x00\x00\x00\x20ftypisom\x02\x07"), Kind::Mp4);
        assert_eq!(sniff(b"PK\x03\x04rest"), Kind::Zip);
        assert_eq!(sniff(b"Rar!\x1a\x07\x00"), Kind::Rar);
        assert_eq!(sniff(&[0x37, 0x7a, 0xbc, 0xaf, 0x27, 0x1c]), Kind::SevenZ);
        assert_eq!(sniff(&[0x1f, 0x8b, 8, 0]), Kind::Gzip);
        assert_eq!(
            sniff(&[0xfd, b'7', b'z', 0xbc, 0xaf, 0x27, 0x1c, 0]),
            Kind::Xz
        );
        assert_eq!(sniff(&[0x28, 0xb5, 0x2f, 0xfd]), Kind::Zstd);
        assert_eq!(sniff(&[0x7f, b'E', b'L', b'F', 2, 1, 1, 0]), Kind::Elf);
        assert_eq!(sniff(b"MZ\x90\x00"), Kind::Pe);
        assert_eq!(
            sniff(&[0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a]),
            Kind::Png
        );
        assert_eq!(sniff(&[0xff, 0xd8, 0xff, 0xe0]), Kind::Jpeg);
        assert_eq!(sniff(b"some readable subtitle text\n"), Kind::Text);
        assert_eq!(sniff(&[0, 1, 2, 0xff]), Kind::Unknown);
        assert_eq!(sniff(b""), Kind::Text);
    }

    #[test]
    fn matching_extension_passes() {
        let verdict = judge(Kind::Mkv, Some("mkv"), 1_000, "clean");
        assert_eq!(verdict.level, Level::Ok);
        let verdict = judge(Kind::Zip, Some("zip"), 1_000, "unavailable");
        assert_eq!(verdict.level, Level::Warn);
        assert!(verdict.warnings.iter().any(|w| w == "archive content"));
    }

    #[test]
    fn mismatch_hard_fails() {
        let verdict = judge(Kind::Mkv, Some("mp4"), 1_000, "clean");
        assert_eq!(verdict.level, Level::Fail);
        let verdict = judge(Kind::Text, Some("png"), 1_000, "clean");
        assert_eq!(verdict.level, Level::Fail);
        // An un-sniffable file keeps its extension's promise; unknown content warns only.
        let verdict = judge(Kind::Unknown, Some("mp4"), 1_000, "clean");
        assert_eq!(verdict.level, Level::Warn);
    }

    #[test]
    fn executables_and_size_warn_without_failing() {
        let verdict = judge(Kind::Elf, Some("so"), 1_000, "clean");
        assert_eq!(verdict.level, Level::Ok);
        let verdict = judge(Kind::Elf, Some("bin"), 1_000, "clean");
        assert!(verdict.warnings.iter().any(|w| w.contains("executable")));
        let verdict = judge(Kind::Elf, None, 1_000, "clean");
        assert!(verdict.warnings.iter().any(|w| w.contains("executable")));
        let verdict = judge(Kind::Mp4, Some("mp4"), BIG_FILE_BYTES + 1, "clean");
        assert_eq!(verdict.level, Level::Warn);
        assert!(verdict.warnings.iter().any(|w| w.contains("over")));
    }

    #[test]
    fn a_scan_hit_fails_and_absence_does_not() {
        let verdict = judge(Kind::Mp4, Some("mp4"), 1_000, "infected: X.EICAR-A");
        assert_eq!(verdict.level, Level::Fail);
        let verdict = judge(Kind::Mp4, Some("mp4"), 1_000, "unavailable");
        assert_eq!(verdict.level, Level::Ok);
        assert!(verdict.warnings.is_empty());
    }

    #[test]
    fn receipts_assemble_from_mocked_inspections() {
        let inspection = Inspection {
            bytes: 42,
            sha256: "ab".repeat(32),
            kind: Kind::Mkv,
            scan: "clean".into(),
            verdict: judge(Kind::Mkv, Some("mkv"), 42, "clean"),
        };
        let receipt = Receipt::assemble(
            Some("0".repeat(40)),
            Some("a show".into()),
            vec![("a show/file.mkv".into(), inspection)],
        )
        .unwrap();
        let value = serde_json::to_value(&receipt).unwrap();
        assert_eq!(value["version"], 1);
        assert_eq!(value["name"], "a show");
        assert_eq!(value["files"][0]["sha256"], "ab".repeat(32));
        assert_eq!(value["files"][0]["verdict"], "ok");
        assert!(value["files"][0]["delivered"].is_null());
        assert!(Receipt::assemble(None, None, vec![]).is_err());
    }
}
