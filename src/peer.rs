//! Opt-in exchange of content-addressed, verified pieces with explicit HTTP peers.

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::Path,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path as RoutePath, State},
    http::{StatusCode, header::CONTENT_LENGTH},
    response::{IntoResponse, Response},
    routing::get,
};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, SeekFrom},
    net::TcpListener,
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
};
use tokio_util::sync::CancellationToken;

use crate::{PieceHashes, ReceivedPiece, http, http_budget::Http};

const MAX_PIECE: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub receive: bool,
    pub upload_during: bool,
    pub seed_after: bool,
    pub endpoints: Vec<String>,
    pub receive_requests: usize,
    pub bind: SocketAddr,
    pub upload_bytes_per_second: u64,
    pub max_upload_bytes: u64,
    pub seed_seconds: u64,
    /// Maximum uploaded bytes per 1000 artifact bytes. Applies to seeding.
    pub seed_ratio_milli: Option<u64>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            receive: false,
            upload_during: false,
            seed_after: false,
            endpoints: Vec::new(),
            receive_requests: 1,
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            upload_bytes_per_second: 2 * 1024 * 1024,
            max_upload_bytes: 1024 * 1024 * 1024,
            seed_seconds: 300,
            seed_ratio_milli: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub length: u64,
    pub pieces: PieceHashes,
    #[serde(default)]
    pub peer: Config,
}

impl Profile {
    pub fn read(path: &Path) -> Result<Self> {
        use std::io::Read;
        let file = std::fs::File::open(path).context("open peer profile")?;
        let maximum = 16 * 1024 * 1024;
        let mut bytes = Vec::new();
        file.take(maximum + 1).read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 <= maximum, "peer profile exceeds 16 MiB");
        serde_json::from_slice(&bytes).context("invalid peer profile")
    }

    pub fn apply(self, job: &mut crate::Job) -> Result<()> {
        ensure!(
            job.length.is_none_or(|length| length == self.length),
            "peer profile length differs from the requested length"
        );
        job.length = Some(self.length);
        job.pieces = Some(self.pieces);
        job.peer = self.peer;
        Ok(())
    }
}

impl Config {
    pub(crate) fn endpoints(&self) -> Result<Vec<Url>> {
        ensure!(
            !self.receive || !self.endpoints.is_empty(),
            "peer receiving requires at least one explicit endpoint"
        );
        ensure!(
            (1..=16).contains(&self.receive_requests),
            "peer receive concurrency must be between 1 and 16"
        );
        ensure!(
            self.endpoints.len() <= 16,
            "at most 16 peer endpoints are supported"
        );
        let endpoints = self
            .endpoints
            .iter()
            .map(|value| {
                let url: Url = value.parse().context("invalid peer endpoint")?;
                crate::http_budget::validate_url(&url)?;
                ensure!(
                    url.path() == "/" && url.query().is_none() && url.fragment().is_none(),
                    "peer endpoints must contain only scheme, host, and optional port"
                );
                Ok(url)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(if self.receive { endpoints } else { Vec::new() })
    }

    pub(crate) fn validate(&self, pieces: Option<&PieceHashes>) -> Result<()> {
        if self.receive || self.upload_during || self.seed_after {
            let pieces = pieces.context("peer transfers require trusted piece SHA-256 hashes")?;
            ensure!(pieces.bytes <= MAX_PIECE, "peer piece size exceeds 16 MiB");
        }
        if self.upload_during || self.seed_after {
            ensure!(
                self.upload_bytes_per_second > 0 && self.max_upload_bytes > 0,
                "peer upload rate and byte budget must be positive"
            );
        }
        if self.seed_after {
            ensure!(
                self.seed_seconds > 0 && self.seed_seconds <= 86_400,
                "seed duration must be between 1 and 86400 seconds"
            );
            ensure!(
                self.seed_ratio_milli != Some(0),
                "seed ratio must be positive"
            );
        }
        Ok(())
    }
}

pub fn artifact_id(length: u64, pieces: &PieceHashes) -> String {
    let mut digest = Sha256::new();
    digest.update(b"synkrisis-piece-v1\0");
    digest.update(length.to_be_bytes());
    digest.update((pieces.bytes as u64).to_be_bytes());
    for hash in &pieces.sha256 {
        digest.update(hash.as_bytes());
    }
    format!("{:x}", digest.finalize())
}

pub(crate) async fn download(
    http: &Http,
    endpoints: &[Url],
    artifact: &str,
    index: usize,
    bytes: usize,
    expected: &str,
) -> Option<ReceivedPiece> {
    for offset in 0..endpoints.len() {
        let base = &endpoints[(index + offset) % endpoints.len()];
        let url = base.join(&format!("v1/{artifact}/{index}")).ok()?;
        let result = async {
            let mut transfer =
                tokio::time::timeout(Duration::from_secs(3), http.get_peer(url.clone())).await??;
            let response = &mut transfer.response;
            ensure!(*response.url() == url, "peer redirected the request");
            ensure!(
                response.status() == StatusCode::OK,
                "peer piece unavailable"
            );
            http::check_encoding(response.headers())?;
            ensure!(
                response.content_length() == Some(bytes as u64),
                "unexpected peer piece length"
            );
            let mut data = Vec::with_capacity(bytes);
            while let Some(chunk) = http.read_chunk(response).await? {
                ensure!(
                    chunk.len() <= bytes - data.len(),
                    "peer piece was too large"
                );
                data.extend_from_slice(&chunk);
            }
            ensure!(
                data.len() == bytes && format!("{:x}", Sha256::digest(&data)) == expected,
                "peer piece failed verification"
            );
            let coverage = response
                .headers()
                .get("x-synkrisis-have")
                .filter(|v| v.len() <= crate::pieces::CELLS)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            Ok::<_, anyhow::Error>(ReceivedPiece {
                coverage,
                bytes: data,
                origin: url.origin().ascii_serialization(),
                peer: true,
            })
        }
        .await;
        if let Ok(data) = result {
            return Some(data);
        }
    }
    None
}

struct Availability {
    map: crate::pieces::Map,
    pieces: Vec<bool>,
    seeding: bool,
}

struct Shared {
    artifact: String,
    length: u64,
    pieces: PieceHashes,
    policy: Config,
    file: Mutex<File>,
    available: RwLock<Availability>,
    bytes: AtomicU64,
    slot: Arc<Semaphore>,
    stop: CancellationToken,
}

pub(crate) struct Server {
    data: Arc<Shared>,
    pub address: SocketAddr,
}

impl Server {
    pub(crate) async fn start(
        path: &Path,
        length: u64,
        pieces: &PieceHashes,
        config: &Config,
        complete: Vec<bool>,
        sharing: &CancellationToken,
        seeding: bool,
    ) -> Result<Option<Self>> {
        if sharing.is_cancelled() || !(config.upload_during || config.seed_after) {
            return Ok(None);
        }
        let listener = TcpListener::bind(config.bind)
            .await
            .context("bind peer upload listener")?;
        let address = listener.local_addr()?;
        let data = Arc::new(Shared {
            artifact: artifact_id(length, pieces),
            length,
            pieces: pieces.clone(),
            policy: config.clone(),
            file: Mutex::new(File::open(path).await?),
            available: RwLock::new(Availability {
                map: crate::pieces::Map::ranges(&complete, pieces.bytes as u64, true, 0),
                pieces: complete,
                seeding,
            }),
            bytes: AtomicU64::new(0),
            slot: Arc::new(Semaphore::new(1)),
            stop: sharing.child_token(),
        });
        let app = Router::new()
            .route("/v1/{artifact}/{index}", get(serve_piece))
            .with_state(Arc::clone(&data));
        let stop = data.stop.clone();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await;
        });
        Ok(Some(Self { data, address }))
    }

    pub(crate) fn durable(&self, index: usize) {
        let mut available = self.data.available.write().expect("peer availability");
        if !available.pieces[index] {
            available.pieces[index] = true;
            available.map.add(index);
        }
    }

    pub(crate) fn begin_seeding(&self) {
        let mut state = self.data.available.write().expect("peer availability");
        state.seeding = true;
        state.pieces.fill(true);
        state.map =
            crate::pieces::Map::ranges(&state.pieces, self.data.pieces.bytes as u64, true, 0);
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.data.bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn exhausted(&self) -> bool {
        let minimum = match self.data.length % self.data.pieces.bytes as u64 {
            0 => self.data.length.min(self.data.pieces.bytes as u64),
            n => n,
        };
        self.data.slot.available_permits() == 1
            && (minimum == 0 || self.data.limit(true).saturating_sub(self.bytes()) < minimum)
    }

    pub(crate) fn stopped(&self) -> bool {
        self.data.stop.is_cancelled()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.data.stop.cancel();
    }
}

impl Shared {
    fn limit(&self, seeding: bool) -> u64 {
        if seeding && let Some(ratio) = self.policy.seed_ratio_milli {
            let ratio_cap = (u128::from(self.length) * u128::from(ratio) / 1000)
                .min(u128::from(u64::MAX)) as u64;
            return ratio_cap.min(self.policy.max_upload_bytes);
        }
        self.policy.max_upload_bytes
    }
}

async fn serve_piece(
    State(data): State<Arc<Shared>>,
    RoutePath((artifact, index)): RoutePath<(String, usize)>,
) -> Response {
    match read_piece(data, &artifact, index).await {
        Ok(response) => response,
        Err(status) => status.into_response(),
    }
}

async fn read_piece(
    data: Arc<Shared>,
    artifact: &str,
    index: usize,
) -> Result<Response, StatusCode> {
    if data.stop.is_cancelled() || artifact != data.artifact {
        return Err(StatusCode::NOT_FOUND);
    }
    let permit = Arc::clone(&data.slot)
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let seeding = {
        let available = data.available.read().expect("peer availability");
        let enabled = if available.seeding {
            data.policy.seed_after
        } else {
            data.policy.upload_during
        };
        if !enabled || available.pieces.get(index) != Some(&true) {
            return Err(StatusCode::NOT_FOUND);
        }
        available.seeding
    };
    let offset = index as u64 * data.pieces.bytes as u64;
    let size = (data.length - offset).min(data.pieces.bytes as u64);
    let sent = data.bytes.load(Ordering::Relaxed);
    if size > data.limit(seeding).saturating_sub(sent) {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }
    let mut piece = vec![0u8; size as usize];
    {
        let mut file = data.file.lock().await;
        file.seek(SeekFrom::Start(offset))
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        file.read_exact(&mut piece)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    }
    if format!("{:x}", Sha256::digest(&piece)) != data.pieces.sha256[index] {
        return Err(StatusCode::CONFLICT);
    }
    let coverage = data
        .available
        .read()
        .expect("peer availability")
        .map
        .header();
    let stream = futures_util::stream::unfold(
        Upload {
            data,
            piece: Bytes::from(piece),
            offset: 0,
            _permit: permit,
        },
        Upload::chunk,
    );
    Ok((
        [
            (CONTENT_LENGTH, size.to_string()),
            (
                axum::http::HeaderName::from_static("x-synkrisis-have"),
                coverage,
            ),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}

struct Upload {
    data: Arc<Shared>,
    piece: Bytes,
    offset: usize,
    _permit: OwnedSemaphorePermit,
}

impl Upload {
    async fn chunk(mut self) -> Option<(Result<Bytes, std::io::Error>, Self)> {
        if self.offset == self.piece.len() {
            return None;
        }
        let rate = self.data.policy.upload_bytes_per_second;
        let size = (rate / 16).clamp(1, 32 * 1024) as usize;
        let end = self.offset.saturating_add(size).min(self.piece.len());
        let bytes = self.piece.slice(self.offset..end);
        let seconds = bytes.len() as f64 / rate as f64;
        tokio::select! {
            biased;
            _ = self.data.stop.cancelled() => return None,
            _ = tokio::time::sleep(Duration::from_secs_f64(seconds)) => {}
        }
        let seeding = self
            .data
            .available
            .read()
            .expect("peer availability")
            .seeding;
        if (seeding && !self.data.policy.seed_after)
            || bytes.len() as u64
                > self
                    .data
                    .limit(seeding)
                    .saturating_sub(self.data.bytes.load(Ordering::Relaxed))
        {
            return None;
        }
        self.data
            .bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        self.offset = end;
        Some((Ok(bytes), self))
    }
}
