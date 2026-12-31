pub mod artifact;
mod checkpoint;
pub mod control;
pub mod desk;
pub mod gate;
mod http;
mod http_budget;
pub mod hub;
mod network;
pub use network::Network;
pub mod index;
pub mod manifest;
pub mod peer;
pub mod pieces;
pub mod queue;
pub mod registry;
pub mod runs;
pub mod sharing;
pub mod torrent;

use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use reqwest::Url;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufWriter, SeekFrom},
    sync::Semaphore,
};
pub use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct Job {
    pub sources: Vec<Url>,
    pub destination: PathBuf,
    pub length: Option<u64>,
    pub sha256: Option<String>,
    pub pieces: Option<PieceHashes>,
    pub peer: peer::Config,
}

#[derive(Clone, Debug, serde::Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PieceHashes {
    pub bytes: usize,
    pub sha256: Vec<String>,
}

impl PieceHashes {
    fn identity(&self) -> String {
        let mut digest = Sha256::new();
        for hash in &self.sha256 {
            digest.update(hash.as_bytes());
        }
        format!("pieces:{:x}", digest.finalize())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    pub requests: usize,
    pub requests_per_origin: usize,
    pub buffer_bytes: usize,
    pub piece_bytes: usize,
    pub timeout: Duration,
    pub bandwidth_bytes_per_second: Option<u64>,
}

impl Default for Options {
    fn default() -> Self {
        // The set that shipped with the engine (4 requests, 4 per origin, 4 MiB
        // pieces, 32 MiB buffer) silently capped in-flight pieces at
        // buffer_bytes / piece_bytes = 8 whatever the caller asked for, and a
        // single-origin pull (Hugging Face) saw four connections. 16/16 with
        // 16 MiB pieces matches the short form's own default and the FRACT
        // baseline's fastest clean configuration (build-docs/
        // fract-baseline-06715f1). The buffer holds one piece per concurrent
        // request, so the durable-memory bound stops capping the request budget.
        Self {
            requests: 16,
            requests_per_origin: 16,
            buffer_bytes: 256 * 1024 * 1024,
            piece_bytes: 16 * 1024 * 1024,
            timeout: Duration::from_secs(30),
            bandwidth_bytes_per_second: None,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Receipt {
    pub bytes: u64,
    pub reused_bytes: u64,
    pub sha256_verified: bool,
    pub piece_hashes_verified: bool,
    pub peer_bytes: u64,
    pub uploaded_bytes: u64,
    pub sources: Vec<SourceProgress>,
}

#[derive(Debug, Clone, Copy, serde::Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Probing,
    Transferring,
    Verifying,
    Seeding,
}

#[derive(Debug, Clone, serde::Deserialize, Serialize)]
pub struct SourceProgress {
    pub origin: String,
    pub peer: bool,
    pub bytes: u64,
}

#[derive(Debug, Clone, serde::Deserialize, Serialize)]
pub struct Progress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub piece_map: Option<pieces::Map>,
    pub phase: Phase,
    pub bytes: u64,
    pub reused_bytes: u64,
    pub total: Option<u64>,
    pub peer_bytes: u64,
    pub uploaded_bytes: u64,
    pub peer_listener: Option<SocketAddr>,
    pub sources: Vec<SourceProgress>,
}

impl Progress {
    fn new(phase: Phase, bytes: u64, reused_bytes: u64, total: Option<u64>) -> Self {
        Self {
            piece_map: None,
            phase,
            bytes,
            reused_bytes,
            total,
            peer_bytes: 0,
            uploaded_bytes: 0,
            peer_listener: None,
            sources: Vec::new(),
        }
    }

    fn received(&mut self, origin: &str, peer: bool, bytes: usize) {
        self.bytes += bytes as u64;
        if peer {
            self.peer_bytes += bytes as u64;
        }
        if let Some(source) = self
            .sources
            .iter_mut()
            .find(|source| source.origin == origin && source.peer == peer)
        {
            source.bytes += bytes as u64;
        } else {
            self.sources.push(SourceProgress {
                origin: origin.to_owned(),
                peer,
                bytes: bytes as u64,
            });
        }
    }
}

pub(crate) struct ReceivedPiece {
    coverage: Option<String>,
    bytes: Vec<u8>,
    origin: String,
    peer: bool,
}

#[derive(Debug)]
pub struct Cancelled;

impl std::fmt::Display for Cancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("transfer cancelled")
    }
}

impl std::error::Error for Cancelled {}

struct Transfer<'a> {
    cancelled: &'a CancellationToken,
    sharing: &'a CancellationToken,
    progress: &'a (dyn Fn(Progress) + Send + Sync),
    piece_tasks: usize,
}

impl Transfer<'_> {
    fn check(&self) -> Result<()> {
        if self.cancelled.is_cancelled() {
            return Err(Cancelled.into());
        }
        Ok(())
    }

    fn notify(&self, phase: Phase, bytes: u64, reused_bytes: u64, total: Option<u64>) {
        self.notify_peer(&Progress::new(phase, bytes, reused_bytes, total), None);
    }

    fn notify_peer(&self, progress: &Progress, server: Option<&peer::Server>) {
        let mut progress = progress.clone();
        if let Some(server) = server {
            progress.uploaded_bytes = server.bytes();
            if !server.stopped() {
                progress.peer_listener = Some(server.address);
            }
        }
        (self.progress)(progress);
    }

    async fn wait<T>(&self, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        tokio::select! {
            biased;
            _ = self.cancelled.cancelled() => Err(Cancelled.into()),
            result = work => result,
        }
    }
}

struct Sources<'a> {
    ranges: &'a [http::Source],
    peers: &'a [Url],
    length: u64,
}

pub struct Engine {
    http: http_budget::Http,
    memory: Semaphore,
    options: Options,
}

impl Engine {
    pub fn new(options: Options) -> Result<Self> {
        Self::with_network(options, Network::default())
    }

    pub fn with_network(options: Options, network: Network) -> Result<Self> {
        ensure!(
            options.requests > 0 && options.requests <= 1024,
            "request limit must be between 1 and 1024"
        );
        ensure!(
            (1..=1024).contains(&options.requests_per_origin),
            "per-origin request limit must be between 1 and 1024"
        );
        ensure!(
            options.buffer_bytes <= 2 * 1024 * 1024 * 1024,
            "range buffer limit exceeds 2 GiB"
        );
        ensure!(
            (1..=options.buffer_bytes).contains(&options.piece_bytes),
            "piece size exceeds the configured range buffer"
        );
        ensure!(
            options.buffer_bytes >= options.piece_bytes * options.requests,
            "range buffer must hold one piece per concurrent request; raise --buffer-bytes or lower --requests / --piece-bytes"
        );
        ensure!(
            options.bandwidth_bytes_per_second != Some(0),
            "bandwidth limit must be positive"
        );
        ensure!(!options.timeout.is_zero(), "timeout must be positive");
        // One pooled client per concurrent request, bounded: with HTTP/1.1 origins
        // the client count caps the connection count, so clamping it below the
        // request budget silently halves parallelism again.
        let pool_size = options.requests.clamp(1, 64);
        let mut clients = Vec::with_capacity(pool_size);
        for _ in 0..pool_size {
            clients.push(
                reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .connect_timeout(options.timeout)
                    .read_timeout(options.timeout)
                    .pool_max_idle_per_host(options.requests_per_origin.max(16))
                    .tcp_nodelay(true)
                    .build()?,
            );
        }
        Ok(Self {
            http: http_budget::Http::with_clients(
                clients,
                options.requests,
                options.requests_per_origin,
                network,
                options.bandwidth_bytes_per_second,
            ),
            memory: Semaphore::new(options.buffer_bytes),
            options,
        })
    }

    pub async fn fetch(&self, job: Job) -> Result<Receipt> {
        self.fetch_with(
            job,
            &CancellationToken::new(),
            self.options.requests,
            &|_| {},
        )
        .await
    }

    /// Fetch one job using the shared engine budgets. Cancellation waits for any
    /// current durable state update to finish before releasing the destination.
    pub async fn fetch_with(
        &self,
        job: Job,
        cancelled: &CancellationToken,
        piece_tasks: usize,
        progress: &(dyn Fn(Progress) + Send + Sync),
    ) -> Result<Receipt> {
        self.fetch_with_peer_control(
            job,
            cancelled,
            &cancelled.child_token(),
            piece_tasks,
            progress,
        )
        .await
    }

    pub async fn fetch_with_peer_control(
        &self,
        mut job: Job,
        cancelled: &CancellationToken,
        sharing: &CancellationToken,
        piece_tasks: usize,
        progress: &(dyn Fn(Progress) + Send + Sync),
    ) -> Result<Receipt> {
        let transfer = Transfer {
            cancelled,
            sharing,
            progress,
            piece_tasks: piece_tasks.clamp(1, self.options.requests),
        };
        transfer.check()?;
        transfer.notify(Phase::Probing, 0, 0, job.length);
        let expected_hash = job.sha256.as_deref().map(str::to_ascii_lowercase);
        if let Some(hash) = &expected_hash {
            ensure!(
                hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "invalid SHA-256 digest"
            );
        }
        if let Some(pieces) = &mut job.pieces {
            ensure!(pieces.bytes > 0, "piece length must be nonzero");
            ensure!(
                pieces.bytes <= self.options.buffer_bytes,
                "piece size exceeds the configured range buffer"
            );
            for hash in &mut pieces.sha256 {
                ensure!(
                    hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()),
                    "invalid piece SHA-256 digest"
                );
                hash.make_ascii_lowercase();
            }
        }
        let has_integrity = expected_hash.is_some() || job.pieces.is_some();
        job.peer.validate(job.pieces.as_ref())?;
        let peers = job.peer.endpoints()?;
        for source in &job.sources {
            http_budget::validate_url(source)?;
        }
        let state = checkpoint::Paths::new(&job.destination)?;
        let _lock = state.lock()?;
        match tokio::fs::symlink_metadata(&job.destination).await {
            Ok(existing) if existing.file_type().is_file() && !has_integrity => {
                // Nothing to verify against: keep the file when the source reports the
                // same length, and never overwrite it otherwise.
                let bytes = existing.len();
                let length = match job.length {
                    Some(length) => Some(length),
                    None => self.source_length(&job, &transfer).await?,
                };
                ensure!(
                    length == Some(bytes),
                    "destination exists, has no digest to verify it, and {}; remove it to fetch again",
                    match length {
                        Some(length) => format!("is {bytes} bytes where the source has {length}"),
                        None => "the source does not report a length".to_owned(),
                    }
                );
                transfer.notify(Phase::Verifying, bytes, bytes, Some(bytes));
                return Ok(Receipt {
                    bytes,
                    reused_bytes: bytes,
                    sha256_verified: false,
                    piece_hashes_verified: false,
                    peer_bytes: 0,
                    uploaded_bytes: 0,
                    sources: Vec::new(),
                });
            }
            Ok(existing) => {
                ensure!(
                    existing.file_type().is_file(),
                    "destination exists and is not a regular file"
                );
                let bytes = existing.len();
                ensure!(
                    job.length.is_none_or(|length| bytes == length),
                    "existing destination has a different length"
                );
                transfer.notify(Phase::Verifying, bytes, bytes, Some(bytes));
                transfer
                    .wait(verify(
                        &job.destination,
                        bytes,
                        expected_hash.as_deref(),
                        job.pieces.as_ref(),
                    ))
                    .await?;
                let receipt = Receipt {
                    bytes,
                    reused_bytes: bytes,
                    sha256_verified: expected_hash.is_some(),
                    piece_hashes_verified: job.pieces.is_some(),
                    peer_bytes: 0,
                    uploaded_bytes: 0,
                    sources: Vec::new(),
                };
                return seed(&job, receipt, None, &transfer).await;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }

        ensure!(
            !job.sources.is_empty() || (!peers.is_empty() && job.length.is_some()),
            "a job requires an HTTP source or peer endpoints with an explicit artifact length"
        );
        let mut ranges = Vec::new();
        let mut streams = Vec::new();
        for (index, source) in job.sources.iter().enumerate() {
            match transfer
                .wait(http::probe(&self.http, source.clone(), job.length))
                .await
            {
                Ok(http::Probe::Range(source)) => ranges.push(source),
                Ok(http::Probe::Whole) => streams.push(source.clone()),
                Err(error) if error.is::<Cancelled>() => return Err(error),
                Err(error)
                    if index + 1 == job.sources.len()
                        && ranges.is_empty()
                        && streams.is_empty()
                        && (peers.is_empty() || job.length.is_none()) =>
                {
                    return Err(error.context(format!("source {}", index + 1)));
                }
                Err(_) => {}
            }
            if !has_integrity && (!ranges.is_empty() || !streams.is_empty()) {
                break;
            }
        }

        if !has_integrity && ranges.first().is_some_and(|source| source.etag.is_none()) {
            streams.push(ranges.remove(0).url);
        }
        let length = job
            .length
            .or_else(|| ranges.first().map(|source| source.length));
        let mut error = None;
        if let Some(length) = length.filter(|_| !ranges.is_empty() || !peers.is_empty()) {
            ranges.retain(|source| source.length == length);
            let can_fallback = ranges.is_empty() && !streams.is_empty();
            let result = self
                .segmented(
                    &state,
                    &job,
                    Sources {
                        ranges: &ranges,
                        peers: &peers,
                        length,
                    },
                    expected_hash.as_deref(),
                    &transfer,
                )
                .await;
            match result {
                Err(last) if can_fallback && !last.is::<Cancelled>() => error = Some(last),
                result => return result,
            }
        }
        for source in streams {
            match self
                .whole(&state, &job, source, expected_hash.as_deref(), &transfer)
                .await
            {
                Ok(receipt) => return Ok(receipt),
                Err(error) if error.is::<Cancelled>() => return Err(error),
                Err(last) => error = Some(last),
            }
        }
        Err(error.context("no eligible transfer source")?)
    }

    /// The length the first answering source reports, for an existing destination with no
    /// digest. A source that only streams whole files reports none.
    async fn source_length(&self, job: &Job, transfer: &Transfer<'_>) -> Result<Option<u64>> {
        let mut last = None;
        for source in &job.sources {
            match transfer
                .wait(http::probe(&self.http, source.clone(), None))
                .await
            {
                Ok(http::Probe::Range(source)) => return Ok(Some(source.length)),
                Ok(http::Probe::Whole) => return Ok(None),
                Err(error) if error.is::<Cancelled>() => return Err(error),
                Err(error) => last = Some(error),
            }
        }
        match last {
            Some(error) => Err(error.context("probe the source for an existing destination")),
            None => Ok(None),
        }
    }

    async fn whole(
        &self,
        state: &checkpoint::Paths,
        job: &Job,
        url: Url,
        hash: Option<&str>,
        transfer: &Transfer<'_>,
    ) -> Result<Receipt> {
        transfer.check()?;
        let mut network = transfer
            .wait(
                self.http
                    .get_initial(url, reqwest::header::HeaderMap::new()),
            )
            .await?;
        let response = &mut network.response;
        ensure!(
            response.status() == reqwest::StatusCode::OK,
            "expected a whole-file response"
        );
        http::check_encoding(response.headers())?;
        let declared = response.content_length();
        if let (Some(wanted), Some(actual)) = (job.length, declared) {
            ensure!(
                wanted == actual,
                "declared length differs from the requested length"
            );
        }
        let expected = job.length.or(declared);
        if let Some(length) = expected {
            state.ensure_space(length, false).await?;
        }
        transfer.check()?;
        state.clear().await?;
        let mut file = BufWriter::with_capacity(1024 * 1024, File::create_new(&state.part).await?);
        let mut progress = Progress::new(Phase::Transferring, 0, 0, expected);
        transfer.notify_peer(&progress, None);
        let origin = response.url().origin().ascii_serialization();
        let mut last_notify = Instant::now();
        while let Some(chunk) = transfer.wait(self.http.read_chunk(response)).await? {
            let next = progress
                .bytes
                .checked_add(chunk.len() as u64)
                .context("file length overflow")?;
            ensure!(
                expected.is_none_or(|size| next <= size),
                "response exceeded expected length"
            );
            file.write_all(&chunk).await?;
            progress.received(&origin, false, chunk.len());
            if last_notify.elapsed() >= Duration::from_millis(100) {
                transfer.notify_peer(&progress, None);
                last_notify = Instant::now();
            }
        }
        transfer.notify_peer(&progress, None);
        ensure!(
            expected.is_none_or(|size| progress.bytes == size),
            "incomplete response"
        );
        drop(network);
        file.flush().await?;
        file.get_ref().sync_all().await?;
        drop(file);
        let receipt = finish(state, job, progress, hash, transfer).await?;
        seed(job, receipt, None, transfer).await
    }

    async fn segmented(
        &self,
        state: &checkpoint::Paths,
        job: &Job,
        sources: Sources<'_>,
        hash: Option<&str>,
        transfer: &Transfer<'_>,
    ) -> Result<Receipt> {
        let Sources {
            ranges,
            peers,
            length,
        } = sources;
        let piece_bytes =
            job.pieces
                .as_ref()
                .map_or(self.options.piece_bytes, |pieces| pieces.bytes) as u64;
        let count = usize::try_from(length.div_ceil(piece_bytes)).context("too many pieces")?;
        ensure!(count <= 4_000_000, "too many pieces for a checkpoint");
        if let Some(pieces) = &job.pieces {
            ensure!(
                pieces.sha256.len() == count,
                "piece hash count differs from the artifact length"
            );
        }
        let identity = match (&job.pieces, hash) {
            (Some(pieces), Some(hash)) => format!("{}:sha256:{hash}", pieces.identity()),
            (Some(pieces), None) => pieces.identity(),
            (None, Some(hash)) => format!("sha256:{hash}"),
            (None, None) => ranges[0].identity(),
        };
        let mut saved = state.load(identity, length, piece_bytes, count).await?;
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&state.part)
            .await?;
        file.set_len(length).await?;

        if let Some(pieces) = &job.pieces
            && transfer
                .wait(revalidate_completed(
                    &mut file,
                    &mut saved.complete,
                    pieces,
                    length,
                ))
                .await?
        {
            state.save(&saved).await?;
        }
        let reused: u64 = saved
            .complete
            .iter()
            .enumerate()
            .filter(|(_, done)| **done)
            .map(|(index, _)| piece_bytes.min(length - index as u64 * piece_bytes))
            .sum();

        let mut server = match &job.pieces {
            Some(pieces) => {
                peer::Server::start(
                    &state.part,
                    length,
                    pieces,
                    &job.peer,
                    saved.complete.clone(),
                    transfer.sharing,
                    false,
                )
                .await?
            }
            None => None,
        };
        let artifact = job
            .pieces
            .as_ref()
            .map(|pieces| peer::artifact_id(length, pieces));
        let mut snapshot = Progress::new(Phase::Transferring, reused, reused, Some(length));
        snapshot.piece_map = Some(pieces::Map::ranges(
            &saved.complete,
            piece_bytes,
            job.pieces.is_some(),
            ranges.len(),
        ));
        transfer.notify_peer(&snapshot, server.as_ref());
        let peer_budget = &Semaphore::new(job.peer.receive_requests);
        let pin_source = hash.is_none() && job.pieces.is_none();
        let std_file = Arc::new(file.into_std().await);
        let missing: Vec<_> = saved
            .complete
            .iter()
            .enumerate()
            .filter_map(|(index, done)| (!done).then_some(index))
            .collect();
        let mut pending = stream::iter(missing)
            .map(|index| {
                let artifact = artifact.as_deref();
                let std_file = Arc::clone(&std_file);
                async move {
                    let start = index as u64 * piece_bytes;
                    let end = start + piece_bytes.min(length - start) - 1;
                    let expected = job
                        .pieces
                        .as_ref()
                        .map(|pieces| pieces.sha256[index].as_str());
                    let size = (end - start + 1) as u32;
                    let buffer = self
                        .memory
                        .acquire_many(size)
                        .await
                        .expect("open buffer budget");
                    let from_peer = if let (Some(artifact), Some(expected), false) =
                        (artifact, expected, peers.is_empty())
                    {
                        let _permit = peer_budget
                            .acquire()
                            .await
                            .expect("open peer request budget");
                        peer::download(&self.http, peers, artifact, index, size as usize, expected)
                            .await
                    } else {
                        None
                    };
                    let data = match from_peer {
                        Some(data) => data,
                        None => {
                            http::piece(
                                &self.http,
                                ranges,
                                index,
                                start..=end,
                                expected,
                                pin_source,
                            )
                            .await?
                        }
                    };
                    let written = data.bytes.len();
                    let origin = data.origin;
                    let peer = data.peer;
                    let bytes = data.bytes;
                    tokio::task::spawn_blocking(move || write_all_at(&std_file, &bytes, start))
                        .await??;
                    drop(buffer);
                    Ok::<_, anyhow::Error>((index, origin, peer, written, data.coverage))
                }
            })
            .buffer_unordered(transfer.piece_tasks);

        let mut tick = tokio::time::interval(Duration::from_millis(200));
        let mut unsaved_pieces = 0usize;
        let mut last_checkpoint = Instant::now();
        let mut pending_durable: Vec<usize> = Vec::new();
        loop {
            let result = tokio::select! {
                result = transfer.wait(async { pending.next().await.transpose() }) => result,
                _ = tick.tick(), if server.is_some() => {
                    transfer.notify_peer(&snapshot, server.as_ref());
                    continue;
                }
            };
            let item = match result {
                Ok(Some(item)) => item,
                Ok(None) => break,
                Err(error) => {
                    if unsaved_pieces > 0 {
                        let sync_file = Arc::clone(&std_file);
                        tokio::task::spawn_blocking(move || sync_file.sync_data()).await??;
                        state.save(&saved).await?;
                    }
                    return Err(error);
                }
            };
            let (index, origin, peer, written, coverage) = item;
            if let Some(map) = &mut snapshot.piece_map {
                map.add(index);
                if peer {
                    map.observe(coverage)
                }
            }
            saved.complete[index] = true;
            unsaved_pieces += 1;
            if server.is_some() {
                pending_durable.push(index);
            }
            if unsaved_pieces >= 32
                || last_checkpoint.elapsed() >= Duration::from_secs(2)
                || server.is_some()
            {
                let sync_file = Arc::clone(&std_file);
                tokio::task::spawn_blocking(move || sync_file.sync_data()).await??;
                state.save(&saved).await?;
                unsaved_pieces = 0;
                last_checkpoint = Instant::now();
                if let Some(server) = &server {
                    for durable_index in pending_durable.drain(..) {
                        server.durable(durable_index);
                    }
                }
            }
            snapshot.received(&origin, peer, written);
            transfer.notify_peer(&snapshot, server.as_ref());
        }
        let sync_file = Arc::clone(&std_file);
        tokio::task::spawn_blocking(move || sync_file.sync_all()).await??;
        drop(pending);
        drop(std_file);
        let uploaded = server.as_ref().map_or(0, peer::Server::bytes);
        if !job.peer.seed_after {
            // End upload before publishing a completed download.
            drop(server.take());
        }
        snapshot.uploaded_bytes = uploaded;
        let receipt = finish(state, job, snapshot, hash, transfer).await?;
        seed(job, receipt, server, transfer).await
    }
}

async fn finish(
    state: &checkpoint::Paths,
    job: &Job,
    mut progress: Progress,
    hash: Option<&str>,
    transfer: &Transfer<'_>,
) -> Result<Receipt> {
    progress.phase = Phase::Verifying;
    progress.total = Some(progress.bytes);
    transfer.notify_peer(&progress, None);
    if let Err(error) = transfer
        .wait(verify(
            &state.part,
            progress.bytes,
            hash,
            job.pieces.as_ref(),
        ))
        .await
    {
        if !error.is::<Cancelled>() {
            state.forget_checkpoint().await?;
        }
        return Err(error);
    }
    transfer.check()?;
    state.publish(&job.destination).await?;
    Ok(Receipt {
        bytes: progress.bytes,
        reused_bytes: progress.reused_bytes,
        sha256_verified: hash.is_some(),
        piece_hashes_verified: job.pieces.is_some(),
        peer_bytes: progress.peer_bytes,
        uploaded_bytes: progress.uploaded_bytes,
        sources: progress.sources,
    })
}

async fn seed(
    job: &Job,
    mut receipt: Receipt,
    mut server: Option<peer::Server>,
    transfer: &Transfer<'_>,
) -> Result<Receipt> {
    if !job.peer.seed_after || transfer.sharing.is_cancelled() || transfer.cancelled.is_cancelled()
    {
        return Ok(receipt);
    }
    if server.is_none() {
        let pieces = job
            .pieces
            .as_ref()
            .context("seed job has no piece hashes")?;
        server = peer::Server::start(
            &job.destination,
            receipt.bytes,
            pieces,
            &job.peer,
            vec![true; pieces.sha256.len()],
            transfer.sharing,
            true,
        )
        .await?;
    }
    let Some(server) = server else {
        return Ok(receipt);
    };
    server.begin_seeding();
    let deadline = tokio::time::sleep(Duration::from_secs(job.peer.seed_seconds));
    tokio::pin!(deadline);
    let mut tick = tokio::time::interval(Duration::from_millis(200));
    while !server.exhausted() {
        transfer.notify_peer(
            &Progress {
                piece_map: None,
                phase: Phase::Seeding,
                bytes: receipt.bytes,
                reused_bytes: receipt.reused_bytes,
                total: Some(receipt.bytes),
                peer_bytes: receipt.peer_bytes,
                uploaded_bytes: 0,
                peer_listener: None,
                sources: receipt.sources.clone(),
            },
            Some(&server),
        );
        tokio::select! {
            _ = transfer.cancelled.cancelled() => break,
            _ = transfer.sharing.cancelled() => break,
            _ = &mut deadline => break,
            _ = tick.tick() => {}
        }
    }
    receipt.uploaded_bytes = server.bytes();
    Ok(receipt)
}

async fn revalidate_completed(
    file: &mut File,
    completed: &mut [bool],
    pieces: &PieceHashes,
    length: u64,
) -> Result<bool> {
    let mut changed = false;
    let mut buffer = vec![0; 128 * 1024];
    for (index, done) in completed.iter_mut().enumerate().filter(|(_, done)| **done) {
        let start = index as u64 * pieces.bytes as u64;
        let mut remaining = (length - start).min(pieces.bytes as u64);
        file.seek(SeekFrom::Start(start)).await?;
        let mut hash = Sha256::new();
        while remaining > 0 {
            let count = remaining.min(buffer.len() as u64) as usize;
            file.read_exact(&mut buffer[..count]).await?;
            hash.update(&buffer[..count]);
            remaining -= count as u64;
        }
        if format!("{:x}", hash.finalize()) != pieces.sha256[index] {
            *done = false;
            changed = true;
        }
    }
    Ok(changed)
}

async fn verify(
    path: &Path,
    length: u64,
    hash: Option<&str>,
    pieces: Option<&PieceHashes>,
) -> Result<()> {
    if hash.is_none() && pieces.is_none() {
        return Ok(());
    }
    let path = path.to_owned();
    let hash = hash.map(str::to_owned);
    let pieces = pieces.cloned();
    tokio::task::spawn_blocking(move || {
        use std::io::Read;
        let mut file = std::fs::File::open(&path)?;
        let mut buffer = vec![0; 2 * 1024 * 1024];
        let mut all = Sha256::new();
        if let Some(pieces) = &pieces {
            ensure!(
                length.div_ceil(pieces.bytes as u64) == pieces.sha256.len() as u64,
                "piece hash count differs from the artifact length"
            );
            let mut remaining = length;
            for (index, expected) in pieces.sha256.iter().enumerate() {
                let mut piece = Sha256::new();
                let mut size = remaining.min(pieces.bytes as u64);
                remaining -= size;
                while size > 0 {
                    let want = size.min(buffer.len() as u64) as usize;
                    file.read_exact(&mut buffer[..want])?;
                    piece.update(&buffer[..want]);
                    if hash.is_some() {
                        all.update(&buffer[..want]);
                    }
                    size -= want as u64;
                }
                ensure!(
                    format!("{:x}", piece.finalize()) == *expected,
                    "SHA-256 mismatch for staged piece {}",
                    index + 1
                );
            }
        } else {
            loop {
                let count = file.read(&mut buffer)?;
                if count == 0 {
                    break;
                }
                all.update(&buffer[..count]);
            }
        }
        if let Some(expected) = &hash {
            ensure!(
                format!("{:x}", all.finalize()) == *expected,
                "SHA-256 mismatch for staged artifact"
            );
        }
        Ok(())
    })
    .await?
}

fn write_all_at(file: &std::fs::File, mut data: &[u8], mut offset: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        while !data.is_empty() {
            let written = file.write_at(data, offset)?;
            if written == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole buffer",
                ));
            }
            data = &data[written..];
            offset += written as u64;
        }
        Ok(())
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        while !data.is_empty() {
            let written = file.seek_write(data, offset)?;
            if written == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole buffer",
                ));
            }
            data = &data[written..];
            offset += written as u64;
        }
        Ok(())
    }
}
