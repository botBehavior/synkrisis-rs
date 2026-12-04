use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    StatusCode, Url,
    header::{CONTENT_ENCODING, CONTENT_RANGE, ETAG, HeaderMap, HeaderValue, IF_MATCH, RANGE},
};
use sha2::{Digest, Sha256};
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

use crate::{ReceivedPiece, http_budget::Http};

/// How long a redirect target is reused before the source URL is asked again. Hub
/// resolvers (huggingface.co/resolve) sign CDN URLs for about an hour and rate-limit the
/// resolver itself, so asking it once per piece turns a large pull into tens of thousands
/// of throttled requests.
const RESOLVED_TTL: Duration = Duration::from_secs(10 * 60);
/// Throttled (429/503) attempts a single request waits through before it gives up.
const THROTTLE_WAITS: u32 = 12;

/// A source answered 429 or 503: retryable after a pause, not a broken source.
#[derive(Debug)]
pub struct Throttled(pub StatusCode);

impl std::fmt::Display for Throttled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "source throttled the request (HTTP {})", self.0)
    }
}

impl std::error::Error for Throttled {}

fn throttling(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
    )
}

/// 1 s, 2 s, 4 s ... capped at 60 s. The origin's own Retry-After cooldown in `Http`
/// applies on top of this.
fn throttle_pause(wait: u32) -> Duration {
    Duration::from_secs((1u64 << wait.min(6)).min(60))
}

pub enum Probe {
    Range(Source),
    Whole,
}

pub struct Source {
    pub url: Url,
    pub length: u64,
    pub etag: Option<HeaderValue>,
    final_url: [u8; 32],
    /// The URL the last successful range request ended at after redirects, reused for
    /// `RESOLVED_TTL` so pieces go straight to the CDN instead of through the resolver.
    resolved: Mutex<Option<(Url, Instant)>>,
}

impl Source {
    fn resolved(&self) -> Option<Url> {
        let mut resolved = self.resolved.lock().expect("resolved source mutex");
        match &*resolved {
            Some((url, at)) if at.elapsed() < RESOLVED_TTL => Some(url.clone()),
            Some(_) => {
                *resolved = None;
                None
            }
            None => None,
        }
    }

    fn remember(&self, url: &Url) {
        let mut resolved = self.resolved.lock().expect("resolved source mutex");
        if *url == self.url {
            *resolved = None;
        } else if resolved.as_ref().is_none_or(|(known, _)| known != url) {
            *resolved = Some((url.clone(), Instant::now()));
        }
    }

    fn forget(&self) {
        *self.resolved.lock().expect("resolved source mutex") = None;
    }

    pub fn identity(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(self.url.as_str());
        hasher.update([0]);
        hasher.update(self.final_url);
        hasher.update([0]);
        if let Some(etag) = &self.etag {
            hasher.update(etag.as_bytes());
        }
        format!("source:{:x}", hasher.finalize())
    }
}

pub fn check_encoding(headers: &HeaderMap) -> Result<()> {
    ensure!(
        headers
            .get_all(CONTENT_ENCODING)
            .iter()
            .all(|value| value.as_bytes().eq_ignore_ascii_case(b"identity")),
        "response used an unsupported content encoding"
    );
    Ok(())
}

pub async fn probe(http: &Http, url: Url, expected: Option<u64>) -> Result<Probe> {
    let mut waits = 0;
    loop {
        match probe_once(http, url.clone(), expected).await {
            Err(error) if waits < THROTTLE_WAITS && error.is::<Throttled>() => {
                waits += 1;
                tokio::time::sleep(throttle_pause(waits)).await;
            }
            other => return other,
        }
    }
}

async fn probe_once(http: &Http, url: Url, expected: Option<u64>) -> Result<Probe> {
    let mut headers = HeaderMap::new();
    headers.insert(RANGE, HeaderValue::from_static("bytes=0-0"));
    let transfer = http.get_initial(url.clone(), headers).await?;
    let response = &transfer.response;
    if throttling(response.status()) {
        return Err(Throttled(response.status()).into());
    }
    check_encoding(response.headers())?;
    match response.status() {
        StatusCode::PARTIAL_CONTENT => {
            let (start, end, length) = content_range(response.headers())?;
            ensure!(
                start == 0 && end == 0,
                "probe returned an unexpected byte range"
            );
            ensure!(
                expected.is_none_or(|wanted| wanted == length),
                "probe length differs from the requested length"
            );
            let etag = response
                .headers()
                .get(ETAG)
                .filter(|value| {
                    let bytes = value.as_bytes();
                    bytes.len() >= 2 && bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"'
                })
                .cloned();
            let resolved =
                (*response.url() != url).then(|| (response.url().clone(), Instant::now()));
            Ok(Probe::Range(Source {
                url,
                length,
                etag,
                final_url: Sha256::digest(response.url().as_str()).into(),
                resolved: Mutex::new(resolved),
            }))
        }
        StatusCode::OK => {
            if let (Some(wanted), Some(actual)) = (expected, response.content_length()) {
                ensure!(
                    wanted == actual,
                    "declared length differs from the requested length"
                );
            }
            Ok(Probe::Whole)
        }
        StatusCode::RANGE_NOT_SATISFIABLE
            if response
                .headers()
                .get(CONTENT_RANGE)
                .is_some_and(|header| header == "bytes */0")
                && expected.is_none_or(|size| size == 0) =>
        {
            Ok(Probe::Whole)
        }
        status => bail!("range probe returned HTTP {status}"),
    }
}

pub async fn piece(
    http: &Http,
    sources: &[Source],
    index: usize,
    range: std::ops::RangeInclusive<u64>,
    expected_hash: Option<&str>,
    pin_source: bool,
) -> Result<ReceivedPiece> {
    let (start, end) = range.into_inner();
    let rounds = 2;
    let mut last_error = None;
    for attempt in 0..rounds {
        for offset in 0..sources.len() {
            let source = &sources[(index + offset) % sources.len()];
            match fetch_piece_patiently(http, source, start, end, pin_source).await {
                Ok(bytes) => {
                    if expected_hash
                        .is_none_or(|hash| format!("{:x}", Sha256::digest(&bytes.bytes)) == hash)
                    {
                        return Ok(bytes);
                    }
                    last_error = Some(anyhow::anyhow!(
                        "source returned a piece with incorrect SHA-256"
                    ));
                }
                Err(error) => last_error = Some(error),
            }
        }
        if attempt + 1 < rounds {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
    }
    Err(last_error.context("no eligible source")?).with_context(|| format!("range {start}-{end}"))
}

async fn fetch_piece_patiently(
    http: &Http,
    source: &Source,
    start: u64,
    end: u64,
    pin_source: bool,
) -> Result<ReceivedPiece> {
    let mut waits = 0;
    loop {
        match fetch_piece(http, source, start, end, pin_source).await {
            Err(error) if waits < THROTTLE_WAITS && error.is::<Throttled>() => {
                waits += 1;
                tokio::time::sleep(throttle_pause(waits)).await;
            }
            other => return other,
        }
    }
}

async fn fetch_piece(
    http: &Http,
    source: &Source,
    start: u64,
    end: u64,
    pin_source: bool,
) -> Result<ReceivedPiece> {
    let mut headers = HeaderMap::new();
    headers.insert(
        RANGE,
        HeaderValue::from_str(&format!("bytes={start}-{end}"))?,
    );
    if let Some(etag) = &source.etag {
        headers.insert(IF_MATCH, etag.clone());
    }
    let pinned = source.resolved();
    let mut transfer = http
        .get(
            pinned.clone().unwrap_or_else(|| source.url.clone()),
            headers.clone(),
        )
        .await?;
    if pinned.is_some()
        && transfer.response.status() != StatusCode::PARTIAL_CONTENT
        && !throttling(transfer.response.status())
    {
        // The reused redirect target went stale (an expired signature, a moved object):
        // forget it and ask the source URL again.
        source.forget();
        drop(transfer);
        transfer = http.get(source.url.clone(), headers).await?;
    }
    let response = &mut transfer.response;
    if throttling(response.status()) {
        return Err(Throttled(response.status()).into());
    }
    ensure!(
        !pin_source
            || <[u8; 32]>::from(Sha256::digest(response.url().as_str())) == source.final_url,
        "source redirected to a different representation"
    );
    if response.status() == StatusCode::RANGE_NOT_SATISFIABLE {
        let advertised = response
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|header| header.to_str().ok())
            .and_then(|header| header.strip_prefix("bytes */"))
            .and_then(|size| size.parse::<u64>().ok());
        ensure!(
            advertised.is_none_or(|length| length == source.length),
            "source length changed after the range probe"
        );
        bail!("source no longer honors the probed range");
    }
    ensure!(
        response.status() == StatusCode::PARTIAL_CONTENT,
        "range request returned HTTP {}",
        response.status()
    );
    check_encoding(response.headers())?;
    if let Some(etag) = &source.etag {
        ensure!(
            response.headers().get(ETAG) == Some(etag),
            "source validator changed or disappeared"
        );
    }
    ensure!(
        content_range(response.headers())? == (start, end, source.length),
        "source returned a different byte range"
    );
    let expected = usize::try_from(end - start + 1)?;
    let mut data = Vec::with_capacity(expected);
    let origin = response.url().origin().ascii_serialization();
    let landed = response.url().clone();
    while let Some(chunk) = http.read_chunk(response).await? {
        ensure!(
            chunk.len() <= expected - data.len(),
            "range response was too long"
        );
        data.extend_from_slice(&chunk);
    }
    ensure!(data.len() == expected, "range response was truncated");
    source.remember(&landed);
    Ok(ReceivedPiece {
        bytes: data,
        origin,
        peer: false,
    })
}

fn content_range(headers: &HeaderMap) -> Result<(u64, u64, u64)> {
    let value = headers
        .get(CONTENT_RANGE)
        .context("missing Content-Range")?
        .to_str()?;
    let bytes = value
        .strip_prefix("bytes ")
        .context("invalid Content-Range unit")?;
    let (range, length) = bytes.split_once('/').context("missing complete length")?;
    let (start, end) = range.split_once('-').context("missing range endpoint")?;
    let (start, end, length) = (start.parse()?, end.parse()?, length.parse()?);
    ensure!(start <= end && end < length, "invalid Content-Range bounds");
    Ok((start, end, length))
}
