use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    StatusCode, Url,
    header::{CONTENT_ENCODING, CONTENT_RANGE, ETAG, HeaderMap, HeaderValue, IF_MATCH, RANGE},
};
use sha2::{Digest, Sha256};

use crate::{ReceivedPiece, http_budget::Http};

pub enum Probe {
    Range(Source),
    Whole,
}

pub struct Source {
    pub url: Url,
    pub length: u64,
    pub etag: Option<HeaderValue>,
    final_url: [u8; 32],
}

impl Source {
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
    let mut headers = HeaderMap::new();
    headers.insert(RANGE, HeaderValue::from_static("bytes=0-0"));
    let transfer = http.get_initial(url.clone(), headers).await?;
    let response = &transfer.response;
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
            Ok(Probe::Range(Source {
                url,
                length,
                etag,
                final_url: Sha256::digest(response.url().as_str()).into(),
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
            match fetch_piece(http, source, start, end, pin_source).await {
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
    let mut transfer = http.get(source.url.clone(), headers).await?;
    let response = &mut transfer.response;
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
    while let Some(chunk) = http.read_chunk(response).await? {
        ensure!(
            chunk.len() <= expected - data.len(),
            "range response was too long"
        );
        data.extend_from_slice(&chunk);
    }
    ensure!(data.len() == expected, "range response was truncated");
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
