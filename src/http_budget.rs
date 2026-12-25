use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{
    Client, Response, StatusCode, Url,
    header::{ACCEPT_ENCODING, AUTHORIZATION, HeaderMap, HeaderValue, LOCATION, RETRY_AFTER},
};
use tokio::{
    sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore},
    time::Instant,
};

use crate::Network;

pub struct Http {
    clients: Vec<Client>,
    next_client: AtomicUsize,
    requests: Arc<Semaphore>,
    per_origin: usize,
    origins: Mutex<HashMap<String, Weak<Semaphore>>>,
    cooldowns: Mutex<HashMap<String, Instant>>,
    network: Network,
    pacing: Option<(u64, AsyncMutex<Instant>)>,
}

pub struct TransferResponse {
    pub response: Response,
    _permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
}

impl Http {
    #[cfg(test)]
    pub fn new(
        client: Client,
        requests: usize,
        per_origin: usize,
        network: Network,
        bandwidth: Option<u64>,
    ) -> Self {
        Self::with_clients(vec![client], requests, per_origin, network, bandwidth)
    }

    pub fn with_clients(
        clients: Vec<Client>,
        requests: usize,
        per_origin: usize,
        network: Network,
        bandwidth: Option<u64>,
    ) -> Self {
        assert!(!clients.is_empty(), "Http requires at least one client");
        Self {
            clients,
            next_client: AtomicUsize::new(0),
            requests: Arc::new(Semaphore::new(requests)),
            per_origin,
            origins: Mutex::new(HashMap::new()),
            cooldowns: Mutex::new(HashMap::new()),
            network,
            pacing: bandwidth.map(|rate| (rate, AsyncMutex::new(Instant::now()))),
        }
    }

    pub async fn read_chunk(&self, response: &mut Response) -> Result<Option<bytes::Bytes>> {
        let chunk = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)?;
        if let (Some((rate, next)), Some(bytes)) = (&self.pacing, &chunk) {
            let deadline = {
                let mut next = next.lock().await;
                *next = (*next).max(Instant::now())
                    + Duration::from_secs_f64(bytes.len() as f64 / *rate as f64);
                *next
            };
            tokio::time::sleep_until(deadline).await;
        }
        Ok(chunk)
    }

    async fn reserve(&self, url: &Url) -> (OwnedSemaphorePermit, OwnedSemaphorePermit) {
        let origin = {
            let mut origins = self.origins.lock().expect("origin budget mutex");
            origins.retain(|_, budget| budget.strong_count() != 0);
            let key = url.origin().ascii_serialization();
            if let Some(budget) = origins.get(&key).and_then(Weak::upgrade) {
                budget
            } else {
                let budget = Arc::new(Semaphore::new(self.per_origin));
                origins.insert(key, Arc::downgrade(&budget));
                budget
            }
        };
        // A busy origin must not occupy the global slots while it waits.
        let local = origin.acquire_owned().await.expect("open origin budget");
        let shared = Arc::clone(&self.requests)
            .acquire_owned()
            .await
            .expect("open request budget");
        (shared, local)
    }

    fn cooldown(&self, url: &Url) -> Option<Instant> {
        let mut cooldowns = self.cooldowns.lock().expect("origin cooldown mutex");
        let now = Instant::now();
        cooldowns.retain(|_, until| *until > now);
        cooldowns.get(&url.origin().ascii_serialization()).copied()
    }

    fn record_throttling(&self, url: &Url, response: &Response) {
        if !matches!(
            response.status(),
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        ) {
            return;
        }
        let pause = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|header| header.to_str().ok())
            .and_then(retry_delay)
            .unwrap_or(Duration::from_millis(200))
            .min(Duration::from_secs(60));
        let until = Instant::now() + pause;
        self.cooldowns
            .lock()
            .expect("origin cooldown mutex")
            .entry(url.origin().ascii_serialization())
            .and_modify(|existing| *existing = (*existing).max(until))
            .or_insert(until);
    }

    pub async fn get_initial(&self, url: Url, headers: HeaderMap) -> Result<TransferResponse> {
        let first = self.get(url.clone(), headers.clone()).await?;
        if matches!(
            first.response.status(),
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        ) {
            drop(first);
            return self.get(url, headers).await;
        }
        Ok(first)
    }

    pub async fn get(&self, url: Url, headers: HeaderMap) -> Result<TransferResponse> {
        self.get_with_redirects(url, headers, 10, true).await
    }

    pub async fn get_peer(&self, url: Url) -> Result<TransferResponse> {
        self.get_with_redirects(url, HeaderMap::new(), 0, false)
            .await
    }

    async fn get_with_redirects(
        &self,
        mut url: Url,
        headers: HeaderMap,
        redirects: usize,
        authenticate: bool,
    ) -> Result<TransferResponse> {
        let origin = url.origin().ascii_serialization();
        for followed in 0..=redirects {
            validate_url(&url)?;
            let permits = loop {
                if let Some(until) = self.cooldown(&url) {
                    tokio::time::sleep_until(until).await;
                }
                let permits = self.reserve(&url).await;
                if self.cooldown(&url).is_none() {
                    break permits;
                }
            };
            let client = &self.clients
                [self.next_client.fetch_add(1, Ordering::Relaxed) % self.clients.len()];
            let mut request = client
                .get(url.clone())
                .header(ACCEPT_ENCODING, HeaderValue::from_static("identity"))
                .headers(headers.clone());
            if authenticate && let Some(header) = self.network.authorization(&origin, &url) {
                request = request.header(AUTHORIZATION, header.clone());
            }
            let response = request.send().await.map_err(reqwest::Error::without_url)?;
            self.record_throttling(&url, &response);
            if !matches!(
                response.status(),
                StatusCode::MOVED_PERMANENTLY
                    | StatusCode::FOUND
                    | StatusCode::SEE_OTHER
                    | StatusCode::TEMPORARY_REDIRECT
                    | StatusCode::PERMANENT_REDIRECT
            ) {
                return Ok(TransferResponse {
                    response,
                    _permits: permits,
                });
            }
            ensure!(followed < redirects, "redirect limit exceeded");
            let target = response
                .headers()
                .get(LOCATION)
                .context("redirect has no location")?
                .to_str()
                .context("redirect has an invalid location")?;
            let next = url.join(target).context("redirect has an invalid URL")?;
            ensure!(
                url.scheme() != "https" || next.scheme() == "https",
                "HTTPS downgrade redirect rejected"
            );
            url = next;
        }
        bail!("redirect limit exceeded")
    }
}

fn retry_delay(value: &str) -> Option<Duration> {
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let deadline = httpdate::parse_http_date(value).ok()?;
    Some(
        deadline
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
    )
}

pub fn validate_url(url: &Url) -> Result<()> {
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none(),
        "sources must use HTTP(S) and have no URL user information"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn origin_limits_are_independent_and_share_the_global_limit() {
        let http = Http::new(Client::new(), 2, 1, Network::default(), None);
        let first = Url::parse("http://localhost:8000/first").unwrap();
        let same_origin = Url::parse("http://localhost:8000/other-file").unwrap();
        let second = Url::parse("http://localhost:8001/first").unwrap();
        let third = Url::parse("http://localhost:8002/first").unwrap();

        let a = http.reserve(&first).await;
        let mut same = Box::pin(http.reserve(&same_origin));
        assert!(futures_util::poll!(&mut same).is_pending());

        let b = tokio::time::timeout(Duration::from_secs(1), http.reserve(&second))
            .await
            .expect("a busy origin must not reserve the other global slot");
        let mut different = Box::pin(http.reserve(&third));
        assert!(futures_util::poll!(&mut different).is_pending());
        drop(b);
        let c = different.await;
        assert!(futures_util::poll!(&mut same).is_pending());
        drop(a);
        let _other_file = same.await;
        drop(c);
    }
}
