use std::collections::HashMap;

use anyhow::{Context, Result, ensure};
use reqwest::{Url, header::HeaderValue};

#[derive(Default)]
pub struct Network {
    bearer: HashMap<String, HeaderValue>,
}

impl Network {
    pub fn from_environment() -> Result<Self> {
        let value = match std::env::var("SYNKRISIS_AUTH_ENV") {
            Ok(value) => value,
            Err(std::env::VarError::NotPresent) => return Ok(Self::default()),
            Err(error) => return Err(error.into()),
        };
        value
            .split(';')
            .map(str::trim)
            .filter(|scope| !scope.is_empty())
            .try_fold(Self::default(), Self::with_bearer_env)
    }

    /// A token already in hand (e.g. from a token file), for one HTTPS origin.
    pub fn with_bearer_token(self, origin: &str, token: String) -> Result<Self> {
        self.with_bearer(&format!("{origin}=TOKEN"), |_| Ok(token))
    }

    pub fn with_bearer_env(self, scope: &str) -> Result<Self> {
        self.with_bearer(scope, |name| {
            std::env::var(name).context("read bearer-token environment variable")
        })
    }

    fn with_bearer(
        mut self,
        scope: &str,
        read: impl FnOnce(&str) -> Result<String>,
    ) -> Result<Self> {
        let (origin, name) = scope
            .split_once('=')
            .context("expected bearer scope HTTPS_ORIGIN=ENV_NAME")?;
        let url: Url = origin.parse().context("invalid bearer scope origin")?;
        crate::http_budget::validate_url(&url)?;
        ensure!(
            url.scheme() == "https"
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none(),
            "bearer authentication requires an HTTPS origin without a path or query"
        );
        ensure!(
            !name.is_empty()
                && name
                    .bytes()
                    .all(|byte| byte == b'_' || byte.is_ascii_alphanumeric()),
            "invalid bearer environment variable name"
        );
        let token = read(name)?;
        ensure!(
            !token.is_empty() && token.bytes().all(|byte| byte.is_ascii_graphic()),
            "bearer token is empty or contains invalid characters"
        );
        let mut header =
            HeaderValue::from_str(&format!("Bearer {token}")).context("invalid bearer token")?;
        header.set_sensitive(true);
        self.bearer
            .insert(url.origin().ascii_serialization(), header);
        Ok(self)
    }

    pub(crate) fn authorization(&self, original: &str, request: &Url) -> Option<&HeaderValue> {
        let origin = request.origin().ascii_serialization();
        if original != origin {
            return None;
        }
        self.bearer.get(&origin)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_headers_are_limited_to_the_explicit_https_origin() {
        let config = Network::default()
            .with_bearer("https://first.invalid=SOURCE_TOKEN", |_| {
                Ok("dummy-test-token".into())
            })
            .unwrap()
            .with_bearer("https://second.invalid=OTHER_TOKEN", |_| {
                Ok("other-test-token".into())
            })
            .unwrap();
        let first = Url::parse("https://first.invalid/artifact").unwrap();
        let sibling = Url::parse("https://first.invalid/redirected").unwrap();
        let second = Url::parse("https://second.invalid/redirected").unwrap();
        let port = Url::parse("https://first.invalid:444/redirected").unwrap();
        let header = config
            .authorization(&first.origin().ascii_serialization(), &sibling)
            .unwrap();
        assert_eq!(header, "Bearer dummy-test-token");
        assert!(header.is_sensitive());
        assert!(
            config
                .authorization(&first.origin().ascii_serialization(), &second)
                .is_none()
        );
        assert!(
            config
                .authorization(&first.origin().ascii_serialization(), &port)
                .is_none()
        );
        assert!(
            Network::default()
                .with_bearer("http://first.invalid=BAD", |_| unreachable!())
                .is_err()
        );
    }

    #[tokio::test]
    async fn https_requires_trust_and_cross_origin_redirects_keep_bearer_private() {
        use std::sync::{Arc, Mutex};
        use tokio::{
            io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
            net::TcpListener,
        };
        use tokio_rustls::{
            TlsAcceptor,
            rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer},
        };

        async fn origin(
            listener: TcpListener,
            acceptor: TlsAcceptor,
            redirect: Option<String>,
            observed: Arc<Mutex<Vec<(bool, bool)>>>,
        ) {
            while let Ok((stream, _)) = listener.accept().await {
                let Ok(tls) = acceptor.accept(stream).await else {
                    continue;
                };
                let mut wire = BufReader::new(tls);
                let mut request = String::new();
                loop {
                    let received = wire.read_line(&mut request).await.unwrap();
                    if received == 0 || request.ends_with("\r\n\r\n") {
                        break;
                    }
                }
                let seen = request
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("Authorization: Bearer mock-primary"));
                let other = request
                    .lines()
                    .any(|line| line.eq_ignore_ascii_case("Authorization: Bearer mock-target"));
                observed.lock().unwrap().push((seen, other));
                let response = match &redirect {
                    Some(_) if request.starts_with("GET /start ") =>
                        "HTTP/1.1 302 Found\r\nLocation: /same-origin\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned(),
                    Some(target) => format!("HTTP/1.1 302 Found\r\nLocation: {target}/artifact\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                    None => "HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nartifact".to_owned(),
                };
                let _ = wire.get_mut().write_all(response.as_bytes()).await;
                let _ = wire.get_mut().shutdown().await;
            }
        }

        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(
            ServerConfig::builder_with_provider(Arc::new(
                tokio_rustls::rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
            )
            .unwrap(),
        ));
        let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = format!("https://{}", first.local_addr().unwrap());
        let b = format!("https://{}", second.local_addr().unwrap());
        let first_result = Arc::new(Mutex::new(Vec::new()));
        let second_result = Arc::new(Mutex::new(Vec::new()));
        let server_a = tokio::spawn(origin(
            first,
            acceptor.clone(),
            Some(b.clone()),
            Arc::clone(&first_result),
        ));
        let server_b = tokio::spawn(origin(second, acceptor, None, Arc::clone(&second_result)));
        let builder = || {
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(3))
        };
        let url: Url = format!("{a}/start").parse().unwrap();
        assert!(
            builder()
                .build()
                .unwrap()
                .get(url.clone())
                .send()
                .await
                .is_err()
        );

        let client = builder()
            .add_root_certificate(reqwest::Certificate::from_der(cert.der()).unwrap())
            .build()
            .unwrap();
        let network = Network::default()
            .with_bearer(&format!("{a}=FIRST"), |_| Ok("mock-primary".to_owned()))
            .unwrap()
            .with_bearer(&format!("{b}=SECOND"), |_| Ok("mock-target".to_owned()))
            .unwrap();
        let http = crate::http_budget::Http::new(client, 2, 1, network, None);
        let mut transfer = http
            .get(url, reqwest::header::HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(transfer.response.url().origin().ascii_serialization(), b);
        assert_eq!(
            http.read_chunk(&mut transfer.response)
                .await
                .unwrap()
                .unwrap(),
            "artifact"
        );
        drop(transfer);
        assert_eq!(
            *first_result.lock().unwrap(),
            [(true, false), (true, false)]
        );
        assert_eq!(*second_result.lock().unwrap(), [(false, false)]);
        let direct = http
            .get(
                format!("{b}/artifact").parse().unwrap(),
                reqwest::header::HeaderMap::new(),
            )
            .await
            .unwrap();
        assert!(direct.response.status().is_success());
        assert_eq!(
            *second_result.lock().unwrap(),
            [(false, false), (false, true)]
        );
        server_a.abort();
        server_b.abort();
    }
}
