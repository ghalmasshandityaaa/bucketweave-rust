//! One HTTP request at a time, for the stores whose own SDK would not take an account key, would
//! hold a body in memory, or would send requests that nobody counts. Nothing is repeated and no
//! redirect is followed.

use crate::domain::config::Target;
use crate::domain::failure::{Answer, Class};
use crate::error::NativeError;
use crate::net::{Keys, Known, escape, network};
use crate::ports::{DownloadStream, ProviderError, UploadStream};
use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::body::Incoming;
use hyper::header::{CONTENT_LENGTH, HeaderMap, RETRY_AFTER};
use hyper::{Method, Request, Response};
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioTimer};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject as _;
use std::sync::Arc;
use std::time::Duration;

/// An answer that is not a stream is never larger than this.
const LARGEST_DOCUMENT: usize = 64 << 20;
pub(crate) fn query(pairs: &[(&str, &str)]) -> String {
    pairs.iter().map(|(name, value)| format!("{}={}", escape(name), escape(value))).collect::<Vec<_>>().join("&")
}

/// What is sent.
pub(crate) enum Payload {
    Empty,
    #[cfg_attr(not(feature = "gcs"), allow(dead_code))]
    Document(Vec<u8>),
    Stream(UploadStream, u64),
}

pub(crate) struct Http {
    client: Client<HttpsConnector<HttpConnector>, UnsyncBoxBody<Bytes, NativeError>>,
    pub keys: Keys,
}

impl Http {
    pub(crate) fn new(target: &Target, connect: Duration) -> Result<Http, NativeError> {
        let mut roots = rustls::RootCertStore::empty();
        if target.endpoint.starts_with("https:") {
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        }
        if let Some(pem) = &target.ca_certificate_pem {
            for certificate in CertificateDer::pem_slice_iter(pem) {
                roots.add(certificate?)?;
            }
        }
        #[allow(deprecated)] // The same provider as in the S3 adapter, so that one is compiled.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut tcp = HttpConnector::new();
        tcp.enforce_http(false);
        tcp.set_nodelay(true);
        tcp.set_connect_timeout(Some(connect));
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(tcp);
        let client = Client::builder(TokioExecutor::new())
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(Duration::from_secs(20))
            .retry_canceled_requests(false)
            .build(connector);
        Ok(Http { client, keys: Keys::new(target)? })
    }

    /// The answer, whatever its status.
    pub(crate) async fn send(
        &self,
        method: Method,
        url: &str,
        headers: &[(&str, &str)],
        payload: Payload,
    ) -> Result<Response<Incoming>, ProviderError> {
        let invalid = |error: NativeError| ProviderError::new(Class::Invalid).native(error);
        let mut request = Request::builder().method(method.clone()).uri(url);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let (body, length) = match payload {
            Payload::Empty => (Full::default().map_err(|never| match never {}).boxed_unsync(), 0),
            Payload::Document(bytes) => {
                let length = bytes.len() as u64;
                (Full::new(Bytes::from(bytes)).map_err(|never| match never {}).boxed_unsync(), length)
            }
            Payload::Stream(stream, size) => (Known::new(stream, size).boxed_unsync(), size),
        };
        if length > 0 || matches!(method, Method::PUT | Method::POST | Method::PATCH) {
            request = request.header(CONTENT_LENGTH, length);
        }
        let request = request.body(body).map_err(|error| invalid(error.into()))?;
        self.client.request(request).await.map_err(|error| {
            let (network, bytes_sent) = network(Some(&error));
            let answer = Answer { network: Some(network), bytes_sent, ..Answer::default() };
            ProviderError::from_answer(&answer).native(error)
        })
    }
}

/// The whole body of a document.
pub(crate) async fn document(answer: Response<Incoming>) -> Result<Bytes, ProviderError> {
    let body = http_body_util::Limited::new(answer.into_body(), LARGEST_DOCUMENT);
    let whole = body.collect().await.map_err(|error| ProviderError::new(Class::Transient).native(error))?;
    Ok(whole.to_bytes())
}

/// The body of a download.
pub(crate) fn download(answer: Response<Incoming>) -> DownloadStream {
    answer
        .into_body()
        .into_data_stream()
        .map(|chunk| chunk.map_err(|error| ProviderError::new(Class::Transient).native(error)))
        .boxed()
}

pub(crate) fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

pub(crate) fn length(headers: &HeaderMap) -> Option<u64> {
    header(headers, CONTENT_LENGTH.as_str())?.parse().ok()
}

/// Size of the whole object, from the answer to a request for all or a part of it.
pub(crate) fn total(headers: &HeaderMap) -> Option<u64> {
    header(headers, "content-range").map_or_else(|| length(headers), crate::net::total_of)
}

/// Whether the answer to a request for a range has that range.
pub(crate) fn begins_at(headers: &HeaderMap, first: u64) -> bool {
    header(headers, "content-range").is_some_and(|given| given.starts_with(&format!("bytes {first}-")))
}

/// Why a request gave nothing useful.
pub(crate) struct Refusal {
    /// 0 without an answer.
    pub status: u16,
    /// A code that `errors.json` knows, or the store's own.
    #[cfg_attr(not(feature = "azblob"), allow(dead_code))]
    pub code: Option<String>,
    pub error: ProviderError,
}

impl Refusal {
    pub(crate) fn new(status: u16, headers: &HeaderMap, code: Option<String>, recorded_copy: bool) -> Self {
        let retry_after = header(headers, RETRY_AFTER.as_str()).and_then(|value| value.trim().parse::<u64>().ok());
        let answer = Answer { bytes_sent: true, status, code: code.as_deref(), recorded_copy, ..Answer::default() };
        let error =
            ProviderError::from_answer(&answer).retry_after_ms(retry_after.map(|seconds| seconds.saturating_mul(1000)));
        Refusal { status, code, error }
    }

    /// The object is not there. A missing bucket says nothing about that.
    pub(crate) fn is_missing_object(&self) -> bool {
        self.error.class() == Class::Missing && !self.error.no_bucket
    }

    /// A refusal of the adapter's own, without a request.
    #[cfg(feature = "azblob")]
    pub(crate) fn own(status: u16) -> Self {
        Refusal::new(status, &HeaderMap::new(), None, false)
    }
}

impl From<ProviderError> for Refusal {
    fn from(error: ProviderError) -> Self {
        Refusal { status: 0, code: None, error }
    }
}

impl From<Refusal> for ProviderError {
    fn from(refusal: Refusal) -> Self {
        refusal.error
    }
}
