//! Azure Blob Storage over its REST interface.
//!
//! The access key of the credentials is the storage account, the secret key its account key. Every
//! request carries a shared access signature of its own that allows only this one operation.

use crate::domain::config::Target;
use crate::domain::failure::Class;
use crate::domain::limits::utc;
use crate::error::NativeError;
use crate::http::{Http, Payload, Refusal, begins_at, document, download, header, length, query, total};
use crate::net::{escape, escape_path};
use crate::ports::Clock as _;
use crate::ports::{
    Admin, Answered, Backend, BucketState, Copied, Copier, CopyObject, Deleter, Inspector, Listed, ListedPage, Lister,
    ObjectHead, Opened, ProviderError, PutObject, Reader, SignGet, SignPut, Signer, Stored, SystemClock, Writer,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use hyper::body::Incoming;
use hyper::header::HeaderMap;
use hyper::{Method, Response};
use quick_xml::escape::unescape;
use quick_xml::events::Event;
use sha2::Sha256;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// Version of the service interface, and of the signatures.
const VERSION: &str = "2025-01-05";
/// Looked at when a request arrives, not while its body is sent.
const SIGNED_FOR_MS: i64 = 900_000;

struct Azure {
    http: Http,
    endpoint: String,
    container: String,
    /// Prefix, last key and marker of a listing that can go on.
    listed: Mutex<Option<(String, String, String)>>,
}

/// Makes the backend of a target. No request is sent.
pub(crate) fn backend(target: &Target, connect: Duration) -> Result<Backend, NativeError> {
    let azure = Arc::new(Azure {
        http: Http::new(target, connect)?,
        endpoint: target.endpoint.clone(),
        container: target.bucket.clone(),
        listed: Mutex::new(None),
    });
    Ok(Backend {
        writer: Some(azure.clone()),
        reader: Some(azure.clone()),
        inspector: Some(azure.clone()),
        deleter: Some(azure.clone()),
        copier: Some(azure.clone()),
        signer: Some(azure.clone()),
        lister: Some(azure.clone()),
        admin: Some(azure),
        multipart: None,
        locker: None,
    })
}

fn time(ms: i64) -> String {
    let (year, month, day, hour, minute, second) = utc(ms);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn sign(key: &str, lines: &[&str]) -> Result<String, ProviderError> {
    let bad = |error: NativeError| ProviderError::new(Class::Auth).native(error);
    let key = STANDARD.decode(key).map_err(|error| bad(error.into()))?;
    let mut mac = Hmac::<Sha256>::new_from_slice(&key).map_err(|error| bad(error.into()))?;
    mac.update(lines.join("\n").as_bytes());
    Ok(STANDARD.encode(mac.finalize().into_bytes()))
}

/// The query of an account signature for the blob service.
fn account_signature(account: &str, key: &str, permission: &str, until: i64) -> Result<String, ProviderError> {
    let expiry = time(until);
    let signature = sign(key, &[account, permission, "b", "sco", "", &expiry, "", "", VERSION, "", ""])?;
    Ok(query(&[("sv", VERSION), ("ss", "b"), ("srt", "sco"), ("sp", permission), ("se", &expiry), ("sig", &signature)]))
}

/// Changes the headers of the answer to a signed download.
#[derive(Default)]
struct Answering<'a> {
    disposition: Option<&'a str>,
    content_type: Option<&'a str>,
}

/// The query of a signature that reads one blob.
fn blob_signature(
    account: &str,
    key: &str,
    path: &str,
    until: i64,
    answering: &Answering<'_>,
) -> Result<String, ProviderError> {
    let expiry = time(until);
    let resource = format!("/blob/{account}/{path}");
    let disposition = answering.disposition.unwrap_or_default();
    let content_type = answering.content_type.unwrap_or_default();
    let lines = ["r", "", &expiry, &resource, "", "", "", VERSION, "b", "", "", "", disposition, "", "", content_type];
    let signature = sign(key, &lines)?;
    let mut pairs = vec![("sv", VERSION), ("sr", "b"), ("sp", "r"), ("se", expiry.as_str())];
    pairs.extend(answering.disposition.map(|value| ("rscd", value)));
    pairs.extend(answering.content_type.map(|value| ("rsct", value)));
    pairs.push(("sig", &signature));
    Ok(query(&pairs))
}

struct Ask<'a> {
    method: Method,
    key: Option<&'a str>,
    permission: &'a str,
    query: &'a [(&'a str, &'a str)],
    headers: &'a [(&'a str, &'a str)],
    payload: Payload,
    recorded_copy: bool,
}

impl<'a> Ask<'a> {
    fn new(method: Method, key: Option<&'a str>, permission: &'a str) -> Self {
        Ask { method, key, permission, query: &[], headers: &[], payload: Payload::Empty, recorded_copy: false }
    }
}

const CONTAINER: (&str, &str) = ("restype", "container");

impl Azure {
    fn url(&self, key: Option<&str>) -> String {
        let blob = key.map(|key| format!("/{}", escape_path(key))).unwrap_or_default();
        format!("{}/{}{blob}", self.endpoint, escape(&self.container))
    }

    async fn send(&self, ask: Ask<'_>) -> Result<Response<Incoming>, Refusal> {
        let keys = self.http.keys.current().await?;
        let until = SystemClock.now_ms() + SIGNED_FOR_MS;
        let signature = account_signature(keys.access_key(), keys.secret_key(), ask.permission, until)?;
        let given = if ask.query.is_empty() { String::new() } else { query(ask.query) + "&" };
        let url = format!("{}?{given}{signature}", self.url(ask.key));
        let mut headers = vec![("x-ms-version", VERSION)];
        headers.extend(ask.headers);
        let answer = self.http.send(ask.method, &url, &headers, ask.payload).await?;
        let status = answer.status();
        if status.is_success() {
            return Ok(answer);
        }
        let code = header(answer.headers(), "x-ms-error-code").map(|code| match code {
            "ServerBusy" => "SlowDown".to_owned(),
            code => code.to_owned(),
        });
        let recorded_copy = ask.recorded_copy && code.as_deref() != Some("ContainerNotFound");
        Err(Refusal::new(status.as_u16(), answer.headers(), code, recorded_copy))
    }

    async fn page(&self, prefix: &str, marker: &str, limit: &str, versions: bool) -> Result<Page, Refusal> {
        let mut given = vec![CONTAINER, ("comp", "list"), ("prefix", prefix), ("maxresults", limit)];
        if versions {
            given.push(("include", "versions"));
        }
        if !marker.is_empty() {
            given.push(("marker", marker));
        }
        let answer = self.send(Ask { query: &given, ..Ask::new(Method::GET, None, "l") }).await?;
        let document = document(answer).await?;
        let page = parse(&document).ok_or_else(|| ProviderError::new(Class::Transient))?;
        Ok(page)
    }

    async fn delete_blob(&self, key: &str, permission: &str, version: Option<&str>) -> Result<(), Refusal> {
        let given = version_of(version);
        let ask = Ask { query: &given, recorded_copy: true, ..Ask::new(Method::DELETE, Some(key), permission) };
        match self.send(ask).await {
            Err(refusal) if !refusal.is_missing_object() => Err(refusal),
            _ => Ok(()),
        }
    }
}

fn version_of(version: Option<&str>) -> Vec<(&str, &str)> {
    version.map(|version| ("versionid", version)).into_iter().collect()
}

fn stored(headers: &HeaderMap) -> Stored {
    let get = |name| header(headers, name).map(str::to_owned);
    Stored { etag: get("etag"), version: get("x-ms-version-id") }
}

#[derive(Default)]
struct Blob {
    name: String,
    size: u64,
    etag: String,
    version: String,
}

#[derive(Default)]
struct Page {
    blobs: Vec<Blob>,
    next: String,
}

/// The answer to a listing.
fn parse(document: &[u8]) -> Option<Page> {
    // The service begins it with a byte order mark.
    let text = std::str::from_utf8(document).ok()?.trim_start_matches('\u{feff}');
    let mut reader = quick_xml::Reader::from_str(text);
    let mut page = Page::default();
    let mut path: Vec<String> = Vec::new();
    let mut encoded = false;
    let mut value = String::new();
    loop {
        match reader.read_event().ok()? {
            Event::Start(start) => {
                let name = start.name().as_ref().to_owned();
                if name == "Blob" {
                    page.blobs.push(Blob::default());
                }
                // A name with characters that XML cannot hold.
                encoded = name == "Name" && start.attributes().flatten().any(|a| a.key.as_ref() == "Encoded");
                path.push(name);
                value.clear();
            }
            Event::Text(text) => value.push_str(&text),
            Event::GeneralRef(reference) => {
                value.push('&');
                value.push_str(&reference);
                value.push(';');
            }
            Event::End(_) => {
                let name = path.pop()?;
                let text = unescape(&value).ok()?;
                match (page.blobs.last_mut(), path.last().map(String::as_str), name.as_str()) {
                    (Some(blob), Some("Blob"), "Name") if encoded => {
                        blob.name = percent_encoding::percent_decode_str(&text).decode_utf8().ok()?.into_owned();
                    }
                    (Some(blob), Some("Blob"), "Name") => blob.name = text.into_owned(),
                    (Some(blob), Some("Blob"), "VersionId") => blob.version = text.into_owned(),
                    (Some(blob), Some("Properties"), "Content-Length") => blob.size = text.parse().ok()?,
                    (Some(blob), Some("Properties"), "Etag") => blob.etag = format!("\"{}\"", text.trim_matches('"')),
                    (_, Some("EnumerationResults"), "NextMarker") => page.next = text.into_owned(),
                    _ => {}
                }
                value.clear();
            }
            Event::Eof => return path.is_empty().then_some(page),
            _ => {}
        }
    }
}

impl Writer for Azure {
    fn put(&self, object: PutObject) -> Answered<'_, Stored> {
        Box::pin(async move {
            let headers = [("x-ms-blob-type", "BlockBlob"), ("content-type", object.content_type.as_str())];
            let payload = Payload::Stream(object.body, object.size);
            let ask = Ask { headers: &headers, payload, ..Ask::new(Method::PUT, Some(&object.key), "cw") };
            Ok(stored(self.send(ask).await?.headers()))
        })
    }
}

impl Reader for Azure {
    fn get<'a>(&'a self, key: &'a str, version: Option<&'a str>, range: Option<(u64, u64)>) -> Answered<'a, Opened> {
        Box::pin(async move {
            let given = version_of(version);
            let wanted = range.map(|(first, last)| format!("bytes={first}-{last}"));
            let headers: Vec<_> = wanted.iter().map(|range| ("range", range.as_str())).collect();
            let ask =
                Ask { query: &given, headers: &headers, recorded_copy: true, ..Ask::new(Method::GET, Some(key), "r") };
            let answer = self.send(ask).await?;
            if range.is_some_and(|(first, _)| !begins_at(answer.headers(), first)) {
                return Err(ProviderError::new(Class::Integrity));
            }
            let (headers, etag) = (answer.headers(), stored(answer.headers()).etag);
            Ok(Opened { size: length(headers).unwrap_or(0), total: total(headers), etag, body: download(answer) })
        })
    }
}

impl Inspector for Azure {
    fn head<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, Option<ObjectHead>> {
        Box::pin(async move {
            let given = version_of(version);
            let ask = Ask { query: &given, recorded_copy: true, ..Ask::new(Method::HEAD, Some(key), "r") };
            let answer = match self.send(ask).await {
                Err(refusal) if refusal.is_missing_object() => return Ok(None),
                other => other?,
            };
            let headers = answer.headers();
            let Stored { etag, version } = stored(headers);
            Ok(Some(ObjectHead {
                size: length(headers).unwrap_or(0),
                etag,
                version,
                content_type: header(headers, "content-type").map(str::to_owned),
                sha256: None,
            }))
        })
    }
}

impl Deleter for Azure {
    fn delete<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, ()> {
        Box::pin(async move {
            match self.delete_blob(key, "dx", version).await {
                Err(refusal) if refusal.code.as_deref() == Some("OperationNotAllowedOnRootBlob") => {
                    // The current version cannot be deleted by its id. Without it, it becomes a previous one.
                    self.delete_blob(key, "d", None).await?;
                    Ok(self.delete_blob(key, "dx", version).await?)
                }
                other => Ok(other?),
            }
        })
    }

    fn versions<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>> {
        Box::pin(async move {
            let mut found = Vec::new();
            let mut marker = String::new();
            loop {
                let page = self.page(key, &marker, "5000", true).await?;
                let others = page.blobs.iter().any(|blob| blob.name != key);
                found.extend(page.blobs.into_iter().filter(|blob| blob.name == key).map(|blob| blob.version));
                marker = page.next;
                if marker.is_empty() || others {
                    return Ok(found);
                }
            }
        })
    }
}

impl Copier for Azure {
    fn copy(&self, copy: CopyObject) -> Answered<'_, Copied> {
        Box::pin(async move {
            let keys = self.http.keys.current().await?;
            let until = SystemClock.now_ms() + SIGNED_FOR_MS;
            let path = format!("{}/{}", self.container, copy.from);
            let signature = blob_signature(keys.access_key(), keys.secret_key(), &path, until, &Answering::default())?;
            let source = format!("{}?{signature}", self.url(Some(&copy.from)));
            let headers = [
                ("x-ms-blob-type", "BlockBlob"),
                ("x-ms-copy-source", source.as_str()),
                ("x-ms-source-if-match", copy.if_match.as_str()),
                ("x-ms-copy-source-blob-properties", "false"),
                ("x-ms-blob-content-type", copy.content_type.as_str()),
            ];
            let ask = Ask { headers: &headers, ..Ask::new(Method::PUT, Some(&copy.to), "cw") };
            match self.send(ask).await {
                Ok(answer) => Ok(Copied::Done(stored(answer.headers()))),
                Err(refusal) if refusal.status == 412 => Ok(Copied::SourceChanged),
                Err(refusal) if refusal.status == 404 && refusal.code.as_deref() != Some("ContainerNotFound") => {
                    Ok(Copied::SourceChanged)
                }
                Err(refusal) => Err(refusal.error),
            }
        })
    }
}

impl Signer for Azure {
    fn credentials_end(&self) -> Answered<'_, Option<i64>> {
        Box::pin(async { Ok(self.http.keys.current().await?.expires_at_ms) })
    }

    fn sign_get(&self, get: SignGet) -> Answered<'_, String> {
        Box::pin(async move {
            // No key is written twice, so the current version is the recorded one.
            let keys = self.http.keys.current().await?;
            let until = get.now + i64::from(get.expires_in) * 1000;
            let answering = Answering {
                disposition: get.content_disposition.as_deref(),
                content_type: get.content_type.as_deref(),
            };
            let path = format!("{}/{}", self.container, get.key);
            let signature = blob_signature(keys.access_key(), keys.secret_key(), &path, until, &answering)?;
            Ok(format!("{}?{signature}", self.url(Some(&get.key))))
        })
    }

    fn sign_put(&self, _: SignPut) -> Answered<'_, String> {
        // A shared access signature binds neither length nor type: a ticket would take any amount of bytes.
        Box::pin(async { Err(Refusal::own(501).error) })
    }
}

impl Lister for Azure {
    fn list<'a>(&'a self, prefix: &'a str, after: &'a str, limit: u32) -> Answered<'a, ListedPage> {
        Box::pin(async move {
            // The service has only markers of its own, no "after this key", so the last one is remembered.
            // A scan that goes on in another process skips what it has seen.
            let known = self.listed.lock().unwrap_or_else(PoisonError::into_inner).clone();
            let known = known.filter(|(of, last, _)| of == prefix && last == after);
            let mut marker = known.map(|(_, _, marker)| marker).unwrap_or_default();
            let mut items: Vec<Listed> = Vec::new();
            loop {
                let page = self.page(prefix, &marker, &limit.to_string(), false).await?;
                marker = page.next;
                items.extend(page.blobs.into_iter().filter(|blob| blob.name.as_str() > after).map(|blob| Listed {
                    key: blob.name,
                    size: blob.size,
                    etag: Some(blob.etag),
                }));
                if !items.is_empty() || marker.is_empty() {
                    break;
                }
            }
            let more = !marker.is_empty();
            if let Some(last) = items.last().filter(|_| more) {
                let place = (prefix.to_owned(), last.key.clone(), marker);
                *self.listed.lock().unwrap_or_else(PoisonError::into_inner) = Some(place);
            }
            Ok(ListedPage { items, more })
        })
    }
}

// CORS, versioning and lifecycle rules belong to the whole storage account, not to a container.
impl Admin for Azure {
    fn inspect(&self) -> Answered<'_, BucketState> {
        Box::pin(async {
            match self.send(Ask { query: &[CONTAINER], ..Ask::new(Method::GET, None, "r") }).await {
                Ok(_) => Ok(BucketState { exists: true, ..BucketState::default() }),
                Err(refusal) if refusal.status == 404 => Ok(BucketState::default()),
                Err(refusal) => Err(refusal.error),
            }
        })
    }

    fn create(&self) -> Answered<'_, ()> {
        Box::pin(async {
            self.send(Ask { query: &[CONTAINER], ..Ask::new(Method::PUT, None, "cw") }).await?;
            Ok(())
        })
    }

    fn delete_empty(&self) -> Answered<'_, ()> {
        Box::pin(async {
            // The service deletes a container with everything in it, so an empty one has to be proved first.
            if !self.page("", "", "1", false).await?.blobs.is_empty() {
                return Err(Refusal::own(409).error);
            }
            self.send(Ask { query: &[CONTAINER], ..Ask::new(Method::DELETE, None, "d") }).await?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_listing_is_read_as_it_is_meant() {
        let document = "\u{feff}<?xml version=\"1.0\"?><EnumerationResults><Blobs>\
            <Blob><Name>a &amp;&#x20;é/b</Name><VersionId>v1</VersionId><Properties><Etag>0x8D</Etag>\
            <Content-Length>12</Content-Length></Properties></Blob>\
            <Blob><Name Encoded=\"true\">c%EF%BF%BE</Name><Properties><Content-Length>0</Content-Length>\
            </Properties></Blob></Blobs><NextMarker>m&lt;1</NextMarker></EnumerationResults>";
        let page = parse(document.as_bytes()).unwrap();
        assert_eq!(page.next, "m<1");
        assert_eq!(page.blobs[0].name, "a & é/b");
        assert_eq!((page.blobs[0].size, page.blobs[0].etag.as_str()), (12, "\"0x8D\""));
        assert_eq!(page.blobs[1].name, "c\u{fffe}");
        assert!(parse(&document.as_bytes()[..200]).is_none());
    }
}
