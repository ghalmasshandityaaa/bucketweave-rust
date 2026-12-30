//! The S3 adapter, over the AWS SDK with its retries and checksum trailers off.

use crate::domain::config::{Credentials, CredentialsSource, Target};
use crate::domain::failure::{Answer, Class, Network};
use crate::domain::json::hex;
use crate::error::NativeError;
use crate::net::{Keys, Known, escape, escape_path, network};
use crate::ports::{
    Admin, Answered, Backend, BucketState, Copied, Copier, CopyObject, CorsRule, Deleter, Inspector, Listed,
    ListedPage, Lister, ObjectHead, Opened, ProviderError, PutObject, Reader, SignGet, SignPut, Signer, Stored, Writer,
};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::interceptors::AfterDeserializationInterceptorContextRef;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{
    self, BehaviorVersion, ConfigBag, Intercept, Region, RequestChecksumCalculation, ResponseChecksumValidation,
    RuntimeComponents, StalledStreamProtectionConfig,
};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::operation::copy_object::CopyObjectError;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::{ByteStream, SdkBody};
use aws_sdk_s3::types::{
    self, BucketLifecycleConfiguration, BucketLocationConstraint, BucketVersioningStatus, ChecksumMode,
    CorsConfiguration, CreateBucketConfiguration, ExpirationStatus, LifecycleExpiration, LifecycleRule,
    LifecycleRuleFilter, MetadataDirective, TaggingDirective, VersioningConfiguration,
};
use aws_smithy_http_client::tls::{self, TlsContext, TrustStore};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures_util::stream::{self, StreamExt};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, UNIX_EPOCH};

pub(crate) struct S3 {
    /// The service of Amazon itself, not a compatible one.
    amazon: bool,
    region: String,
    staging: String,
    pub(crate) client: Client,
    pub(crate) bucket: String,
    keys: Keys,
}

/// Makes the S3 backend of a target. No request is sent.
pub(crate) fn backend(target: &Target, connect: Duration) -> Result<Backend, NativeError> {
    let keys = Keys::new(target)?;
    let mut trust = TrustStore::default().with_native_roots(true);
    if let Some(pem) = &target.ca_certificate_pem {
        trust = trust.with_pem_certificate(pem.clone());
    }
    let context = TlsContext::builder().with_trust_store(trust).build()?;
    let http = aws_smithy_http_client::Builder::new()
        .tls_provider(tls::Provider::Rustls(tls::rustls_provider::CryptoMode::Ring))
        .tls_context(context)
        .build_https();
    let region = match target.region.as_str() {
        "" => "us-east-1",
        region => region,
    };
    let mut config = config::Builder::new()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(&target.endpoint)
        .region(Region::new(region.to_owned()))
        .force_path_style(target.path_style)
        .http_client(http)
        .retry_config(RetryConfig::disabled())
        .timeout_config(TimeoutConfig::builder().connect_timeout(connect).build())
        .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
        .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
        .response_checksum_validation(ResponseChecksumValidation::WhenRequired);
    if let CredentialsSource::Fixed(fixed) = &keys.source {
        config = config.credentials_provider(sdk_credentials(fixed));
    }
    let s3 = Arc::new(S3 {
        amazon: target.endpoint.contains(".amazonaws.com"),
        region: target.region.clone(),
        staging: format!("{}/s/", target.managed_prefix),
        client: Client::from_conf(config.build()),
        bucket: target.bucket.clone(),
        keys,
    });
    Ok(Backend {
        writer: Some(s3.clone()),
        reader: Some(s3.clone()),
        inspector: Some(s3.clone()),
        deleter: Some(s3.clone()),
        copier: Some(s3.clone()),
        signer: Some(s3.clone()),
        lister: Some(s3.clone()),
        admin: Some(s3.clone()),
        multipart: Some(s3.clone()),
        locker: Some(s3),
    })
}

fn sdk_credentials(own: &Credentials) -> config::Credentials {
    config::Credentials::new(
        &own.access_key,
        &own.secret_key,
        own.session_token.clone(),
        own.expires_at_ms.and_then(|at| UNIX_EPOCH.checked_add(Duration::from_millis(at.max(0) as u64))),
        "bucketweave",
    )
}

impl S3 {
    /// Settings of one request: only credentials from a callback.
    pub(crate) async fn settings(&self) -> Result<config::Builder, ProviderError> {
        let builder = config::Builder::new();
        Ok(match &self.keys.source {
            CredentialsSource::Fixed(_) => builder,
            CredentialsSource::Callback(_) => {
                builder.credentials_provider(sdk_credentials(&self.keys.current().await?))
            }
        })
    }

    pub(crate) fn presigning(now: i64, expires_in: u32) -> Result<PresigningConfig, ProviderError> {
        PresigningConfig::builder()
            .start_time(UNIX_EPOCH + Duration::from_millis(now.max(0) as u64))
            .expires_in(Duration::from_secs(expires_in.into()))
            .build()
            .map_err(|error| ProviderError::new(Class::Invalid).native(error))
    }
}

/// Finds an error document inside an answer that says 200.
#[derive(Clone, Debug, Default)]
pub(crate) struct HiddenError(Arc<Mutex<Option<(String, String)>>>);

impl Intercept for HiddenError {
    fn name(&self) -> &'static str {
        "HiddenError"
    }

    fn read_after_deserialization(
        &self,
        context: &AfterDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), NativeError> {
        let response = context.response();
        if response.status().is_success()
            && let Some(text) = response.body().bytes().and_then(|bytes| std::str::from_utf8(bytes).ok())
            && let (Some(_), Some(code)) = (text.find("<Error"), element(text, "Code"))
        {
            let message = element(text, "Message").unwrap_or_default();
            let found = (code.to_owned(), message.to_owned());
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(found);
        }
        Ok(())
    }
}

impl HiddenError {
    pub(crate) fn check(&self) -> Result<(), ProviderError> {
        let found = self.0.lock().unwrap_or_else(PoisonError::into_inner).take();
        match found {
            None => Ok(()),
            Some((code, message)) => Err(ProviderError::from_answer(&Answer {
                status: 200,
                code: Some(&code),
                message: Some(&message),
                bytes_sent: true,
                ..Answer::default()
            })),
        }
    }
}

fn element<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let start = text.find(&format!("<{name}>"))? + name.len() + 2;
    let end = text[start..].find(&format!("</{name}>"))?;
    Some(&text[start..start + end])
}

/// Turns an error of the SDK into a class. The error itself stays reachable only as `native`.
pub(crate) fn failure<E>(error: SdkError<E>, recorded_copy: bool) -> ProviderError
where
    E: std::error::Error + ProvideErrorMetadata + Send + Sync + 'static,
{
    let mut answer = Answer { recorded_copy, ..Answer::default() };
    let mut retry_after = None;
    let code = error.code().map(str::to_owned);
    let message = error.message().map(str::to_owned);
    match &error {
        SdkError::ConstructionFailure(_) => answer.status = 400,
        SdkError::TimeoutError(_) => {
            answer.network = Some(Network::Broken);
            answer.bytes_sent = true;
        }
        SdkError::DispatchFailure(failure) => {
            let source = failure.as_connector_error().map(|error| error as &(dyn std::error::Error + 'static));
            let (network, sent) = network(source);
            answer.network = Some(network);
            answer.bytes_sent = sent;
        }
        other => match other.raw_response() {
            Some(response) => {
                answer.status = response.status().as_u16();
                answer.code = code.as_deref();
                answer.message = message.as_deref();
                retry_after = response
                    .headers()
                    .get("retry-after")
                    .and_then(|value| value.trim().parse::<u64>().ok())
                    .map(|seconds| seconds.saturating_mul(1000));
            }
            None => {
                answer.network = Some(Network::Broken);
                answer.bytes_sent = true;
            }
        },
    }
    ProviderError::from_answer(&answer).retry_after_ms(retry_after).native(error)
}

impl Writer for S3 {
    fn put(&self, object: PutObject) -> Answered<'_, Stored> {
        Box::pin(async move {
            let hidden = HiddenError::default();
            let body = SdkBody::from_body_1_x(Known::new(object.body, object.size));
            let output = self
                .client
                .put_object()
                .bucket(&self.bucket)
                .key(object.key)
                .content_type(object.content_type)
                .content_length(i64::try_from(object.size).unwrap_or(i64::MAX))
                .body(ByteStream::new(body))
                .customize()
                .config_override(self.settings().await?)
                .interceptor(hidden.clone())
                .send()
                .await
                .map_err(|error| failure(error, false))?;
            hidden.check()?;
            Ok(Stored { etag: output.e_tag, version: output.version_id })
        })
    }
}

impl Reader for S3 {
    fn get<'a>(&'a self, key: &'a str, version: Option<&'a str>, range: Option<(u64, u64)>) -> Answered<'a, Opened> {
        Box::pin(async move {
            let output = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .set_version_id(version.map(Into::into))
                .set_range(range.map(|(first, last)| format!("bytes={first}-{last}")))
                .customize()
                .config_override(self.settings().await?)
                .send()
                .await
                .map_err(|error| failure(error, true))?;
            let size = output.content_length.and_then(|n| u64::try_from(n).ok());
            // A server that ignores the range would deliver other bytes than asked for.
            if let Some((first, _)) = range {
                let expected = format!("bytes {first}-");
                let given = output.content_range.as_deref().unwrap_or_default();
                if !given.starts_with(&expected) {
                    return Err(ProviderError::new(Class::Integrity));
                }
            }
            let body = stream::unfold(Some(output.body), |body| async move {
                let mut body = body?;
                match body.next().await? {
                    Ok(chunk) => Some((Ok(chunk), Some(body))),
                    Err(error) => {
                        let error = ProviderError::new(Class::Transient).native(error);
                        Some((Err(error), None))
                    }
                }
            });
            let total = match &output.content_range {
                Some(range) => crate::net::total_of(range),
                None => size,
            };
            Ok(Opened { size: size.unwrap_or(0), total, etag: output.e_tag, body: body.boxed() })
        })
    }
}

impl Inspector for S3 {
    fn head<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, Option<ObjectHead>> {
        Box::pin(async move {
            let answer = self
                .client
                .head_object()
                .bucket(&self.bucket)
                .key(key)
                .set_version_id(version.map(Into::into))
                .checksum_mode(ChecksumMode::Enabled)
                .customize()
                .config_override(self.settings().await?)
                .send()
                .await;
            let output = match answer {
                Ok(output) => output,
                Err(error) => {
                    let status = error.raw_response().map(|raw| raw.status().as_u16());
                    return match status {
                        Some(404) => Ok(None),
                        _ => Err(failure(error, true)),
                    };
                }
            };
            // The checksum of a multipart object can be one of its parts.
            let sha256 = output
                .checksum_sha256
                .filter(|sum| !sum.contains('-'))
                .and_then(|sum| STANDARD.decode(sum).ok())
                .filter(|bytes| bytes.len() == 32)
                .map(|bytes| hex(&bytes));
            Ok(Some(ObjectHead {
                size: output.content_length.and_then(|n| u64::try_from(n).ok()).unwrap_or(0),
                etag: output.e_tag,
                version: output.version_id,
                content_type: output.content_type,
                sha256,
            }))
        })
    }
}

impl Deleter for S3 {
    fn delete<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, ()> {
        Box::pin(async move {
            let hidden = HiddenError::default();
            self.client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .set_version_id(version.map(Into::into))
                .customize()
                .config_override(self.settings().await?)
                .interceptor(hidden.clone())
                .send()
                .await
                .map(|_| ())
                .or_else(|error| match error.raw_response().map(|raw| raw.status().as_u16()) {
                    Some(404) if error.code() != Some("NoSuchBucket") => Ok(()),
                    _ => Err(failure(error, false)),
                })?;
            hidden.check()
        })
    }

    fn versions<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>> {
        Box::pin(async move {
            let mut found = Vec::new();
            let (mut key_marker, mut version_marker) = (None, None);
            loop {
                let page = self
                    .client
                    .list_object_versions()
                    .bucket(&self.bucket)
                    .prefix(key)
                    .set_key_marker(key_marker)
                    .set_version_id_marker(version_marker)
                    .customize()
                    .config_override(self.settings().await?)
                    .send()
                    .await
                    .map_err(|error| failure(error, false))?;
                let versions = page.versions.unwrap_or_default().into_iter().map(|v| (v.key, v.version_id));
                let markers = page.delete_markers.unwrap_or_default().into_iter().map(|m| (m.key, m.version_id));
                found.extend(
                    versions
                        .chain(markers)
                        .filter(|(name, _)| name.as_deref() == Some(key))
                        .filter_map(|(_, version)| version),
                );
                if page.is_truncated != Some(true) || page.next_key_marker.is_none() {
                    return Ok(found);
                }
                key_marker = page.next_key_marker;
                version_marker = page.next_version_id_marker;
            }
        })
    }
}

impl Copier for S3 {
    fn copy(&self, copy: CopyObject) -> Answered<'_, Copied> {
        Box::pin(async move {
            let hidden = HiddenError::default();
            let answer = self
                .client
                .copy_object()
                .bucket(&self.bucket)
                .key(copy.to)
                .copy_source(format!("{}/{}", escape(&self.bucket), escape_path(&copy.from)))
                .copy_source_if_match(copy.if_match)
                .content_type(copy.content_type)
                .metadata_directive(MetadataDirective::Replace)
                .set_tagging_directive(copy.replace_tags.then_some(TaggingDirective::Replace))
                .customize()
                .config_override(self.settings().await?)
                .interceptor(hidden.clone())
                .send()
                .await;
            match answer {
                Ok(output) => {
                    hidden.check()?;
                    Ok(Copied::Done(Stored {
                        etag: output.copy_object_result.and_then(|result| result.e_tag),
                        version: output.version_id,
                    }))
                }
                Err(error) => {
                    let status = error.raw_response().map(|raw| raw.status().as_u16());
                    let gone = error.as_service_error().and_then(CopyObjectError::code) == Some("NoSuchKey");
                    if status == Some(412) || gone {
                        return Ok(Copied::SourceChanged);
                    }
                    Err(failure(error, false))
                }
            }
        })
    }
}

impl Signer for S3 {
    fn credentials_end(&self) -> Answered<'_, Option<i64>> {
        Box::pin(async { Ok(self.keys.current().await?.expires_at_ms) })
    }

    fn sign_get(&self, get: SignGet) -> Answered<'_, String> {
        Box::pin(async move {
            let signed = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(get.key)
                .set_version_id(get.version)
                .set_response_content_disposition(get.content_disposition)
                .set_response_content_type(get.content_type)
                .customize()
                .config_override(self.settings().await?)
                .presigned(S3::presigning(get.now, get.expires_in)?)
                .await
                .map_err(|error| failure(error, false))?;
            Ok(signed.uri().to_owned())
        })
    }

    fn sign_put(&self, put: SignPut) -> Answered<'_, String> {
        Box::pin(async move {
            let mut headers = put.headers;
            let signed = self
                .client
                .put_object()
                .bucket(&self.bucket)
                .key(put.key)
                .set_content_type(headers.remove("content-type"))
                .content_length(i64::try_from(put.size).unwrap_or(i64::MAX))
                .customize()
                .config_override(self.settings().await?)
                // Before signing, so that they are signed as headers.
                .mutate_request(move |request| {
                    for (name, value) in &headers {
                        request.headers_mut().insert(name.clone(), value.clone());
                    }
                })
                .presigned(S3::presigning(put.now, put.expires_in)?)
                .await
                .map_err(|error| failure(error, false))?;
            Ok(signed.uri().to_owned())
        })
    }
}

impl Lister for S3 {
    fn list<'a>(&'a self, prefix: &'a str, after: &'a str, limit: u32) -> Answered<'a, ListedPage> {
        Box::pin(async move {
            let mut next = None;
            loop {
                let page = self
                    .client
                    .list_objects_v2()
                    .bucket(&self.bucket)
                    .prefix(prefix)
                    .max_keys(i32::try_from(limit).unwrap_or(i32::MAX))
                    .set_start_after((!after.is_empty()).then(|| after.to_owned()))
                    .set_continuation_token(next.take())
                    .customize()
                    .config_override(self.settings().await?)
                    .send()
                    .await
                    .map_err(|error| failure(error, false))?;
                let items = page.contents.unwrap_or_default().into_iter().filter_map(|object| {
                    let size = object.size.and_then(|size| u64::try_from(size).ok()).unwrap_or(0);
                    Some(Listed { key: object.key?, size, etag: object.e_tag })
                });
                let (items, more): (Vec<_>, _) = (items.collect(), page.is_truncated == Some(true));
                next = page.next_continuation_token.filter(|_| more && items.is_empty());
                // A page can be empty and still not be the last.
                if next.is_none() {
                    return Ok(ListedPage { items, more });
                }
            }
        })
    }
}

/// Sends a request about the bucket.
macro_rules! about_bucket {
    ($self:ident, $operation:ident $(, $field:ident: $value:expr)*) => {
        $self
            .client
            .$operation()
            .bucket(&$self.bucket)
            $(.$field($value))*
            .customize()
            .config_override($self.settings().await?)
            .send()
            .await
    };
}

fn status_of<E>(error: &SdkError<E>) -> u16 {
    error.raw_response().map_or(0, |raw| raw.status().as_u16())
}

/// The answer to a question that not every store knows. `Ok(None)`: this one does not tell.
fn told<T, E>(answer: Result<T, SdkError<E>>) -> Result<Option<T>, ProviderError>
where
    E: std::error::Error + ProvideErrorMetadata + Send + Sync + 'static,
{
    match answer {
        Ok(answer) => Ok(Some(answer)),
        Err(error) => {
            let error = failure(error, false);
            if error.class() == Class::Invalid { Ok(None) } else { Err(error) }
        }
    }
}

fn malformed(error: impl Into<NativeError>) -> ProviderError {
    ProviderError::new(Class::Invalid).native(error)
}

fn staging_rule(prefix: &str) -> String {
    format!("bucketweave {prefix}")
}

impl S3 {
    async fn lifecycle(&self) -> Result<Option<Vec<LifecycleRule>>, ProviderError> {
        match about_bucket!(self, get_bucket_lifecycle_configuration) {
            Err(error) if status_of(&error) == 404 => Ok(Some(Vec::new())),
            answer => Ok(told(answer)?.map(|found| found.rules.unwrap_or_default())),
        }
    }
}

impl Admin for S3 {
    fn inspect(&self) -> Answered<'_, BucketState> {
        Box::pin(async move {
            match about_bucket!(self, head_bucket) {
                Err(error) if status_of(&error) == 404 => return Ok(BucketState::default()),
                answer => answer.map_err(|error| failure(error, false))?,
            };
            let versioning = told(about_bucket!(self, get_bucket_versioning))?;
            let cors = match about_bucket!(self, get_bucket_cors) {
                // The store has such rules, and none are set.
                Err(error) if status_of(&error) == 404 => Some(Vec::new()),
                answer => told(answer)?.map(|found| found.cors_rules.unwrap_or_default()),
            };
            let rules = self.lifecycle().await?.unwrap_or_default();
            let staging = rules.iter().find(|rule| rule.id.as_deref() == Some(&staging_rule(&self.staging)));
            let days = staging.and_then(|rule| rule.expiration.as_ref()?.days);
            Ok(BucketState {
                exists: true,
                versioning: versioning.map(|found| found.status == Some(BucketVersioningStatus::Enabled)),
                cors: cors.map(|rules| {
                    rules
                        .into_iter()
                        .map(|rule| CorsRule {
                            origins: rule.allowed_origins,
                            methods: rule.allowed_methods,
                            headers: rule.allowed_headers.unwrap_or_default(),
                            max_age_seconds: rule.max_age_seconds.and_then(|n| u32::try_from(n).ok()).unwrap_or(0),
                        })
                        .collect()
                }),
                staging_expiry_days: days.and_then(|days| u32::try_from(days).ok()),
            })
        })
    }

    fn create(&self) -> Answered<'_, ()> {
        Box::pin(async move {
            // Amazon wants the region named, and refuses its first one.
            let place = (self.amazon && !matches!(self.region.as_str(), "" | "us-east-1")).then(|| {
                CreateBucketConfiguration::builder()
                    .location_constraint(BucketLocationConstraint::from(self.region.as_str()))
                    .build()
            });
            about_bucket!(self, create_bucket, set_create_bucket_configuration: place)
                .map(|_| ())
                .map_err(|error| failure(error, false))
        })
    }

    fn delete_empty(&self) -> Answered<'_, ()> {
        Box::pin(async move {
            // Not every compatible store refuses to delete a bucket that holds something.
            if !self.list("", "", 1).await?.items.is_empty() {
                let answer = Answer { status: 409, bytes_sent: true, ..Answer::default() };
                return Err(ProviderError::from_answer(&answer));
            }
            about_bucket!(self, delete_bucket).map(|_| ()).map_err(|error| failure(error, false))
        })
    }

    fn set_cors<'a>(&'a self, rules: &'a [CorsRule]) -> Answered<'a, ()> {
        Box::pin(async move {
            if rules.is_empty() {
                return about_bucket!(self, delete_bucket_cors).map(|_| ()).map_err(|error| failure(error, false));
            }
            let mut document = CorsConfiguration::builder();
            for rule in rules {
                let rule = types::CorsRule::builder()
                    .set_allowed_origins(Some(rule.origins.clone()))
                    .set_allowed_methods(Some(rule.methods.clone()))
                    .set_allowed_headers(Some(rule.headers.clone()))
                    .expose_headers("ETag")
                    .max_age_seconds(i32::try_from(rule.max_age_seconds).unwrap_or(i32::MAX))
                    .build()
                    .map_err(malformed)?;
                document = document.cors_rules(rule);
            }
            let document = document.build().map_err(malformed)?;
            about_bucket!(self, put_bucket_cors, cors_configuration: document)
                .map(|_| ())
                .map_err(|error| failure(error, false))
        })
    }

    fn set_versioning(&self, enabled: bool) -> Answered<'_, ()> {
        Box::pin(async move {
            let status = if enabled { BucketVersioningStatus::Enabled } else { BucketVersioningStatus::Suspended };
            let document = VersioningConfiguration::builder().status(status).build();
            about_bucket!(self, put_bucket_versioning, versioning_configuration: document)
                .map(|_| ())
                .map_err(|error| failure(error, false))
        })
    }

    fn expire<'a>(&'a self, prefix: &'a str, days: u32) -> Answered<'a, ()> {
        Box::pin(async move {
            let name = staging_rule(prefix);
            let mut rules = self.lifecycle().await?.unwrap_or_default();
            rules.retain(|rule| rule.id.as_deref() != Some(&name));
            let days = i32::try_from(days).unwrap_or(i32::MAX);
            let rule = LifecycleRule::builder()
                .id(name)
                .status(ExpirationStatus::Enabled)
                .filter(LifecycleRuleFilter::builder().prefix(prefix).build())
                .expiration(LifecycleExpiration::builder().days(days).build())
                .build()
                .map_err(malformed)?;
            rules.push(rule);
            let document = BucketLifecycleConfiguration::builder().set_rules(Some(rules)).build().map_err(malformed)?;
            about_bucket!(self, put_bucket_lifecycle_configuration, lifecycle_configuration: document)
                .map(|_| ())
                .map_err(|error| failure(error, false))
        })
    }
}
