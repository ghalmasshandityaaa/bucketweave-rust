//! Uploads in parts, and object lock, for the S3 adapter.

use super::s3::{HiddenError, S3, failure};
use crate::domain::failure::Class;
use crate::net::{Known, escape, escape_path};
use crate::ports::{Answered, CopyPart, Locker, Multipart, ProviderError, PutPart, SignPart, Stored, StoredPart};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::{ByteStream, DateTime, SdkBody};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, ObjectLockRetention, ObjectLockRetentionMode};

fn no_upload_id() -> ProviderError {
    ProviderError::new(Class::Transient)
}

impl Multipart for S3 {
    fn begin<'a>(&'a self, key: &'a str, content_type: &'a str) -> Answered<'a, String> {
        Box::pin(async move {
            let output = self
                .client
                .create_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .content_type(content_type)
                .customize()
                .config_override(self.settings().await?)
                .send()
                .await
                .map_err(|error| failure(error, false))?;
            output.upload_id.ok_or_else(no_upload_id)
        })
    }

    fn put_part(&self, part: PutPart) -> Answered<'_, String> {
        Box::pin(async move {
            let hidden = HiddenError::default();
            let body = SdkBody::from_body_1_x(Known::new(part.body, part.size));
            let output = self
                .client
                .upload_part()
                .bucket(&self.bucket)
                .key(part.key)
                .upload_id(part.upload_id)
                .part_number(part.number as i32)
                .content_length(i64::try_from(part.size).unwrap_or(i64::MAX))
                .body(ByteStream::new(body))
                .customize()
                .config_override(self.settings().await?)
                .interceptor(hidden.clone())
                .send()
                .await
                .map_err(|error| failure(error, false))?;
            hidden.check()?;
            output.e_tag.ok_or_else(|| ProviderError::new(Class::Integrity))
        })
    }

    fn copy_part(&self, part: CopyPart) -> Answered<'_, Option<String>> {
        Box::pin(async move {
            let hidden = HiddenError::default();
            let answer = self
                .client
                .upload_part_copy()
                .bucket(&self.bucket)
                .key(part.key)
                .upload_id(part.upload_id)
                .part_number(part.number as i32)
                .copy_source(format!("{}/{}", escape(&self.bucket), escape_path(&part.from)))
                .copy_source_if_match(part.if_match)
                .copy_source_range(format!("bytes={}-{}", part.range.0, part.range.1))
                .customize()
                .config_override(self.settings().await?)
                .interceptor(hidden.clone())
                .send()
                .await;
            match answer {
                Ok(output) => {
                    hidden.check()?;
                    let etag = output.copy_part_result.and_then(|result| result.e_tag);
                    etag.map(Some).ok_or_else(|| ProviderError::new(Class::Integrity))
                }
                Err(error) => {
                    let status = error.raw_response().map(|raw| raw.status().as_u16());
                    if status == Some(412) || error.code() == Some("NoSuchKey") {
                        return Ok(None);
                    }
                    Err(failure(error, false))
                }
            }
        })
    }

    fn sign_part(&self, part: SignPart) -> Answered<'_, String> {
        Box::pin(async move {
            let headers = part.headers;
            let signed = self
                .client
                .upload_part()
                .bucket(&self.bucket)
                .key(part.key)
                .upload_id(part.upload_id)
                .part_number(part.number as i32)
                .content_length(i64::try_from(part.size).unwrap_or(i64::MAX))
                .customize()
                .config_override(self.settings().await?)
                // Before signing, so that they are signed as headers.
                .mutate_request(move |request| {
                    for (name, value) in &headers {
                        request.headers_mut().insert(name.clone(), value.clone());
                    }
                })
                .presigned(S3::presigning(part.now, part.expires_in)?)
                .await
                .map_err(|error| failure(error, false))?;
            Ok(signed.uri().to_owned())
        })
    }

    fn parts<'a>(&'a self, key: &'a str, upload_id: &'a str) -> Answered<'a, Option<Vec<StoredPart>>> {
        Box::pin(async move {
            let mut found = Vec::new();
            let mut marker = None;
            loop {
                let page = self
                    .client
                    .list_parts()
                    .bucket(&self.bucket)
                    .key(key)
                    .upload_id(upload_id)
                    .set_part_number_marker(marker)
                    .customize()
                    .config_override(self.settings().await?)
                    .send()
                    .await;
                let page = match page {
                    Ok(page) => page,
                    Err(error) => {
                        let status = error.raw_response().map(|raw| raw.status().as_u16());
                        if error.code() == Some("NoSuchUpload")
                            || (status == Some(404) && error.code() != Some("NoSuchBucket"))
                        {
                            return Ok(None);
                        }
                        return Err(failure(error, false));
                    }
                };
                found.extend(page.parts.unwrap_or_default().into_iter().filter_map(|part| {
                    Some(StoredPart {
                        number: u32::try_from(part.part_number?).ok()?,
                        size: u64::try_from(part.size?).ok()?,
                        etag: part.e_tag?,
                    })
                }));
                if page.is_truncated != Some(true) || page.next_part_number_marker.is_none() {
                    return Ok(Some(found));
                }
                marker = page.next_part_number_marker;
            }
        })
    }

    fn complete<'a>(&'a self, key: &'a str, upload_id: &'a str, parts: &'a [(u32, String)]) -> Answered<'a, Stored> {
        Box::pin(async move {
            let hidden = HiddenError::default();
            let part = |(number, etag): &(u32, String)| {
                CompletedPart::builder().part_number(*number as i32).e_tag(etag).build()
            };
            let upload = CompletedMultipartUpload::builder().set_parts(Some(parts.iter().map(part).collect())).build();
            let output = self
                .client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(upload_id)
                .multipart_upload(upload)
                .customize()
                .config_override(self.settings().await?)
                .interceptor(hidden.clone())
                .send()
                .await
                .map_err(|error| failure(error, true))?;
            hidden.check()?;
            Ok(Stored { etag: output.e_tag, version: output.version_id })
        })
    }

    fn abort<'a>(&'a self, key: &'a str, upload_id: &'a str) -> Answered<'a, ()> {
        Box::pin(async move {
            let answer = self
                .client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(upload_id)
                .customize()
                .config_override(self.settings().await?)
                .send()
                .await;
            match answer {
                Ok(_) => Ok(()),
                Err(error) if error.code() == Some("NoSuchUpload") => Ok(()),
                Err(error) => Err(failure(error, false)),
            }
        })
    }

    fn uploads<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>> {
        Box::pin(async move {
            let mut found = Vec::new();
            let (mut key_marker, mut upload_marker) = (None, None);
            loop {
                let page = self
                    .client
                    .list_multipart_uploads()
                    .bucket(&self.bucket)
                    .prefix(key)
                    .set_key_marker(key_marker)
                    .set_upload_id_marker(upload_marker)
                    .customize()
                    .config_override(self.settings().await?)
                    .send()
                    .await
                    .map_err(|error| failure(error, false))?;
                let uploads = page.uploads.unwrap_or_default().into_iter();
                found.extend(uploads.filter(|upload| upload.key.as_deref() == Some(key)).filter_map(|u| u.upload_id));
                if page.is_truncated != Some(true) || page.next_key_marker.is_none() {
                    return Ok(found);
                }
                key_marker = page.next_key_marker;
                upload_marker = page.next_upload_id_marker;
            }
        })
    }
}

impl Locker for S3 {
    fn lock_until<'a>(
        &'a self,
        key: &'a str,
        version: Option<&'a str>,
        compliance: bool,
        until: i64,
    ) -> Answered<'a, ()> {
        Box::pin(async move {
            let mode = match compliance {
                true => ObjectLockRetentionMode::Compliance,
                false => ObjectLockRetentionMode::Governance,
            };
            let retention =
                ObjectLockRetention::builder().mode(mode).retain_until_date(DateTime::from_millis(until)).build();
            self.client
                .put_object_retention()
                .bucket(&self.bucket)
                .key(key)
                .set_version_id(version.map(Into::into))
                .retention(retention)
                .customize()
                .config_override(self.settings().await?)
                .send()
                .await
                .map(|_| ())
                .map_err(|error| failure(error, true))
        })
    }
}
