//! Encrypted objects: sealing what is uploaded, opening what is read (SPEC section 12).

use crate::body::Body;
use crate::catalog::Transfer;
use crate::engine::{Call, Engine};
use crate::error::Result;
use std::sync::{Arc, Mutex, PoisonError};

/// What goes to the providers under one generation.
pub(crate) struct Payload {
    pub body: Body,
    pub stored_size: i64,
    /// The text for the catalog, when the body is sealed.
    pub transform: Option<String>,
    /// SHA-256 of the content itself, once a sealed body was read to its end.
    content_sha256: Option<Arc<Mutex<Option<String>>>>,
    spooled: bool,
    reads_once: bool,
    in_memory: bool,
}

impl Payload {
    pub(crate) fn plain(body: Body, stored_size: i64) -> Self {
        let (reads_once, in_memory) = (body.is_once(), body.is_in_memory());
        Payload { body, stored_size, transform: None, content_sha256: None, spooled: false, reads_once, in_memory }
    }

    /// Whether the body is in a file, so that it can be sent again whatever it came from.
    pub(crate) fn is_spooled(&self) -> bool {
        self.spooled
    }

    /// Whether another reading would need another generation: there is none, or its bytes may be
    /// others, and a key must never seal two contents.
    pub(crate) fn is_for_one_reading(&self) -> bool {
        !self.spooled && (self.reads_once || (self.transform.is_some() && !self.in_memory))
    }

    /// The hash of the content, given the hash of what was sent.
    pub(crate) fn sha256(&self, sent: String) -> String {
        let content = self.content_sha256.as_ref();
        content.and_then(|hash| hash.lock().unwrap_or_else(PoisonError::into_inner).clone()).unwrap_or(sent)
    }
}

#[cfg(not(feature = "transforms"))]
impl Engine {
    pub(crate) fn seals(&self) -> bool {
        false
    }

    pub(crate) fn upper_bound(&self, size: i64) -> i64 {
        size
    }

    pub(crate) async fn payload(&self, _: &Call, body: &Body, row: &Transfer) -> Result<Payload> {
        Ok(Payload::plain(body.clone(), row.size))
    }
}

#[cfg(feature = "transforms")]
pub use sealed::Transforms;
#[cfg(feature = "transforms")]
pub(crate) use sealed::{unwrap_key, wrap_key};

#[cfg(feature = "transforms")]
mod sealed {
    use super::*;
    use crate::body::{Fault, WrongLength};
    use crate::domain::transform::{Codec, Descriptor, LARGEST_CHUNK, Sealer, chunk_count, upper_bound, wrap_aad};
    use crate::error::{Code, Error, NativeError};
    use crate::ports::{KeyProvider, UploadStream, WrappedKey};
    use crate::usecases::put::broken;
    use bytes::{Bytes, BytesMut};
    use futures_util::stream::{self, StreamExt};
    use std::path::PathBuf;
    use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

    /// Encryption of every new object. Reads, copies and listings work as before; signed
    /// downloads and direct uploads do not, because the provider has no key.
    #[derive(Clone)]
    pub struct Transforms {
        pub(crate) keys: Arc<dyn KeyProvider>,
        pub(crate) codec: Codec,
        pub(crate) chunk: i64,
        spool_dir: Option<PathBuf>,
        max_spool_bytes: u64,
    }

    impl Transforms {
        /// With the keys of a [`LocalKeys`](crate::LocalKeys) or of your own key service.
        pub fn new(keys: impl KeyProvider + 'static) -> Self {
            Transforms {
                keys: Arc::new(keys),
                codec: Codec::None,
                chunk: 1 << 20,
                spool_dir: None,
                max_spool_bytes: 1 << 30,
            }
        }

        /// Compresses the content before it is encrypted. Default: not.
        #[must_use]
        pub fn codec(mut self, codec: Codec) -> Self {
            self.codec = codec;
            self
        }

        /// Bytes that are encrypted together, 64 KiB to 16 MiB. A range read fetches whole
        /// chunks. Default 1 MiB.
        #[must_use]
        pub fn chunk_bytes(mut self, bytes: u32) -> Self {
            self.chunk = bytes.into();
            self
        }

        /// Where [`Codec::Zstd`] keeps an encrypted object until its size is known. Default: the
        /// temporary directory of the system.
        #[must_use]
        pub fn spool_dir(mut self, dir: impl Into<PathBuf>) -> Self {
            self.spool_dir = Some(dir.into());
            self
        }

        /// Largest temporary file. Default 1 GiB.
        #[must_use]
        pub fn max_spool_bytes(mut self, bytes: u64) -> Self {
            self.max_spool_bytes = bytes;
            self
        }

        pub(crate) fn check(&self) -> Result<()> {
            match (1 << 16..=LARGEST_CHUNK).contains(&self.chunk) {
                true => Ok(()),
                false => Err(Error::config("transforms.chunkBytes")),
            }
        }
    }

    impl std::fmt::Debug for Transforms {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Transforms").field("codec", &self.codec).field("chunk", &self.chunk).finish_non_exhaustive()
        }
    }

    fn no_key(error: NativeError) -> Error {
        Error::new(Code::KeyUnavailable).with_native(Some(error))
    }

    pub(crate) async fn wrap_key(
        settings: &Transforms,
        dek: &[u8; 32],
        namespace: &str,
        generation: &str,
    ) -> Result<WrappedKey> {
        settings.keys.wrap(dek, &wrap_aad(namespace, generation)).await.map_err(no_key)
    }

    pub(crate) async fn unwrap_key(
        settings: Option<&Transforms>,
        found: &Descriptor,
        namespace: &str,
        generation: &str,
    ) -> Result<[u8; 32]> {
        let missing = || Error::detail(Code::KeyUnavailable, "transforms");
        let settings = settings.ok_or_else(missing)?;
        let key = WrappedKey { kid: found.kid.clone(), wdek: found.wdek.clone() };
        settings.keys.unwrap(&key, &wrap_aad(namespace, generation)).await.map_err(no_key)
    }

    /// Reads the content and gives the sealed object.
    struct Sealing {
        content: UploadStream,
        meter: crate::body::Meter,
        /// `None` when the end is sent.
        sealer: Option<Sealer>,
        buffer: BytesMut,
        chunk: usize,
        /// Bytes that are not sealed yet.
        left: usize,
        over: bool,
        sha256: Arc<Mutex<Option<String>>>,
    }

    impl Sealing {
        async fn next(&mut self) -> std::result::Result<Option<Bytes>, NativeError> {
            let Some(sealer) = &mut self.sealer else { return Ok(None) };
            if !self.over {
                let size = self.left.min(self.chunk);
                while self.buffer.len() < size {
                    match self.content.next().await {
                        Some(Ok(more)) => self.buffer.extend_from_slice(&more),
                        _ => return Err(self.fault()),
                    }
                }
                let plain = self.buffer.split_to(size);
                self.left -= size;
                self.over = self.left == 0;
                return Ok(Some(sealer.record(&plain, self.over).into()));
            }
            // The end is sent only when the content has ended as well, and was as long as declared.
            if self.content.next().await.is_some() {
                return Err(self.fault());
            }
            let Some(digests) = self.meter.digests() else { return Err(self.fault()) };
            *self.sha256.lock().unwrap_or_else(PoisonError::into_inner) = Some(digests.sha256);
            Ok(self.sealer.take().map(|sealer| sealer.finish().into()))
        }

        fn fault(&self) -> NativeError {
            match self.meter.take_fault() {
                Some(Fault::Source(error)) => error,
                _ => Box::new(WrongLength),
            }
        }
    }

    impl Engine {
        pub(crate) fn seals(&self) -> bool {
            self.transforms.is_some()
        }

        /// What an object takes at most at a provider.
        pub(crate) fn upper_bound(&self, size: i64) -> i64 {
            self.transforms.as_ref().map_or(size, |settings| upper_bound(size, settings.chunk))
        }

        /// The body to send for this row, under a data key of its own.
        pub(crate) async fn payload(&self, call: &Call, body: &Body, row: &Transfer) -> Result<Payload> {
            let Some(settings) = &self.transforms else {
                return Ok(Payload::plain(body.clone(), row.size));
            };
            let mut dek = [0; 32];
            getrandom::fill(&mut dek).expect("the operating system has a random source");
            let key = wrap_key(settings, &dek, &row.namespace, &row.generation);
            let key = tokio::time::timeout_at(call.deadline, key).await.map_err(|_| Error::new(Code::Timeout))??;
            let descriptor = Descriptor {
                chunk: settings.chunk,
                chunks: chunk_count(row.size, settings.chunk),
                codec: settings.codec,
                kid: key.kid,
                wdek: key.wdek,
            };
            let sha256: Arc<Mutex<Option<String>>> = Arc::default();
            let (size, chunk, codec) = (row.size as usize, settings.chunk as usize, settings.codec);
            let (reads_once, in_memory) = (body.is_once(), body.is_in_memory());
            let (body, generation, hash) = (body.clone(), row.generation.clone(), sha256.clone());
            let seal = move || {
                let (content, meter) = body.metered(size as u64, false);
                let sealing = Sealing {
                    content,
                    meter,
                    sealer: Some(Sealer::new(&dek, &generation, codec)),
                    buffer: BytesMut::new(),
                    chunk,
                    left: size,
                    over: false,
                    sha256: hash.clone(),
                };
                stream::try_unfold(sealing, |mut sealing| async move {
                    Ok(sealing.next().await?.map(|piece| (piece, sealing)))
                })
            };
            let mut payload = Payload {
                stored_size: upper_bound(row.size, settings.chunk),
                transform: Some(descriptor.text()),
                content_sha256: Some(sha256),
                spooled: false,
                reads_once,
                in_memory,
                body: Body::bytes(Bytes::new()),
            };
            if codec == Codec::None {
                payload.body = Body::factory(payload.stored_size as u64, move || std::future::ready(Ok(seal())));
                return Ok(payload);
            }
            // A PUT has to declare its size, and that is known when everything is compressed.
            let spool = self.spool(settings, seal().boxed());
            let (body, size) =
                tokio::time::timeout_at(call.deadline, spool).await.map_err(|_| Error::new(Code::Timeout))??;
            (payload.body, payload.stored_size, payload.spooled) = (body, size, true);
            Ok(payload)
        }

        /// Writes the sealed object to a file without a name, which is gone when it is closed.
        async fn spool(&self, settings: &Transforms, mut sealed: UploadStream) -> Result<(Body, i64)> {
            let full = |error: std::io::Error| {
                Error::detail(Code::InvalidConfig, "transforms.spoolDir").with_native(Some(error.into()))
            };
            let dir = settings.spool_dir.clone().unwrap_or_else(std::env::temp_dir);
            let mut file = tokio::fs::File::from_std(tempfile::tempfile_in(dir).map_err(full)?);
            let mut size = 0;
            while let Some(piece) = sealed.next().await {
                let piece = piece.map_err(|error| {
                    broken(if error.is::<WrongLength>() { Fault::Length } else { Fault::Source(error) })
                })?;
                size += piece.len() as u64;
                if size > settings.max_spool_bytes {
                    let targets = &self.current().snap.targets;
                    let reasons = targets.iter().filter(|target| target.is_enabled());
                    let reasons = reasons.map(|target| (target.id.clone(), "OBJECT_TOO_LARGE".to_owned())).collect();
                    let hint = "over max_spool_bytes; the codec none needs no temporary file";
                    return Err(Error::detail(Code::NoEligibleProvider, hint).with_reasons(reasons));
                }
                file.write_all(&piece).await.map_err(full)?;
            }
            file.flush().await.map_err(full)?;
            let file = Arc::new(file);
            let body = Body::factory(size, move || {
                let file = file.clone();
                async move {
                    // The handles share one position; the attempts of a write do not overlap.
                    let mut file = file.try_clone().await?;
                    file.rewind().await?;
                    Ok(stream::try_unfold(file, |mut file| async move {
                        let mut piece = BytesMut::with_capacity(256 * 1024);
                        let count = file.read_buf(&mut piece).await?;
                        Ok((count > 0).then(|| (piece.freeze(), file)))
                    }))
                }
            });
            Ok((body, size as i64))
        }
    }
}
