//! The stored form `bwt1`: chunks that are compressed and encrypted one by one (SPEC section 12).

use super::json::canonical;
use crate::error::{Code, Error, Result};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use serde_json::json;
use std::collections::BTreeMap;
use std::ops::Range;

const TAG: i64 = 16;
const NONCE: usize = 12;
const END: &[u8] = b"BWT1END\n";
const TRAILER: i64 = 4 + END.len() as i64;
const FOOTER_INDEX: u64 = u64::MAX;
const STORED: u8 = 0;
const ZSTD: u8 = 1;
const LEVEL: i32 = 3;

/// How the chunks of an object are compressed before they are encrypted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Codec {
    /// Not at all.
    #[default]
    None,
    /// With zstd. The size is known only afterwards, so the encrypted object goes through a
    /// temporary file.
    Zstd,
}

impl Codec {
    /// The name used in the contract.
    pub fn as_str(self) -> &'static str {
        match self {
            Codec::None => "none",
            Codec::Zstd => "zstd",
        }
    }
}

/// Most bytes that are encrypted together.
pub(crate) const LARGEST_CHUNK: i64 = 16 << 20;

pub(crate) fn chunk_count(size: i64, chunk: i64) -> i64 {
    (size / chunk + i64::from(size % chunk > 0)).max(1)
}

fn footer_size(chunks: i64) -> i64 {
    4 * chunks + TAG
}

/// What the sealed object takes at most, and exactly without compression.
pub(crate) fn upper_bound(size: i64, chunk: i64) -> i64 {
    let chunks = chunk_count(size, chunk);
    size + chunks * (1 + TAG) + footer_size(chunks) + TRAILER
}

pub(crate) fn wrap_aad(namespace: &str, generation: &str) -> Vec<u8> {
    format!("bwk1\n{namespace}\n{generation}").into_bytes()
}

/// A key for AES-256-GCM.
struct Cipher(LessSafeKey);

impl Cipher {
    fn new(key: &[u8; 32]) -> Self {
        Cipher(LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key).expect("the key has 32 bytes")))
    }

    fn seal(&self, nonce: [u8; NONCE], mut data: Vec<u8>, aad: &[u8]) -> Vec<u8> {
        self.0
            .seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(aad), &mut data)
            .expect("a chunk is far below the limit of the cipher");
        data
    }

    /// `None` when it does not authenticate.
    fn open(&self, nonce: [u8; NONCE], mut data: Vec<u8>, aad: &[u8]) -> Option<Vec<u8>> {
        let nonce = Nonce::assume_unique_for_key(nonce);
        let length = self.0.open_in_place(nonce, Aad::from(aad), &mut data).ok()?.len();
        data.truncate(length);
        Some(data)
    }
}

fn nonce(index: u64) -> [u8; NONCE] {
    let mut nonce = [0; NONCE];
    nonce[4..].copy_from_slice(&index.to_be_bytes());
    nonce
}

fn record_aad(generation: &str, index: i64, last: bool) -> Vec<u8> {
    format!("bwt1\n{generation}\n{index}\n{}", i32::from(last)).into_bytes()
}

fn footer_aad(generation: &str, chunks: i64) -> Vec<u8> {
    format!("bwt1\n{generation}\nfooter\n{chunks}").into_bytes()
}

/// `nonce || AES-256-GCM(kek, nonce, dek, aad)`, as the built-in key provider wraps a data key.
pub(crate) fn wrap(kek: &[u8; 32], own_nonce: [u8; NONCE], dek: &[u8; 32], aad: &[u8]) -> Vec<u8> {
    let mut out = own_nonce.to_vec();
    out.extend(Cipher::new(kek).seal(own_nonce, dek.to_vec(), aad));
    out
}

pub(crate) fn unwrap(kek: &[u8; 32], wdek: &[u8], aad: &[u8]) -> Option<[u8; 32]> {
    let (own_nonce, sealed) = wdek.split_first_chunk::<NONCE>()?;
    Cipher::new(kek).open(*own_nonce, sealed.to_vec(), aad)?.try_into().ok()
}

/// What `routes.transform` says about a sealed object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Descriptor {
    pub chunk: i64,
    pub chunks: i64,
    pub codec: Codec,
    pub kid: String,
    pub wdek: Vec<u8>,
}

fn damaged(what: &str) -> Error {
    Error::detail(Code::Integrity, what)
}

impl Descriptor {
    pub(crate) fn text(&self) -> String {
        canonical(&json!({
            "chunk": self.chunk.to_string(), "chunks": self.chunks.to_string(), "codec": self.codec.as_str(),
            "enc": "A256GCM", "footer": footer_size(self.chunks).to_string(), "kid": self.kid, "v": "1",
            "wdek": STANDARD.encode(&self.wdek),
        }))
    }

    pub(crate) fn parse(text: &str) -> Result<Self> {
        let unknown = || Error::detail(Code::Unsupported, "a transform that this version does not know");
        let map: BTreeMap<String, String> = serde_json::from_str(text).map_err(|_| unknown())?;
        let get = |name: &str| map.get(name).map(String::as_str).ok_or_else(unknown);
        let number = |name: &str| get(name)?.parse::<i64>().map_err(|_| unknown());
        let codec = match (get("v")?, get("enc")?, get("codec")?) {
            ("1", "A256GCM", "none") => Codec::None,
            ("1", "A256GCM", "zstd") => Codec::Zstd,
            _ => return Err(unknown()),
        };
        let found = Descriptor {
            chunk: number("chunk")?,
            chunks: number("chunks")?,
            codec,
            kid: get("kid")?.to_owned(),
            wdek: STANDARD.decode(get("wdek")?).map_err(|_| Error::new(Code::KeyUnavailable))?,
        };
        let sane = (1..=LARGEST_CHUNK).contains(&found.chunk) && (1..=1 << 40).contains(&found.chunks);
        if !sane || number("footer")? != footer_size(found.chunks) {
            return Err(damaged("the transform contradicts itself"));
        }
        Ok(found)
    }
}

/// Seals the chunks of one object, in their order.
pub(crate) struct Sealer {
    cipher: Cipher,
    generation: String,
    codec: Codec,
    lengths: Vec<u8>,
    index: i64,
}

impl Sealer {
    pub(crate) fn new(dek: &[u8; 32], generation: &str, codec: Codec) -> Self {
        Sealer { cipher: Cipher::new(dek), generation: generation.to_owned(), codec, lengths: Vec::new(), index: 0 }
    }

    /// The record of the next chunk.
    pub(crate) fn record(&mut self, plain: &[u8], last: bool) -> Vec<u8> {
        let packed = match self.codec {
            Codec::None => None,
            Codec::Zstd => zstd::bulk::compress(plain, LEVEL).ok().filter(|packed| packed.len() < plain.len()),
        };
        let (flag, payload) = packed.as_deref().map_or((STORED, plain), |packed| (ZSTD, packed));
        let mut record = Vec::with_capacity(1 + payload.len() + TAG as usize);
        record.push(flag);
        record.extend_from_slice(payload);
        let aad = record_aad(&self.generation, self.index, last);
        let sealed = self.cipher.seal(nonce(self.index as u64), record, &aad);
        self.lengths.extend((sealed.len() as u32).to_be_bytes());
        self.index += 1;
        sealed
    }

    /// The end of the object.
    pub(crate) fn finish(self) -> Vec<u8> {
        let aad = footer_aad(&self.generation, self.index);
        let mut end = self.cipher.seal(nonce(FOOTER_INDEX), self.lengths, &aad);
        end.extend((end.len() as u32).to_be_bytes());
        end.extend_from_slice(END);
        end
    }
}

/// Opens a sealed object: first its footer, then any records. Nothing comes out that did not
/// authenticate. Spans are first byte and byte after the last.
pub(crate) struct Opener {
    cipher: Cipher,
    generation: String,
    descriptor: Descriptor,
    /// `None` when nobody recorded it.
    size: Option<i64>,
    stored_size: i64,
    starts: Vec<i64>,
}

impl Opener {
    pub(crate) fn new(
        dek: &[u8; 32],
        generation: &str,
        descriptor: Descriptor,
        size: Option<i64>,
        stored_size: i64,
    ) -> Result<Self> {
        let chunks = descriptor.chunks;
        if size.is_some_and(|size| chunk_count(size, descriptor.chunk) != chunks) {
            return Err(damaged("the number of chunks does not fit the size"));
        }
        if stored_size < footer_size(chunks) + TRAILER + chunks * (1 + TAG) {
            return Err(damaged("the stored object is too short"));
        }
        Ok(Opener {
            cipher: Cipher::new(dek),
            generation: generation.to_owned(),
            descriptor,
            size,
            stored_size,
            starts: Vec::new(),
        })
    }

    /// The stored bytes that [`Opener::read_footer`] needs.
    pub(crate) fn footer_span(&self) -> Range<i64> {
        self.stored_size - TRAILER - footer_size(self.descriptor.chunks)..self.stored_size
    }

    pub(crate) fn read_footer(&mut self, data: &[u8]) -> Result<()> {
        let chunks = self.descriptor.chunks;
        let length = footer_size(chunks) as usize;
        let end = [&(length as u32).to_be_bytes()[..], END].concat();
        if data.len() != length + end.len() || data[length..] != end {
            return Err(damaged("the end of the stored object is damaged"));
        }
        let aad = footer_aad(&self.generation, chunks);
        let table = self.cipher.open(nonce(FOOTER_INDEX), data[..length].to_vec(), &aad);
        let table = table.ok_or_else(|| damaged("the footer does not authenticate"))?;
        let mut starts = vec![0];
        let mut at = 0_i64;
        for length in table.as_chunks::<4>().0 {
            at += i64::from(u32::from_be_bytes(*length));
            starts.push(at);
        }
        if at != self.footer_span().start {
            return Err(damaged("the record lengths do not add up to the stored size"));
        }
        self.starts = starts;
        Ok(())
    }

    /// The records that cover these bytes of the content.
    pub(crate) fn records_for(&self, span: &Range<i64>) -> Range<i64> {
        let chunk = self.descriptor.chunk;
        span.start / chunk..(span.end - 1).max(span.start) / chunk + 1
    }

    /// Where records are in the stored object. Only after [`Opener::read_footer`].
    pub(crate) fn stored_span(&self, records: &Range<i64>) -> Range<i64> {
        self.starts[records.start as usize]..self.starts[records.end as usize]
    }

    /// First byte of the content that a record holds.
    pub(crate) fn offset(&self, index: i64) -> i64 {
        index * self.descriptor.chunk
    }

    pub(crate) fn open_record(&self, index: i64, data: Vec<u8>) -> Result<Vec<u8>> {
        let chunk = self.descriptor.chunk;
        let last = index == self.descriptor.chunks - 1;
        let aad = record_aad(&self.generation, index, last);
        let record = self.cipher.open(nonce(index as u64), data, &aad);
        let mut record = record.ok_or_else(|| damaged("a record does not authenticate"))?;
        let plain = match record.first() {
            Some(&STORED) => {
                record.remove(0);
                Some(record)
            }
            Some(&ZSTD) if self.descriptor.codec == Codec::Zstd => {
                zstd::bulk::decompress(&record[1..], chunk as usize).ok()
            }
            _ => None,
        };
        let plain = plain.ok_or_else(|| damaged("a record cannot be decoded"))?;
        let length = plain.len() as i64;
        let fits = match (last, self.size) {
            (false, _) => length == chunk,
            (true, Some(size)) => length == size - index * chunk,
            (true, None) => length <= chunk,
        };
        if fits { Ok(plain) } else { Err(damaged("a record has the wrong length")) }
    }
}
