//! The snapshot file: NDJSON with a hash of itself, plain or as one `bwt1` object (EXTENSIONS
//! section 8).

// Moving to another database needs only the lines.
#![cfg_attr(not(feature = "backup"), allow(dead_code))]

use super::audit::Document;
use super::json::{canonical, hex, map_value};
use crate::error::{Code, Error, Result};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::io::{Read, Seek, SeekFrom, Write};

/// In the order of the file. Names without `bucketweave_`.
pub(crate) const TABLES: [&str; 10] =
    ["routes", "versions", "replicas", "transfers", "parts", "jobs", "usage", "cursors", "outbox", "audit"];
/// Cursors about the database itself. They would be wrong in another one.
pub(crate) const LEFT_OUT: [&str; 4] = ["meta:fence", "meta:cutover", "meta:copy", "meta:restored"];
const LONGEST_LINE: usize = 1 << 26;
const PIECE: usize = 1 << 16;

fn line(document: &Value) -> Vec<u8> {
    let mut line = canonical(document).into_bytes();
    line.push(b'\n');
    line
}

pub(crate) fn row_line(table: &str, row: &Document) -> Vec<u8> {
    line(&json!({ "t": table, "r": map_value(row) }))
}

fn damaged(what: &str) -> Error {
    Error::detail(Code::Integrity, format!("snapshot: {what}"))
}

fn io(error: std::io::Error) -> Error {
    Error::argument("snapshot").with_native(Some(error.into()))
}

/// The first line.
#[derive(Clone, Debug, Default)]
pub(crate) struct Header {
    pub created_at: i64,
    pub features: Vec<String>,
    /// `None` for a whole database.
    pub namespace: Option<String>,
}

#[cfg(feature = "transforms")]
mod sealing {
    use crate::domain::transform::{Codec, Descriptor, Sealer};

    pub(crate) const CHUNK: i64 = 1 << 16;

    /// How the file is encrypted.
    pub(crate) struct Encryption {
        pub dek: [u8; 32],
        pub kid: String,
        pub wdek: Vec<u8>,
        pub generation: String,
        pub chunk: i64,
        pub codec: Codec,
    }

    impl Encryption {
        /// `transform` in the header. The number of chunks is not known yet.
        pub(super) fn descriptor(&self) -> serde_json::Value {
            let (kid, wdek) = (self.kid.clone(), self.wdek.clone());
            let whole = Descriptor { chunk: self.chunk, chunks: 1, codec: self.codec, kid, wdek }.text();
            let mut out: serde_json::Value = serde_json::from_str(&whole).expect("a descriptor is JSON");
            if let Some(fields) = out.as_object_mut() {
                fields.remove("chunks");
                fields.remove("footer");
            }
            out
        }
    }

    /// Cuts what is written into records.
    pub(super) struct Seal {
        pub sealer: Sealer,
        pub chunk: usize,
        pub waiting: Vec<u8>,
    }

    impl Seal {
        pub(super) fn push(&mut self, bytes: &[u8]) -> Vec<u8> {
            self.waiting.extend_from_slice(bytes);
            let mut out = Vec::new();
            // The last record is marked, so a full one waits until something follows it.
            while self.waiting.len() > self.chunk {
                let rest = self.waiting.split_off(self.chunk);
                out.extend(self.sealer.record(&self.waiting, false));
                self.waiting = rest;
            }
            out
        }

        pub(super) fn finish(mut self) -> Vec<u8> {
            let mut out = self.sealer.record(&self.waiting, true);
            out.extend(self.sealer.finish());
            out
        }
    }
}
#[cfg(feature = "transforms")]
#[cfg_attr(not(feature = "backup"), allow(unused_imports))]
pub(crate) use sealing::{CHUNK, Encryption};

/// Writes a file. What it holds is complete only after [`Writer::finish`].
pub(crate) struct Writer<W> {
    out: W,
    digest: Sha256,
    rows: u64,
    #[cfg(feature = "transforms")]
    seal: Option<sealing::Seal>,
}

impl<W: Write> Writer<W> {
    pub(crate) fn new(
        mut out: W,
        header: &Header,
        #[cfg(feature = "transforms")] encryption: Option<&Encryption>,
    ) -> Result<Self> {
        let mut first = json!({
            "bwSnapshot": "1", "schemaVersion": "1", "createdAt": header.created_at, "features": header.features,
            "encrypted": false,
        });
        if let Some(namespace) = &header.namespace {
            first["namespace"] = namespace.clone().into();
        }
        #[cfg(feature = "transforms")]
        let seal = encryption.map(|encryption| {
            first["encrypted"] = true.into();
            first["generation"] = encryption.generation.clone().into();
            first["transform"] = encryption.descriptor();
            sealing::Seal {
                sealer: super::transform::Sealer::new(&encryption.dek, &encryption.generation, encryption.codec),
                chunk: encryption.chunk as usize,
                waiting: Vec::new(),
            }
        });
        let first = line(&first);
        out.write_all(&first).map_err(io)?;
        Ok(Writer {
            out,
            digest: Sha256::new_with_prefix(&first),
            rows: 0,
            #[cfg(feature = "transforms")]
            seal,
        })
    }

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        #[cfg(feature = "transforms")]
        if let Some(seal) = &mut self.seal {
            let sealed = seal.push(bytes);
            return self.out.write_all(&sealed).map_err(io);
        }
        self.out.write_all(bytes).map_err(io)
    }

    pub(crate) fn row(&mut self, table: &str, row: &Document) -> Result<()> {
        let line = row_line(table, row);
        self.digest.update(&line);
        self.rows += 1;
        self.write(&line)
    }

    pub(crate) fn finish(mut self) -> Result<W> {
        let hash = hex(&std::mem::take(&mut self.digest).finalize());
        let last = line(&json!({ "end": true, "rows": self.rows.to_string(), "sha256": hash }));
        self.write(&last)?;
        #[cfg(feature = "transforms")]
        if let Some(seal) = self.seal.take() {
            self.out.write_all(&seal.finish()).map_err(io)?;
        }
        self.out.flush().map_err(io)?;
        Ok(self.out)
    }
}

fn parse(line: &[u8]) -> Result<serde_json::Map<String, Value>> {
    let whole = line.strip_suffix(b"\n").and_then(|line| serde_json::from_slice(line).ok());
    whole.ok_or_else(|| damaged("a line is cut off or not JSON"))
}

/// A file to read.
pub(crate) struct Snapshot<F> {
    file: F,
    #[cfg_attr(not(feature = "transforms"), allow(dead_code))]
    size: u64,
    first: Vec<u8>,
    pub header: Header,
    /// The fields of the header that say how the rest is encrypted.
    #[cfg_attr(not(feature = "transforms"), allow(dead_code))]
    sealed: Option<(Value, String)>,
    #[cfg(feature = "transforms")]
    key: Option<[u8; 32]>,
}

impl<F: Read + Seek> Snapshot<F> {
    pub(crate) fn open(mut file: F) -> Result<Self> {
        let size = file.seek(SeekFrom::End(0)).map_err(io)?;
        file.rewind().map_err(io)?;
        let mut first = Vec::new();
        while !first.contains(&b'\n') && first.len() < LONGEST_LINE {
            let mut piece = [0; 4096];
            match file.read(&mut piece).map_err(io)? {
                0 => break,
                count => first.extend_from_slice(&piece[..count]),
            }
        }
        if let Some(end) = first.iter().position(|b| *b == b'\n') {
            first.truncate(end + 1);
        }
        let mut found = parse(&first)?;
        if found.get("bwSnapshot") != Some(&json!("1")) {
            return Err(Error::detail(Code::Unsupported, "not a snapshot, or one of a newer version"));
        }
        if found.get("schemaVersion") != Some(&json!("1")) {
            return Err(Error::detail(Code::Schema, "the snapshot has another schema version"));
        }
        let incomplete = || damaged("the header is incomplete");
        let features = found.get("features").and_then(Value::as_array).ok_or_else(incomplete)?;
        let features = features.iter().map(|name| name.as_str().map(str::to_owned)).collect::<Option<_>>();
        let header = Header {
            created_at: found.get("createdAt").and_then(Value::as_i64).ok_or_else(incomplete)?,
            features: features.ok_or_else(incomplete)?,
            namespace: match found.get("namespace") {
                None => None,
                Some(namespace) => Some(namespace.as_str().ok_or_else(incomplete)?.to_owned()),
            },
        };
        let sealed = match found.get("encrypted").and_then(Value::as_bool).ok_or_else(incomplete)? {
            false => None,
            true => {
                let transform = found.remove("transform").filter(Value::is_object).ok_or_else(incomplete)?;
                let generation = found.get("generation").and_then(Value::as_str).ok_or_else(incomplete)?;
                Some((transform, generation.to_owned()))
            }
        };
        Ok(Snapshot {
            file,
            size,
            first,
            header,
            sealed,
            #[cfg(feature = "transforms")]
            key: None,
        })
    }

    pub(crate) fn is_encrypted(&self) -> bool {
        self.sealed.is_some()
    }

    fn read_at(&mut self, start: u64, length: usize) -> Result<Vec<u8>> {
        self.file.seek(SeekFrom::Start(start)).map_err(io)?;
        let mut data = Vec::new();
        (&mut self.file).take(length as u64).read_to_end(&mut data).map_err(io)?;
        Ok(data)
    }

    /// All rows. The last answer is an error if they are not what was written, so nothing may be
    /// done with a row before all of them came: go through them twice.
    pub(crate) fn rows(&mut self) -> Result<Rows<'_, F>> {
        let source = match self.is_encrypted() {
            false => Source::Plain(self.first.len() as u64),
            #[cfg(feature = "transforms")]
            true => {
                let (opener, chunks) = self.opener()?;
                Source::Sealed(Box::new(opener), 0..chunks)
            }
            #[cfg(not(feature = "transforms"))]
            true => return Err(Error::detail(Code::Unsupported, "feature transforms")),
        };
        let digest = Sha256::new_with_prefix(&self.first);
        Ok(Rows { snapshot: self, source, waiting: Vec::new(), at: 0, digest, count: 0, over: false })
    }
}

#[cfg(feature = "transforms")]
impl<F: Read + Seek> Snapshot<F> {
    const TRAILER: usize = 12;

    /// How the file is encrypted, and its generation, for whoever has the key.
    pub(crate) fn descriptor(&mut self) -> Result<Option<(super::transform::Descriptor, String)>> {
        let Some((transform, generation)) = self.sealed.clone() else { return Ok(None) };
        let start = self.size.saturating_sub(Self::TRAILER as u64);
        let trailer = self.read_at(start, Self::TRAILER)?;
        let cut = || damaged("the end of the file is missing");
        let (length, end) = trailer.split_first_chunk::<4>().ok_or_else(cut)?;
        let footer = i64::from(u32::from_be_bytes(*length));
        if end != b"BWT1END\n" || footer < 20 || footer % 4 != 0 {
            return Err(cut());
        }
        let mut whole = transform;
        whole["chunks"] = ((footer - 16) / 4).to_string().into();
        whole["footer"] = footer.to_string().into();
        let found = super::transform::Descriptor::parse(&whole.to_string());
        Ok(Some((found.map_err(|_| damaged("the header is incomplete"))?, generation)))
    }

    pub(crate) fn unlock(&mut self, key: [u8; 32]) {
        self.key = Some(key);
    }

    fn opener(&mut self) -> Result<(super::transform::Opener, i64)> {
        let no_key = || Error::detail(Code::KeyUnavailable, "the snapshot is encrypted");
        let (Some(key), Some((descriptor, generation))) = (self.key, self.descriptor()?) else {
            return Err(no_key());
        };
        let start = self.first.len() as u64;
        let (chunks, stored) = (descriptor.chunks, self.size.saturating_sub(start));
        let mut opener = super::transform::Opener::new(&key, &generation, descriptor, None, stored as i64)?;
        let span = opener.footer_span();
        let footer = self.read_at(start + span.start as u64, (span.end - span.start) as usize)?;
        opener.read_footer(&footer)?;
        Ok((opener, chunks))
    }
}

enum Source {
    /// The next byte of the file.
    Plain(u64),
    #[cfg(feature = "transforms")]
    Sealed(Box<super::transform::Opener>, std::ops::Range<i64>),
}

pub(crate) struct Rows<'a, F> {
    snapshot: &'a mut Snapshot<F>,
    source: Source,
    /// Text that was read; what is before `at` is done.
    waiting: Vec<u8>,
    at: usize,
    digest: Sha256,
    count: u64,
    over: bool,
}

impl<F: Read + Seek> Rows<'_, F> {
    /// More of the plain text. Empty at its end.
    fn more(&mut self) -> Result<Vec<u8>> {
        match &mut self.source {
            Source::Plain(at) => {
                let piece = self.snapshot.read_at(*at, PIECE)?;
                *at += piece.len() as u64;
                Ok(piece)
            }
            #[cfg(feature = "transforms")]
            Source::Sealed(opener, records) => {
                let Some(index) = records.next() else { return Ok(Vec::new()) };
                let span = opener.stored_span(&(index..index + 1));
                let start = self.snapshot.first.len() as u64 + span.start as u64;
                let record = self.snapshot.read_at(start, (span.end - span.start) as usize)?;
                opener.open_record(index, record)
            }
        }
    }

    /// The next line with its end, or what is left without one. Empty at the end.
    fn line(&mut self) -> Result<Vec<u8>> {
        let mut searched = self.at;
        loop {
            if let Some(end) = self.waiting[searched..].iter().position(|b| *b == b'\n') {
                let end = searched + end + 1;
                let line = self.waiting[self.at..end].to_vec();
                self.at = end;
                return Ok(line);
            }
            self.waiting.drain(..self.at);
            self.at = 0;
            searched = self.waiting.len();
            if searched > LONGEST_LINE {
                return Err(damaged("a line is too long"));
            }
            let more = self.more()?;
            if more.is_empty() {
                return Ok(std::mem::take(&mut self.waiting));
            }
            self.waiting.extend(more);
        }
    }

    pub(crate) fn next(&mut self) -> Result<Option<(&'static str, Document)>> {
        if self.over {
            return Ok(None);
        }
        let line = self.line()?;
        if line.is_empty() {
            return Err(damaged("the last line is missing"));
        }
        let mut found = parse(&line)?;
        if found.get("end") == Some(&Value::Bool(true)) {
            self.over = true;
            let hash = hex(&std::mem::take(&mut self.digest).finalize());
            if found.get("rows") != Some(&self.count.to_string().into()) || found.get("sha256") != Some(&hash.into()) {
                return Err(damaged("the hash differs"));
            }
            if !self.line()?.is_empty() {
                return Err(damaged("something follows the last line"));
            }
            return Ok(None);
        }
        let table = found.get("t").and_then(Value::as_str);
        let table = table.and_then(|name| TABLES.iter().find(|known| **known == name));
        let row = found.remove("r").and_then(|row| serde_json::from_value::<Document>(row).ok());
        let (Some(table), Some(row)) = (table, row) else {
            return Err(damaged("a line is not a row of a known table"));
        };
        self.digest.update(&line);
        self.count += 1;
        Ok(Some((table, row)))
    }
}
