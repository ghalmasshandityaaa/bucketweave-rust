//! Byte ranges of a read (SPEC section 10).

use super::limits::MOST_BYTES;
use crate::error::{Code, Error, Result};

/// Part of an object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ByteRange {
    /// From `start` to `end`, both included.
    Inclusive(u64, u64),
    /// From `start` to the end of the object.
    From(u64),
    /// The last bytes.
    Suffix(u64),
}

impl ByteRange {
    /// Refuses a bound that no object can have, before the catalog is asked.
    pub(crate) fn check(self) -> Result<Self> {
        let bounds = match self {
            ByteRange::Inclusive(start, end) => [start, end],
            ByteRange::From(at) | ByteRange::Suffix(at) => [at, 0],
        };
        if bounds.iter().any(|at| *at > MOST_BYTES) { Err(Error::argument("range")) } else { Ok(self) }
    }

    /// First and last byte within an object of `size` bytes.
    pub(crate) fn resolve(self, size: u64) -> Result<(u64, u64)> {
        let last = size.checked_sub(1).ok_or_else(|| Error::new(Code::InvalidRange))?;
        let (start, end) = match self {
            ByteRange::Inclusive(start, end) => (start, end.min(last)),
            ByteRange::From(start) => (start, last),
            ByteRange::Suffix(0) => return Err(Error::new(Code::InvalidRange)),
            ByteRange::Suffix(count) => (size.saturating_sub(count), last),
        };
        if start > end {
            return Err(Error::new(Code::InvalidRange));
        }
        Ok((start, end))
    }
}
