//! A directory as a store, for tests, small installations and mounted disks.
//!
//! Files appear complete or not at all. Every step into a directory is made from the open one above
//! it without following symbolic links, so a link that somebody puts below the root cannot lead
//! outside.

use crate::domain::config::Target;
use crate::domain::failure::{Answer, Class};
use crate::domain::json::sha256_hex;
use crate::error::NativeError;
use crate::ports::{
    Answered, Backend, Copied, Copier, CopyObject, Deleter, Inspector, Listed, ListedPage, Lister, ObjectHead, Opened,
    ProviderError, PutObject, Reader, Stored, UploadStream, Writer,
};
use bytes::BytesMut;
use futures_util::stream::{self, StreamExt};
use rustix::fs::{AtFlags, Mode, OFlags, fsync, linkat, mkdirat, open, openat, statat, unlinkat};
use rustix::io::Errno;
use std::fs::{File, Metadata};
use std::io::{self, Seek, SeekFrom};
use std::os::fd::OwnedFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TEMPORARY: &str = ".bw-tmp-";
const CHUNK: usize = 256 * 1024;

#[derive(Clone)]
struct Folder {
    root: Arc<PathBuf>,
}

/// Makes the backend of a target. Nothing is touched.
pub(crate) fn backend(target: &Target, _: Duration) -> Result<Backend, NativeError> {
    let root = target.endpoint.strip_prefix("file://").ok_or("the endpoint is no directory")?;
    let folder = Arc::new(Folder { root: Arc::new(root.into()) });
    Ok(Backend {
        writer: Some(folder.clone()),
        reader: Some(folder.clone()),
        inspector: Some(folder.clone()),
        deleter: Some(folder.clone()),
        copier: Some(folder.clone()),
        lister: Some(folder),
        ..Backend::default()
    })
}

fn failure(error: io::Error) -> ProviderError {
    let answered = |status| ProviderError::from_answer(&Answer { status, bytes_sent: true, ..Answer::default() });
    let failure = match Errno::from_io_error(&error) {
        Some(Errno::NOENT | Errno::NOTDIR) => ProviderError::new(Class::Missing),
        Some(Errno::EXIST) => answered(412),
        Some(Errno::LOOP) => answered(400),
        Some(Errno::NOSPC | Errno::DQUOT) => ProviderError::new(Class::Quota),
        Some(Errno::ACCESS | Errno::PERM | Errno::ROFS) => ProviderError::new(Class::Auth),
        _ => ProviderError::new(Class::Transient),
    };
    failure.native(error)
}

fn errno(error: Errno) -> ProviderError {
    failure(error.into())
}

fn is_key(key: &str) -> bool {
    key.bytes().all(|b| b.is_ascii_alphanumeric() || b"._/-".contains(&b))
        && key.split('/').all(|segment| !matches!(segment, "" | "." | ".."))
}

/// Files are never written again, so what the file system says of one identifies its content.
fn etag(file: &Metadata) -> String {
    let time = i128::from(file.mtime()) * 1_000_000_000 + i128::from(file.mtime_nsec());
    format!("\"{:x}-{time:x}-{:x}\"", file.ino(), file.len())
}

const FOLDER: OFlags = OFlags::RDONLY.union(OFlags::DIRECTORY).union(OFlags::CLOEXEC);

/// Runs file system calls where they may block.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ProviderError> + Send + 'static,
) -> Result<T, ProviderError> {
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result,
        Err(error) => Err(ProviderError::new(Class::Transient).native(error)),
    }
}

/// Named after its key, so that deleting the key also removes what a killed process left.
fn temporary(key: &str) -> String {
    format!("{TEMPORARY}{}", sha256_hex(key))
}

/// A killed process leaves its file. No write takes that long without writing anything.
const LEFT_AFTER: Duration = Duration::from_secs(3600);

/// Whether the root of a target is not there. Its disk may not be mounted.
pub(crate) async fn is_missing(target: &Target) -> bool {
    let Some(root) = target.endpoint.strip_prefix("file://").map(PathBuf::from) else { return false };
    let found = tokio::fs::metadata(root).await;
    found.is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
}

/// Makes the root of a target. The caller knows that nothing was stored there before.
pub(crate) async fn make_root(target: &Target) {
    let Some(root) = target.endpoint.strip_prefix("file://").map(PathBuf::from) else { return };
    // When it fails, so does the write that needs it, and that tells why.
    let _ = blocking(move || {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700).create(root).map_err(failure)
    })
    .await;
}

/// A file that is not finished. Dropping it removes the name, unless that is of another file now.
struct Unfinished {
    root: OwnedFd,
    name: String,
    ino: u64,
}

impl Unfinished {
    fn is_named(&self) -> Result<bool, Errno> {
        Ok(statat(&self.root, &self.name, AtFlags::SYMLINK_NOFOLLOW)?.st_ino == self.ino)
    }
}

impl Drop for Unfinished {
    fn drop(&mut self) {
        if self.is_named().unwrap_or(false) {
            let _ = unlinkat(&self.root, &self.name, AtFlags::empty());
        }
    }
}

/// Makes the file that a key is written to first.
fn begin(root: OwnedFd, name: String) -> Result<(Unfinished, File), ProviderError> {
    let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let make = || openat(&root, &name, flags, Mode::RUSR | Mode::WUSR);
    let file = match make() {
        Err(Errno::EXIST) => {
            let left = statat(&root, &name, AtFlags::SYMLINK_NOFOLLOW).map_err(errno)?;
            let limit = SystemTime::now().checked_sub(LEFT_AFTER).and_then(|at| at.duration_since(UNIX_EPOCH).ok());
            if limit.is_none_or(|limit| left.st_mtime >= limit.as_secs() as i64) {
                // Somebody else may be writing this key.
                return Err(ProviderError::new(Class::Connect).native(io::Error::from(Errno::EXIST)));
            }
            unlinkat(&root, &name, AtFlags::empty()).map_err(errno)?;
            make()
        }
        made => made,
    };
    let file = File::from(file.map_err(errno)?);
    let ino = file.metadata().map_err(failure)?.ino();
    Ok((Unfinished { root, name, ino }, file))
}

impl Folder {
    /// The open directory of a key, and the name in it.
    fn step_into(&self, key: &str, make: bool) -> Result<(OwnedFd, String), ProviderError> {
        if !is_key(key) {
            return Err(ProviderError::new(Class::Invalid));
        }
        let mut names: Vec<&str> = key.split('/').collect();
        let name = names.pop().unwrap_or_default().to_owned();
        let mut at = self.open_root()?;
        for folder in names {
            if make {
                match mkdirat(&at, folder, Mode::RWXU) {
                    Ok(()) => fsync(&at).map_err(errno)?,
                    Err(Errno::EXIST) => {}
                    Err(error) => return Err(errno(error)),
                }
            }
            at = openat(&at, folder, FOLDER | OFlags::NOFOLLOW, Mode::empty()).map_err(errno)?;
        }
        Ok((at, name))
    }

    fn open_root(&self) -> Result<OwnedFd, ProviderError> {
        open(self.root.as_path(), FOLDER, Mode::empty()).map_err(|error| match error {
            // A disk that is not mounted. It says nothing about the files.
            Errno::NOENT | Errno::NOTDIR => ProviderError::new(Class::Connect).native(io::Error::from(error)),
            error => errno(error),
        })
    }

    fn open_file(&self, key: &str) -> Result<(File, Metadata), ProviderError> {
        let (folder, name) = self.step_into(key, false)?;
        let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
        let file = File::from(openat(&folder, name, flags, Mode::empty()).map_err(errno)?);
        let found = file.metadata().map_err(failure)?;
        if found.is_file() { Ok((file, found)) } else { Err(ProviderError::new(Class::Missing)) }
    }

    async fn write(&self, key: String, size: u64, mut body: UploadStream) -> Result<Stored, ProviderError> {
        let (folder, name) = (self.clone(), temporary(&key));
        let (unfinished, file) = blocking(move || begin(folder.open_root()?, name)).await?;
        let mut file = tokio::fs::File::from_std(file);
        let mut left = size;
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|error| ProviderError::new(Class::Transient).native(error))?;
            left = left.checked_sub(chunk.len() as u64).ok_or_else(|| ProviderError::new(Class::Integrity))?;
            file.write_all(&chunk).await.map_err(failure)?;
        }
        if left > 0 {
            return Err(ProviderError::new(Class::Integrity));
        }
        file.flush().await.map_err(failure)?;
        let file = file.into_std().await;
        let folder = self.clone();
        blocking(move || {
            file.sync_all().map_err(failure)?;
            let written = file.metadata().map_err(failure)?;
            let etag = etag(&written);
            let (place, name) = folder.step_into(&key, true)?;
            // The key may have been deleted meanwhile, and the name be that of another file now.
            if !unfinished.is_named().map_err(errno)? {
                return Err(failure(Errno::EXIST.into()));
            }
            // Unlike a rename, a link fails when the name is taken.
            linkat(&unfinished.root, &unfinished.name, &place, name, AtFlags::empty()).map_err(errno)?;
            drop(unfinished);
            fsync(&place).map_err(errno)?;
            Ok(Stored { etag: Some(etag), version: None })
        })
        .await
    }

    /// Keys below `at` that are regular files with a name this adapter could have given.
    fn collect(&self, at: &Path, below: &str, prefix: &str, after: &str, out: &mut Vec<String>) -> io::Result<()> {
        for entry in std::fs::read_dir(at)? {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else { continue };
            let key = format!("{below}{name}");
            // The type of the entry itself, not of what a link leads to.
            let kind = entry.file_type()?;
            if kind.is_dir() {
                let folder = format!("{key}/");
                if folder.starts_with(prefix) || prefix.starts_with(&folder) {
                    self.collect(&entry.path(), &folder, prefix, after, out)?;
                }
            } else if kind.is_file()
                && key.starts_with(prefix)
                && key.as_str() > after
                && !name.starts_with(TEMPORARY)
                && is_key(&key)
            {
                out.push(key);
            }
        }
        Ok(())
    }
}

/// The next `left` bytes of a file.
fn read(file: File, left: u64) -> stream::BoxStream<'static, io::Result<bytes::Bytes>> {
    let state = Some((tokio::fs::File::from_std(file), left));
    stream::unfold(state, |state| async move {
        let (mut file, left) = state.filter(|(_, left)| *left > 0)?;
        let wanted = usize::try_from(left).unwrap_or(CHUNK).min(CHUNK);
        let mut chunk = BytesMut::with_capacity(wanted);
        match (&mut file).take(wanted as u64).read_buf(&mut chunk).await {
            Ok(0) => None,
            Ok(count) => Some((Ok(chunk.freeze()), Some((file, left - count as u64)))),
            Err(error) => Some((Err(error), None)),
        }
    })
    .boxed()
}

impl Writer for Folder {
    fn put(&self, object: PutObject) -> Answered<'_, Stored> {
        Box::pin(self.write(object.key, object.size, object.body))
    }
}

impl Reader for Folder {
    fn get<'a>(&'a self, key: &'a str, _: Option<&'a str>, range: Option<(u64, u64)>) -> Answered<'a, Opened> {
        Box::pin(async move {
            let (folder, key) = (self.clone(), key.to_owned());
            let (file, size, total, etag) = blocking(move || {
                let (mut file, found) = folder.open_file(&key)?;
                let (first, end) = range.map_or((0, found.len()), |(first, last)| (first, found.len().min(last + 1)));
                file.seek(SeekFrom::Start(first)).map_err(failure)?;
                Ok((file, end.saturating_sub(first), found.len(), etag(&found)))
            })
            .await?;
            let (total, etag) = (Some(total), Some(etag));
            Ok(Opened { size, total, etag, body: read(file, size).map(|chunk| chunk.map_err(failure)).boxed() })
        })
    }
}

impl Inspector for Folder {
    fn head<'a>(&'a self, key: &'a str, _: Option<&'a str>) -> Answered<'a, Option<ObjectHead>> {
        Box::pin(async move {
            let (folder, key) = (self.clone(), key.to_owned());
            match blocking(move || folder.open_file(&key)).await {
                Ok((_, found)) => {
                    Ok(Some(ObjectHead { size: found.len(), etag: Some(etag(&found)), ..ObjectHead::default() }))
                }
                Err(error) if error.class() == Class::Missing => Ok(None),
                Err(error) => Err(error),
            }
        })
    }
}

impl Deleter for Folder {
    fn delete<'a>(&'a self, key: &'a str, _: Option<&'a str>) -> Answered<'a, ()> {
        Box::pin(async move {
            let (folder, key) = (self.clone(), key.to_owned());
            let deleted = blocking(move || {
                match unlinkat(&folder.open_root()?, temporary(&key), AtFlags::empty()) {
                    Ok(()) | Err(Errno::NOENT) => {}
                    Err(error) => return Err(errno(error)),
                }
                let (place, name) = folder.step_into(&key, false)?;
                unlinkat(&place, name, AtFlags::empty()).map_err(errno)?;
                fsync(&place).map_err(errno)
            });
            match deleted.await {
                Err(error) if error.class() != Class::Missing => Err(error),
                _ => Ok(()),
            }
        })
    }

    fn versions<'a>(&'a self, _: &'a str) -> Answered<'a, Vec<String>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

impl Copier for Folder {
    fn copy(&self, copy: CopyObject) -> Answered<'_, Copied> {
        Box::pin(async move {
            let folder = self.clone();
            let (file, size) = match blocking(move || folder.open_file(&copy.from)).await {
                Ok((file, found)) if etag(&found) == copy.if_match => (file, found.len()),
                Ok(_) => return Ok(Copied::SourceChanged),
                Err(error) if error.class() == Class::Missing => return Ok(Copied::SourceChanged),
                Err(error) => return Err(error),
            };
            let body = read(file, size).map(|chunk| chunk.map_err(NativeError::from)).boxed();
            Ok(Copied::Done(self.write(copy.to, size, body).await?))
        })
    }
}

impl Lister for Folder {
    // shortcut: every page walks the tree below the prefix again, fine up to some 100000 files.
    fn list<'a>(&'a self, prefix: &'a str, after: &'a str, limit: u32) -> Answered<'a, ListedPage> {
        Box::pin(async move {
            let (folder, prefix, after) = (self.clone(), prefix.to_owned(), after.to_owned());
            blocking(move || {
                folder.open_root()?;
                let mut found = Vec::new();
                match folder.collect(&folder.root, "", &prefix, &after, &mut found) {
                    Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(failure(error)),
                    _ => found.sort_unstable(),
                }
                let more = found.len() > limit as usize;
                found.truncate(limit as usize);
                let mut items = Vec::with_capacity(found.len());
                for key in found {
                    match folder.open_file(&key) {
                        Ok((_, file)) => items.push(Listed { key, size: file.len(), etag: Some(etag(&file)) }),
                        Err(error) if error.class() == Class::Missing => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok(ListedPage { items, more })
            })
            .await
        })
    }
}
