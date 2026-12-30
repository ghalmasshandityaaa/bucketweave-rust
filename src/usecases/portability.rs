//! Objects out of a namespace, into one, and from one to the other.

use super::admission::{Draft, Wish, check_key};
use super::imports::{ends_everything, is_away};
use super::jobs::{Bounds, Handler, JobInfo, KeyResult, NewJob, Step, Turn};
use super::journal::Entry;
use super::put::Way;
use super::read::{Download, GetOptions, ObjectInfo};
use crate::body::Body;
use crate::catalog::{Position, Route, Version};
use crate::client::Client;
use crate::domain::jobs::JobKey;
use crate::domain::json::canonical;
use crate::domain::limits::Mode;
use crate::domain::names::{is_id, is_identifier};
use crate::domain::state::{Kind, text};
use crate::engine::{Access, Call, Engine};
use crate::error::{Code, Error, NativeError, Result};
use bytes::Bytes;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

const PAGE: usize = 100;
/// Metadata of a copy: namespace and generation it was made from.
const ORIGIN: &str = "bw-origin";

fn number<'de, D: Deserializer<'de>, T: std::str::FromStr>(from: D) -> std::result::Result<T, D::Error> {
    String::deserialize(from)?.parse().map_err(|_| serde::de::Error::custom("not a number"))
}

/// One line of the manifest of an export.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExportedObject {
    /// Logical key.
    pub key: String,
    /// Generation.
    pub generation: String,
    /// Route revision.
    #[serde(serialize_with = "text", deserialize_with = "number")]
    pub revision: i64,
    /// Length in bytes.
    #[serde(serialize_with = "text", deserialize_with = "number")]
    pub size: u64,
    /// SHA-256 of the content, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Content type.
    pub content_type: String,
    /// User metadata.
    pub metadata: BTreeMap<String, String>,
    /// Tags.
    pub tags: BTreeMap<String, String>,
    /// First publication, ms since the epoch.
    pub created_at: i64,
}

impl From<ObjectInfo> for ExportedObject {
    fn from(info: ObjectInfo) -> Self {
        ExportedObject {
            key: info.key,
            generation: info.generation,
            revision: info.revision,
            size: info.size,
            sha256: info.sha256,
            content_type: info.content_type,
            metadata: info.metadata,
            tags: info.tags,
            created_at: info.created_at,
        }
    }
}

/// Where an export goes.
pub trait ExportSink: Send {
    /// Stores one object. The content has to be read to its end, where it is checked.
    fn store<'a>(
        &'a mut self,
        object: &'a ExportedObject,
        body: &'a mut Download,
    ) -> BoxFuture<'a, std::result::Result<(), NativeError>>;
}

/// Which objects to export.
#[derive(Clone, Debug, Default)]
pub struct ExportOptions {
    /// Beginning of the keys.
    pub prefix: String,
    /// `next` of the report before.
    pub after: Option<String>,
    /// Stops after this many objects.
    pub max_objects: Option<u64>,
}

/// Result of an export.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ExportReport {
    /// Objects that went to the sink.
    pub objects: u64,
    /// Their bytes.
    #[serde(serialize_with = "text")]
    pub bytes: u64,
    /// Where to go on. `None` when nothing is left.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// Result of an import.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ImportReport {
    /// Objects written.
    pub imported: u64,
    /// Objects that were there already, with the same content and metadata.
    pub unchanged: u64,
    /// Objects that could not be written.
    pub failed: Vec<KeyResult>,
}

/// What a sync does with an object that the target has changed itself.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SyncConflict {
    /// Leaves it as it is.
    #[default]
    Skip,
    /// Ends with `CONFLICT`. The next call meets the object again.
    Fail,
}

/// Options of [`Portability::sync_one_way`].
#[derive(Clone, Debug)]
pub struct SyncOptions {
    /// Name of the sync: it goes on where the last call of this name stopped.
    pub name: String,
    /// What wins.
    pub conflict: SyncConflict,
    /// Objects per call. Default 100.
    pub max_objects: u32,
    /// Begins no new copy after this many bytes.
    pub max_bytes: Option<u64>,
}

impl Default for SyncOptions {
    fn default() -> Self {
        SyncOptions { name: "sync".to_owned(), conflict: SyncConflict::Skip, max_objects: 100, max_bytes: None }
    }
}

/// Result of a call of [`Portability::sync_one_way`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct SyncReport {
    /// The job. Its state is `done` when the source was gone through once.
    pub job: JobInfo,
    /// What was copied, skipped or failed. An object that is the same is not in it.
    pub results: Vec<KeyResult>,
}

/// An error of our own that passed through the code of the application, or a new one.
fn sink_error(error: NativeError) -> Error {
    match error.downcast::<Error>() {
        Ok(own) => *own,
        Err(error) => Error::argument("sink").with_native(Some(error)),
    }
}

fn texts(text: &str) -> Result<BTreeMap<String, String>> {
    serde_json::from_str(text).map_err(|_| Error::new(Code::CatalogUnavailable))
}

/// Objects out of a namespace and into it.
pub struct Portability<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

fn exported<'a>() -> Entry<'a> {
    Entry { action: Some("export"), ..Entry::default() }
}

impl Portability<'_> {
    /// Gives the current objects to the sink, in the order of their keys.
    ///
    /// The authorizer is asked for `export` with the `prefix` and without a key: an allowance covers
    /// everything below it. Each object is as it was at some moment of the export. It is not one moment for all of them.
    pub async fn export_objects(&self, sink: &mut dyn ExportSink, options: ExportOptions) -> Result<ExportReport> {
        if !options.prefix.is_empty() {
            check_key(&options.prefix).map_err(|_| Error::argument("prefix"))?;
        }
        let engine = self.engine;
        let call = engine.begin(self.access)?;
        engine.authorize_with(&call, "export", None, Some(&options.prefix)).await?;
        let mut report = ExportReport { objects: 0, bytes: 0, next: options.after };
        loop {
            let from = Position { prefix: &options.prefix, after: report.next.as_deref() };
            let mut routes = engine.db.live_routes(call.namespace(), from.prefix, from.after, PAGE).await?;
            routes.retain(|route| route.key.starts_with(from.prefix));
            if routes.is_empty() {
                report.next = None;
                engine.audit_after(&call, exported).await?;
                return Ok(report);
            }
            for route in routes {
                if call.is_over() || options.max_objects.is_some_and(|max| report.objects >= max) {
                    // Nothing before the first one.
                    report.next.get_or_insert_default();
                    engine.audit_after(&call, exported).await?;
                    return Ok(report);
                }
                match engine.current_object(&engine.renewed(&call), &route.key, &GetOptions::default()).await {
                    Ok(mut object) => {
                        let entry = ExportedObject::from(object.info);
                        sink.store(&entry, &mut object.body).await.map_err(sink_error)?;
                        if object.body.next().await.transpose()?.is_some() {
                            return Err(Error::detail(Code::InvalidArgument, "the sink did not read all of an object"));
                        }
                        report.objects += 1;
                        report.bytes += entry.size;
                    }
                    // Deleted meanwhile.
                    Err(error) if error.code() == Code::NotFound => {}
                    Err(error) => return Err(error),
                }
                report.next = Some(route.key);
            }
        }
    }

    /// Writes exported objects into this namespace: each manifest line with its content. A key that
    /// exists is not replaced.
    pub async fn import_objects(
        &self,
        items: impl IntoIterator<Item = (ExportedObject, Body)>,
    ) -> Result<ImportReport> {
        let engine = self.engine;
        let mut call = engine.begin(self.access)?;
        call.origin = Some("import");
        let mut report = ImportReport::default();
        for (entry, body) in items {
            let call = engine.renewed(&call);
            let key = entry.key.clone();
            match self.import_one(&call, entry, body).await {
                Ok(true) => report.imported += 1,
                Ok(false) => report.unchanged += 1,
                Err(error) if is_away(&error) => return Err(error),
                Err(error) => {
                    let code = Some(error.into_source().code().as_str());
                    report.failed.push(KeyResult { key, target: None, outcome: "failed", code });
                }
            }
        }
        Ok(report)
    }

    /// `false` when it is there already.
    async fn import_one(&self, call: &Call, entry: ExportedObject, body: Body) -> Result<bool> {
        let engine = self.engine;
        check_key(&entry.key)?;
        engine.authorize(call, "write", Some(&entry.key)).await?;
        let there = engine.db.read_route(call.namespace(), &entry.key).await?;
        if let (Some(route), Some(_)) = (there.filter(|route| route.live), &entry.sha256)
            && (route.size as u64, &route.sha256, &route.content_type)
                == (entry.size, &entry.sha256, &entry.content_type)
            && (texts(&route.metadata)?, texts(&route.tags)?) == (entry.metadata.clone(), entry.tags.clone())
        {
            return Ok(false);
        }
        let wish = Wish {
            key: entry.key,
            size: entry.size,
            content_type: Some(entry.content_type),
            metadata: entry.metadata,
            tags: entry.tags,
            sha256: entry.sha256,
            if_absent: true,
            ..Wish::default()
        };
        let draft = Draft::new(Kind::Put, Mode::Stream, wish)?;
        engine.write(call, draft, Way::Body(&body), None).await?;
        Ok(true)
    }

    /// Copies what is new in another namespace into this one. Nothing is ever deleted here.
    ///
    /// Both clients ask their own authorizer, this one for `maintain` and `write` and the source for
    /// `export`, with the empty `prefix`: an allowance covers every object. An object that came from this namespace does not
    /// come back.
    pub async fn sync_one_way(&self, source: &Client, options: SyncOptions) -> Result<SyncReport> {
        if !is_identifier(&options.name) {
            return Err(Error::argument("name"));
        }
        let engine = self.engine;
        let call = engine.begin(self.access)?;
        let (from, reader) = source.parts();
        let reading = from.begin(reader)?;
        if Arc::ptr_eq(engine, from) {
            return Err(Error::detail(Code::InvalidArgument, "source: is the same namespace"));
        }
        for action in ["maintain", "write"] {
            engine.authorize_with(&call, action, None, Some("")).await?;
        }
        from.authorize_with(&reading, "export", None, Some("")).await?;
        let conflict = if options.conflict == SyncConflict::Skip { "skip" } else { "fail" };
        let params = json!({ "conflict": conflict, "name": options.name, "source": reading.namespace() });
        let job = engine.start_equal(&call, &NewJob::new(JobKey::Sync(&options.name), params)).await?;
        let bounds = Bounds {
            items: options.max_objects.into(),
            bytes: options.max_bytes.map(|max| i64::try_from(max).unwrap_or(i64::MAX)),
            until: call.deadline,
        };
        let step = SyncStep { source: from, reader, conflict: options.conflict };
        let turn = engine.run_job(&call, &job, &step, &bounds).await?;
        Ok(SyncReport { job: JobInfo::new(turn.job, engine.now()), results: turn.results })
    }
}

struct SyncStep<'a> {
    source: &'a Arc<Engine>,
    reader: &'a Option<Arc<Access>>,
    conflict: SyncConflict,
}

enum Compared {
    /// With the revision that may be replaced.
    Copy(Option<i64>),
    Same,
    Conflict,
}

async fn compare(engine: &Engine, namespace: &str, source: &str, route: &Route) -> Result<Compared> {
    let origin = |metadata: &str| Ok::<_, Error>(texts(metadata)?.remove(ORIGIN).unwrap_or_default());
    if origin(&route.metadata)?.split(':').next() == Some(namespace) {
        // It came from here.
        return Ok(Compared::Same);
    }
    let Some(there) = engine.db.read_route(namespace, &route.key).await?.filter(|there| there.live) else {
        return Ok(Compared::Copy(None));
    };
    Ok(match origin(&there.metadata)?.split_once(':') {
        Some((from, generation)) if from == source => match generation == route.generation {
            true => Compared::Same,
            false => Compared::Copy(Some(there.revision)),
        },
        _ => Compared::Conflict,
    })
}

impl SyncStep<'_> {
    async fn copy(&self, turn: &Turn, engine: &Arc<Engine>, route: Route, revision: Option<i64>) -> Result<i64> {
        let call = engine.renewed(&turn.call);
        let reading = self.source.begin(self.reader)?;
        let mut metadata = texts(&route.metadata)?;
        metadata.insert(ORIGIN.to_owned(), format!("{}:{}", reading.namespace(), route.generation));
        let wish = Wish {
            key: route.key.clone(),
            size: route.size as u64,
            content_type: Some(route.content_type.clone()),
            metadata,
            tags: texts(&route.tags)?,
            sha256: route.sha256.clone(),
            if_absent: revision.is_none(),
            if_revision: revision,
            ..Wish::default()
        };
        let draft = Draft::new(Kind::Copy, Mode::StreamedCopy, wish)?;
        let (source, size) = (self.source.clone(), route.size);
        let route = Arc::new(route);
        let body = Body::factory(size as u64, move || {
            let (source, reading, route) = (source.clone(), reading.clone(), route.clone());
            async move {
                let holder = Version::of(&route);
                let object = source.object(&reading, holder, Some(route.copies), None).await?;
                Ok(object.body.map(|chunk: Result<Bytes>| chunk.map_err(NativeError::from)))
            }
        });
        engine.write(&call, draft, Way::Body(&body), None).await?;
        Ok(size)
    }
}

impl Handler for SyncStep<'_> {
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            let reading = self.source.begin(self.reader)?;
            let after = turn.job.position.clone();
            let routes = self.source.db.live_routes(reading.namespace(), "", after.as_deref(), PAGE).await?;
            let mut step = Step { finished: routes.len() < PAGE, ..Step::default() };
            for route in routes {
                let key = route.key.clone();
                let result = |outcome, code| KeyResult { key: key.clone(), target: None, outcome, code };
                match compare(engine, turn.call.namespace(), reading.namespace(), &route).await? {
                    Compared::Same => {}
                    Compared::Conflict if self.conflict == SyncConflict::Fail => {
                        if step.skipped > 0 {
                            // Keeps what was passed, and meets this key again in the next step.
                            step.finished = false;
                            return Ok(step);
                        }
                        return Err(Error::detail(Code::Conflict, "the target has a change of its own"));
                    }
                    Compared::Conflict => turn.results.push(result("skipped", Some(Code::Conflict.as_str()))),
                    Compared::Copy(revision) => {
                        let copied = self.copy(turn, engine, route, revision).await;
                        step.finished = false;
                        step.position = Some(key.clone());
                        match copied {
                            Ok(bytes) => {
                                (step.done, step.bytes) = (1, bytes);
                                turn.results.push(result("copied", None));
                            }
                            Err(error) if ends_everything(&error) => return Err(error),
                            Err(error) => {
                                step.failed = 1;
                                turn.results.push(result("failed", Some(error.into_source().code().as_str())));
                            }
                        }
                        return Ok(step);
                    }
                }
                step.position = Some(key);
                step.skipped += 1;
                if step.skipped >= turn.items {
                    step.finished = false;
                    break;
                }
            }
            Ok(step)
        })
    }
}

/// A directory as the sink of an export and the source of an import: `manifest.ndjson` and one file
/// per object.
#[derive(Clone, Debug)]
pub struct ExportFolder {
    path: PathBuf,
}

impl ExportFolder {
    /// The directory is made when the first object comes.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        ExportFolder { path: path.into() }
    }

    async fn write(&self, object: &ExportedObject, body: &mut Download) -> std::result::Result<(), NativeError> {
        let folder = self.path.join("objects");
        tokio::fs::create_dir_all(&folder).await?;
        let name = folder.join(&object.generation);
        let temporary = name.with_extension("part");
        let mut file = tokio::fs::File::create(&temporary).await?;
        while let Some(chunk) = body.next().await {
            file.write_all(&chunk?).await?;
        }
        file.sync_all().await?;
        tokio::fs::rename(&temporary, &name).await?;
        // The line comes after the bytes, so what the manifest names is there.
        let mut manifest =
            std::fs::OpenOptions::new().create(true).append(true).open(self.path.join("manifest.ndjson"))?;
        manifest.write_all((canonical(&serde_json::to_value(object)?) + "\n").as_bytes())?;
        Ok(())
    }

    /// What was exported, for [`Portability::import_objects`].
    pub fn items(&self) -> std::io::Result<Vec<(ExportedObject, Body)>> {
        let manifest = std::fs::File::open(self.path.join("manifest.ndjson"))?;
        let mut latest = BTreeMap::new();
        for line in std::io::BufReader::new(manifest).lines() {
            let object: ExportedObject = serde_json::from_str(&line?)?;
            // It becomes the name of a file.
            if !is_id(&object.generation) {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "a generation is not one"));
            }
            // An export that went on twice names a key again.
            latest.insert(object.key.clone(), object);
        }
        let body = |object: &ExportedObject| {
            let path = self.path.join("objects").join(&object.generation);
            Body::factory(object.size, move || {
                let path = path.clone();
                async move {
                    let file = tokio::fs::File::open(path).await?;
                    Ok(futures_util::stream::try_unfold(file, |mut file| async move {
                        use tokio::io::AsyncReadExt as _;
                        let mut chunk = bytes::BytesMut::with_capacity(1 << 16);
                        let count = file.read_buf(&mut chunk).await?;
                        Ok::<_, NativeError>((count > 0).then(|| (chunk.freeze(), file)))
                    }))
                }
            })
        };
        Ok(latest.into_values().map(|object| (object.clone(), body(&object))).collect())
    }
}

impl ExportSink for ExportFolder {
    fn store<'a>(
        &'a mut self,
        object: &'a ExportedObject,
        body: &'a mut Download,
    ) -> BoxFuture<'a, std::result::Result<(), NativeError>> {
        Box::pin(self.write(object, body))
    }
}
