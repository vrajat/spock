//! `Store`: one opendal operator per root URL, with request and byte counters by kind.

use std::future::Future;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use opendal::{ErrorKind, Operator, Writer};

use crate::{Error, Result};

/// Kinds of storage requests that the counters track.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Get,
    RangeGet,
    Put,
    List,
    Delete,
    Head,
}

impl Kind {
    pub const ALL: [Kind; 6] = [
        Kind::Get,
        Kind::RangeGet,
        Kind::Put,
        Kind::List,
        Kind::Delete,
        Kind::Head,
    ];
}

tokio::task_local! {
    /// The per-request counters of the innermost [`Counters::scope`] on this task.
    static SCOPE: Arc<Counters>;
}

/// Live request and byte counters, shared by every clone of a `Store`.
/// Failed requests count too: a 404 or 412 is still a request.
#[derive(Debug, Default)]
pub struct Counters {
    requests: [AtomicU64; 6],
    bytes: [AtomicU64; 6],
    rounds: AtomicU64,
}

impl Counters {
    /// Records one request of `kind` that moved `bytes` bytes.
    pub fn record(&self, kind: Kind, bytes: u64) {
        self.requests[kind as usize].fetch_add(1, Ordering::Relaxed);
        self.bytes[kind as usize].fetch_add(bytes, Ordering::Relaxed);
    }

    /// Runs `fut` and counts `n` rounds if it made any request. A round is a group of
    /// requests issued together, each group depending on the one before: the store cannot
    /// see dependencies, so readers mark their rounds. A step served from cache is no round.
    /// Inside a [`Counters::scope`] the step counts if the scope made a request, and the round
    /// is added to the scope as well.
    pub async fn count_rounds<T>(&self, n: u64, fut: impl Future<Output = T>) -> T {
        let scope = current_scope();
        let seen = || scope.as_ref().map_or_else(|| self.total(), |s| s.total());
        let before = seen();
        let out = fut.await;
        if seen() > before {
            self.rounds.fetch_add(n, Ordering::Relaxed);
            if let Some(s) = &scope {
                s.rounds.fetch_add(n, Ordering::Relaxed);
            }
        }
        out
    }

    /// Runs `fut` with its own counters and returns them with its output: every request that
    /// `fut` makes, on any store, and the rounds it marks. Requests of other tasks are not
    /// counted, so concurrent scopes on one store each see only their own. A scope covers
    /// the future's own task, blocking work started with [`spawn_blocking`] and block fetches
    /// it starts; a block that another scope is already fetching is waited for, and counts
    /// for the scope that fetches it. Scopes nest: the inner one counts its requests, the
    /// outer one does not see them.
    pub async fn scope<T>(fut: impl Future<Output = T>) -> (T, Counts) {
        let counters = Arc::new(Counters::default());
        let out = SCOPE.scope(counters.clone(), fut).await;
        (out, counters.snapshot())
    }

    fn total(&self) -> u64 {
        self.requests
            .iter()
            .map(|a| a.load(Ordering::Relaxed))
            .sum()
    }

    /// A point-in-time copy of the counters.
    pub fn snapshot(&self) -> Counts {
        let load = |a: &[AtomicU64; 6]| std::array::from_fn(|i| a[i].load(Ordering::Relaxed));
        Counts {
            requests: load(&self.requests),
            bytes: load(&self.bytes),
            rounds: self.rounds.load(Ordering::Relaxed),
        }
    }
}

fn current_scope() -> Option<Arc<Counters>> {
    SCOPE.try_with(Arc::clone).ok()
}

/// Runs `fut` inside `scope` (the value of [`current_scope`] where it was captured).
pub(crate) async fn in_scope<T>(scope: Option<Arc<Counters>>, fut: impl Future<Output = T>) -> T {
    match scope {
        Some(s) => SCOPE.scope(s, fut).await,
        None => fut.await,
    }
}

/// The current scope, to carry into a task that this one spawns.
pub(crate) fn capture_scope() -> Option<Arc<Counters>> {
    current_scope()
}

/// `tokio::task::spawn_blocking` that keeps the caller's counter scope.
pub fn spawn_blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    match current_scope() {
        Some(s) => tokio::task::spawn_blocking(move || SCOPE.sync_scope(s, f)),
        None => tokio::task::spawn_blocking(f),
    }
}

/// A copy of the counters; `since` gives the delta between two copies.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    requests: [u64; 6],
    bytes: [u64; 6],
    rounds: u64,
}

impl Counts {
    pub fn requests(&self, kind: Kind) -> u64 {
        self.requests[kind as usize]
    }

    pub fn bytes(&self, kind: Kind) -> u64 {
        self.bytes[kind as usize]
    }

    /// Rounds counted with [`Counters::count_rounds`].
    pub fn rounds(&self) -> u64 {
        self.rounds
    }

    /// Requests of all kinds.
    pub fn total_requests(&self) -> u64 {
        self.requests.iter().sum()
    }

    /// The sum of `counts`.
    pub fn sum(counts: impl IntoIterator<Item = Counts>) -> Counts {
        counts.into_iter().fold(Counts::default(), |a, c| Counts {
            requests: std::array::from_fn(|i| a.requests[i] + c.requests[i]),
            bytes: std::array::from_fn(|i| a.bytes[i] + c.bytes[i]),
            rounds: a.rounds + c.rounds,
        })
    }

    /// The counts made after `earlier`.
    pub fn since(&self, earlier: &Counts) -> Counts {
        Counts {
            requests: std::array::from_fn(|i| self.requests[i] - earlier.requests[i]),
            bytes: std::array::from_fn(|i| self.bytes[i] - earlier.bytes[i]),
            rounds: self.rounds - earlier.rounds,
        }
    }
}

/// Size, ETag and last-modified time of an object.
#[derive(Clone, Debug)]
pub struct ObjectMeta {
    pub size: u64,
    pub etag: Option<String>,
    pub last_modified_ms: Option<i64>,
}

/// One entry of a delimited LIST: a key, whether it is a common prefix ("directory"), and
/// the last-modified time when the LIST returns it (S3 does for objects; a prefix has none).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListEntry {
    pub key: String,
    pub is_dir: bool,
    pub last_modified_ms: Option<i64>,
}

/// Size of the parts of a multipart upload on S3: large segments go up in parts of this size
/// (S3 needs at least 5 MiB per part, and allows 10,000 parts, so 8 MiB reaches 80 GB).
pub const MULTIPART_CHUNK_BYTES: usize = 8 << 20;

/// Environment variable that points the S3 client at another endpoint (MinIO, for example).
/// The client addresses buckets path-style, as MinIO needs.
pub const S3_ENDPOINT_ENV: &str = "SPOCK_S3_ENDPOINT";

/// A counted opendal store for one root URL. Keys are relative to the root; cloning is cheap.
#[derive(Clone, Debug)]
pub struct Store {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    op: Operator,
    url: String,
    local_root: Option<PathBuf>,
    counters: Counters,
}

impl Store {
    /// Opens the store for a root URL: `file:///abs/path` or `s3://bucket/prefix`.
    /// S3 takes its region and credentials from the environment (the standard AWS chain,
    /// so an instance role works without configuration) and an optional endpoint from
    /// [`S3_ENDPOINT_ENV`]. Each S3 store has its own HTTP client, whose pooled connections
    /// belong to the runtime that opened them: use a `Store` on one runtime.
    pub fn open(url: &str) -> Result<Store> {
        let url = url.trim_end_matches('/');
        if let Some(path) = url.strip_prefix("file://") {
            return Self::open_fs(url, Path::new(path));
        }
        if let Some(rest) = url.strip_prefix("s3://") {
            return Self::open_s3(url, rest);
        }
        Err(Error::Invalid(format!(
            "root URL must be file:// or s3://: {url}"
        )))
    }

    fn open_fs(url: &str, path: &Path) -> Result<Store> {
        if !path.is_absolute() {
            return Err(Error::Invalid(format!(
                "file:// root must be absolute: {url}"
            )));
        }
        std::fs::create_dir_all(path)?;
        let root = path
            .to_str()
            .ok_or_else(|| Error::Invalid(url.to_string()))?;
        let op = Operator::new(opendal::services::Fs::default().root(root))?;
        Ok(Store {
            inner: Arc::new(Inner {
                op,
                url: url.to_string(),
                local_root: Some(path.to_path_buf()),
                counters: Counters::default(),
            }),
        })
    }

    /// `rest` is `bucket` or `bucket/prefix`; opening makes no request.
    fn open_s3(url: &str, rest: &str) -> Result<Store> {
        // The HTTP client is not installed by default without opendal's auto-registration.
        opendal::install_default();
        let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
        if bucket.is_empty() {
            return Err(Error::Invalid(format!("s3 root without a bucket: {url}")));
        }
        let mut builder = opendal::services::S3::default()
            .bucket(bucket)
            .root(&format!("/{prefix}"));
        // opendal addresses buckets path-style unless told otherwise, as MinIO needs.
        if let Ok(endpoint) = std::env::var(S3_ENDPOINT_ENV) {
            builder = builder.endpoint(&endpoint);
        }
        Ok(Store {
            inner: Arc::new(Inner {
                op: Operator::new(builder)?.with_context(
                    opendal::OperationContext::new().with_http_transport(
                        opendal::HttpTransporter::new(
                            opendal_http_transport_reqwest::ReqwestTransport::new(
                                reqwest::Client::new(),
                            ),
                        ),
                    ),
                ),
                url: url.to_string(),
                local_root: None,
                counters: Counters::default(),
            }),
        })
    }

    /// The root URL, without a trailing slash.
    pub fn url(&self) -> &str {
        &self.inner.url
    }

    /// The root directory when the store is a local file system.
    pub fn local_root(&self) -> Option<&Path> {
        self.inner.local_root.as_deref()
    }

    pub fn counters(&self) -> &Counters {
        &self.inner.counters
    }

    /// The full URL of a key.
    pub fn url_of(&self, key: &str) -> String {
        format!("{}/{}", self.inner.url, key)
    }

    /// The key of a full URL under this root.
    pub fn key_of<'a>(&self, url: &'a str) -> Result<&'a str> {
        url.strip_prefix(self.inner.url.as_str())
            .and_then(|k| k.strip_prefix('/'))
            .filter(|k| !k.is_empty())
            .ok_or_else(|| Error::Invalid(format!("{url} is not under {}", self.inner.url)))
    }

    fn record(&self, kind: Kind, bytes: u64) {
        self.inner.counters.record(kind, bytes);
        if let Some(scope) = current_scope() {
            scope.record(kind, bytes);
        }
    }

    /// Reads a whole object (GET).
    pub async fn read(&self, key: &str) -> Result<Bytes> {
        let res = self.inner.op.read(key).await;
        self.record(Kind::Get, res.as_ref().map_or(0, |b| b.len() as u64));
        Ok(res.map_err(|e| not_found(e, key))?.to_bytes())
    }

    /// Reads a whole object and its ETag from the same GET (`None` where the store has no ETags).
    pub async fn read_with_etag(&self, key: &str) -> Result<(Bytes, Option<String>)> {
        let res = self.get_with_etag(key).await;
        self.record(Kind::Get, res.as_ref().map_or(0, |(b, _)| b.len() as u64));
        res.map_err(|e| not_found(e, key))
    }

    async fn get_with_etag(&self, key: &str) -> opendal::Result<(Bytes, Option<String>)> {
        let reader = self.inner.op.reader(key).await?;
        let bytes = reader.read(..).await?.to_bytes();
        let etag = reader.metadata().and_then(|m| m.etag()).map(str::to_string);
        Ok((bytes, etag))
    }

    /// Reads a byte range of an object (range GET).
    pub async fn read_range(&self, key: &str, range: Range<u64>) -> Result<Bytes> {
        let res = self.inner.op.read_with(key).range(range).await;
        self.record(Kind::RangeGet, res.as_ref().map_or(0, |b| b.len() as u64));
        Ok(res.map_err(|e| not_found(e, key))?.to_bytes())
    }

    /// Reads the last `n` bytes of an object of `size` bytes (one range GET).
    /// Readers know sizes from the manifests, so no HEAD is needed.
    pub async fn read_suffix(&self, key: &str, size: u64, n: u64) -> Result<Bytes> {
        self.read_range(key, size.saturating_sub(n)..size).await
    }

    /// Size, ETag and last-modified time (HEAD), or `None` if the object does not exist.
    pub async fn stat(&self, key: &str) -> Result<Option<ObjectMeta>> {
        let res = self.inner.op.stat(key).await;
        self.record(Kind::Head, 0);
        match res {
            Ok(m) => Ok(Some(ObjectMeta {
                size: m.content_length(),
                etag: m.etag().map(str::to_string),
                last_modified_ms: m.last_modified().map(|t| t.into_inner().as_millisecond()),
            })),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Writes a whole object (PUT).
    pub async fn write(&self, key: &str, bytes: Bytes) -> Result<()> {
        let n = bytes.len() as u64;
        let res = self.inner.op.write(key, bytes).await;
        self.record(Kind::Put, n);
        res?;
        Ok(())
    }

    /// PUT with `If-None-Match: *`; `AlreadyExists` if the key exists. Returns the new
    /// object's ETag if the store gives one. S3 answers an existing object with 412, or 409
    /// while another write to the key is in flight; both mean it exists.
    /// On fs roots this is an O_EXCL create written in place, so readers can see a partial file: create roots through `local_cas`.
    pub async fn write_if_not_exists(&self, key: &str, bytes: Bytes) -> Result<Option<String>> {
        let n = bytes.len() as u64;
        let res = self
            .inner
            .op
            .write_with(key, bytes)
            .if_not_exists(true)
            .await;
        self.record(Kind::Put, n);
        match res {
            Ok(meta) => Ok(meta.etag().map(str::to_string)),
            Err(e) if e.kind() == ErrorKind::ConditionNotMatch => {
                Err(Error::AlreadyExists(key.to_string()))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// PUT with `If-Match: <etag>`; `Conflict` if the object changed. Returns the new
    /// object's ETag if the store gives one. Not supported on fs.
    pub async fn write_if_match(
        &self,
        key: &str,
        bytes: Bytes,
        etag: &str,
    ) -> Result<Option<String>> {
        let n = bytes.len() as u64;
        let res = self.inner.op.write_with(key, bytes).if_match(etag).await;
        self.record(Kind::Put, n);
        match res {
            Ok(meta) => Ok(meta.etag().map(str::to_string)),
            Err(e) if e.kind() == ErrorKind::ConditionNotMatch => Err(Error::Conflict),
            Err(e) => Err(e.into()),
        }
    }

    /// A streaming writer. On S3 the upload is multipart in parts of [`MULTIPART_CHUNK_BYTES`]
    /// and counts as its initiate, each part and its complete, each a PUT; an object of one
    /// part or less is a single PUT, and so is any write to a local file system. The
    /// requests are counted when the upload closes.
    pub async fn writer(&self, key: &str) -> Result<StoreWriter> {
        let mut writer = self.inner.op.writer_with(key);
        if self.local_root().is_none() {
            writer = writer.chunk(MULTIPART_CHUNK_BYTES);
        }
        Ok(StoreWriter {
            store: self.clone(),
            writer: writer.await?,
            written: 0,
            multipart: self.local_root().is_none(),
        })
    }

    /// Delimited LIST of the children of `prefix` (which ends with `/`, or is empty for the root).
    pub async fn list(&self, prefix: &str) -> Result<Vec<ListEntry>> {
        let res = self.inner.op.list_with(prefix).recursive(false).await;
        self.record(Kind::List, 0);
        let entries = match res {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        Ok(entries
            .into_iter()
            .filter(|e| e.path() != prefix && e.path() != "/")
            .map(|e| ListEntry {
                is_dir: e.metadata().is_dir(),
                last_modified_ms: e
                    .metadata()
                    .last_modified()
                    .map(|t| t.into_inner().as_millisecond()),
                key: e.path().to_string(),
            })
            .collect())
    }

    /// Deletes an object; deleting a missing object succeeds.
    pub async fn delete(&self, key: &str) -> Result<()> {
        let res = self.inner.op.delete(key).await;
        self.record(Kind::Delete, 0);
        Ok(res?)
    }

    /// Deletes every object under `prefix` (which ends with `/`).
    pub async fn delete_prefix(&self, prefix: &str) -> Result<()> {
        let res = self.inner.op.delete_with(prefix).recursive(true).await;
        self.record(Kind::Delete, 0);
        Ok(res?)
    }
}

/// A streaming upload to the store.
pub struct StoreWriter {
    store: Store,
    writer: Writer,
    written: u64,
    multipart: bool,
}

impl StoreWriter {
    pub async fn write(&mut self, bytes: Bytes) -> Result<()> {
        self.written += bytes.len() as u64;
        self.writer.write(bytes).await?;
        Ok(())
    }

    /// Finishes the upload and returns its size.
    pub async fn close(&mut self) -> Result<u64> {
        self.writer.close().await?;
        let chunk = MULTIPART_CHUNK_BYTES as u64;
        if !self.multipart || self.written <= chunk {
            self.store.record(Kind::Put, self.written);
        } else {
            // Initiate, the parts, complete.
            self.store.record(Kind::Put, 0);
            let mut left = self.written;
            while left > 0 {
                let part = left.min(chunk);
                self.store.record(Kind::Put, part);
                left -= part;
            }
            self.store.record(Kind::Put, 0);
        }
        Ok(self.written)
    }
}

fn not_found(e: opendal::Error, key: &str) -> Error {
    if e.kind() == ErrorKind::NotFound {
        Error::NotFound(key.to_string())
    } else {
        e.into()
    }
}
