//! `Reader` and `View`: open the head or a snapshot of an index, and follow the root.
//!
//! A [`View`] is immutable: opening one takes five rounds, querying reads no metadata. A
//! [`Reader`] swaps its current view with `ArcSwap`; a request in flight keeps its view.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::ArcSwap;
use futures::future::try_join_all;
use iceberg::ErrorKind;
use iceberg::table::Table;
use roaring::RoaringTreemap;
use tantivy::{Index, ReloadPolicy};
use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use crate::cache::{BlockCache, CacheConfig, CacheStats, SegmentCache};
use crate::catalog::{IndexRef, Root, SpockCatalog};
use crate::format::analysis::AnalyzerConfig;
use crate::format::deletes::{self, DeleteData};
use crate::format::schema::{
    self, ANALYZER_PROPERTY, FORMAT_PROPERTY, FORMAT_VERSION, SpockSchema, TIMESTAMP_PROPERTY,
    TimestampConfig,
};
use crate::format::segment::{DEFAULT_FIRST_READ, SegmentHead};
use crate::format::synonyms::{SYNONYMS_PROPERTY, SynonymConfig};
use crate::index::directory::{OpenSegment, SegmentInput, SnapshotDirectory};
use crate::query::get;
use crate::query::opensearch::{self, OsError, Request, Response};
use crate::query::search::{Hit, SearchRequest, SearchResult, SearchTimings, SnapshotSearcher};
use crate::storage::{Counters, Counts};
use crate::table::snapshot::{LiveSegment, live_segments_at_counted, timestamp_candidate_paths};
use crate::{Error, Result};

/// A step of a historical view open where a failpoint can act.
#[cfg(debug_assertions)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViewOpenStep {
    /// Cached segments and deletes are pinned. Missing objects have yet to be fetched.
    AfterPinning,
}

/// Reader settings.
#[derive(Clone, Debug)]
pub struct ReaderConfig {
    /// Bytes of the first suffix read of a segment file; a longer suffix costs a second read.
    pub first_read: u64,
    /// The one cache: a Foyer hybrid cache whose memory tier is the RAM cache and whose
    /// optional disk tier is the SSD cache. It holds segment blocks (a segment's suffix is
    /// read through it), immutable Iceberg metadata and deletion vectors. Clones of the
    /// config, and so every reader and server index built from them, share one opened cache.
    pub cache: CacheConfig,
    /// Seconds between root checks when following.
    pub reload_secs: u64,
    /// One-shot test hook for an explicit historical snapshot open.
    #[cfg(debug_assertions)]
    pub view_open_failpoint: Option<crate::failpoint::Failpoint<ViewOpenStep>>,
}

impl Default for ReaderConfig {
    fn default() -> Self {
        ReaderConfig {
            first_read: DEFAULT_FIRST_READ,
            cache: CacheConfig::default(),
            reload_secs: 10,
            #[cfg(debug_assertions)]
            view_open_failpoint: None,
        }
    }
}

/// The location of a delete blob: path and range identify the immutable native `.del` file.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DeleteKey {
    path: String,
    offset: i64,
    len: i64,
}

/// What views of one reader share: the catalog, cache, open segments and native delete files.
struct Shared {
    catalog: SpockCatalog,
    index: IndexRef,
    config: ReaderConfig,
    foyer: SegmentCache,
    cache: Arc<BlockCache>,
    segments: Mutex<HashMap<String, Arc<OpenSegment>>>,
    deletes: Mutex<HashMap<DeleteKey, Arc<DeleteData>>>,
}

/// One immutable snapshot of an index, ready to query. A request pins the view it starts on.
pub struct View {
    index_name: String,
    snapshot_id: Option<i64>,
    metadata_location: String,
    segments: Vec<SegmentInput>,
    searcher: Option<SnapshotSearcher>,
    synonyms: SynonymConfig,
    timestamp: TimestampConfig,
}

impl View {
    /// The snapshot this view shows; `None` for an index with no snapshot yet.
    pub fn snapshot_id(&self) -> Option<i64> {
        self.snapshot_id
    }

    /// The metadata file the view was opened from.
    pub fn metadata_location(&self) -> &str {
        &self.metadata_location
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Live docs.
    pub fn num_docs(&self) -> u64 {
        self.searcher.as_ref().map_or(0, SnapshotSearcher::num_docs)
    }

    /// The searcher for staged queries; `None` while the view has no segments.
    pub fn searcher(&self) -> Option<&SnapshotSearcher> {
        self.searcher.as_ref()
    }

    /// The query-time synonym dictionary resolved (validated against the analyzer
    /// configuration) when this view opened.
    pub fn synonyms(&self) -> &SynonymConfig {
        &self.synonyms
    }

    /// The timestamp-field contract read from table metadata; populated even when the view
    /// has no snapshot or segments yet.
    pub fn timestamp(&self) -> &TimestampConfig {
        &self.timestamp
    }

    /// Searches the view: warm-up rounds, then the sync step, then the docs.
    pub async fn search(&self, req: &SearchRequest) -> Result<SearchResult> {
        match &self.searcher {
            Some(s) => s.search(req).await,
            None => Ok(SearchResult::default()),
        }
    }

    /// [`View::search`] with the rounds, requests and bytes of this call alone.
    pub async fn search_with_counts(&self, req: &SearchRequest) -> Result<(SearchResult, Counts)> {
        scoped(self.search(req)).await
    }

    /// [`View::search_with_counts`] with the time of each phase; `count` false skips the exact
    /// match count (see [`SnapshotSearcher::search_timed`], which describes `mark`).
    pub async fn search_timed_with_counts<M>(
        &self,
        req: &SearchRequest,
        count: bool,
        mark: &(dyn Fn() -> M + Sync),
    ) -> Result<(SearchResult, SearchTimings, [M; 4], Counts)> {
        let ((result, timings, marks), io) = scoped(async {
            match &self.searcher {
                Some(s) => s.search_timed(req, count, mark).await,
                None => Ok((
                    SearchResult::default(),
                    SearchTimings::default(),
                    [mark(), mark(), mark(), mark()],
                )),
            }
        })
        .await?;
        Ok((result, timings, marks, io))
    }

    /// Runs an OpenSearch `_search` request (see [`crate::query::opensearch`]) on this view.
    pub async fn search_dsl(&self, req: &Request) -> Result<Response, OsError> {
        opensearch::search(
            &self.index_name,
            self.searcher.as_ref(),
            &self.timestamp,
            req,
        )
        .await
    }

    /// [`View::search_dsl`] with the rounds, requests and bytes of this call alone.
    pub async fn search_dsl_with_counts(
        &self,
        req: &Request,
    ) -> Result<(Response, Counts), OsError> {
        let (out, counts) = Counters::scope(self.search_dsl(req)).await;
        Ok((out?, counts))
    }

    /// The live docs with each of `ids`: segment URL → doc ids. A segment with none is absent.
    pub async fn resolve(&self, ids: &[&str]) -> Result<BTreeMap<String, RoaringTreemap>> {
        let Some(searcher) = &self.searcher else {
            return Ok(BTreeMap::new());
        };
        let urls: HashMap<&str, &str> = self
            .segments
            .iter()
            .map(|s| (s.segment.head.meta.segment_id.as_str(), &*s.segment.url))
            .collect();
        let mut out = BTreeMap::new();
        for (id, docs) in searcher.resolve(ids).await? {
            let url = urls
                .get(id.as_str())
                .ok_or_else(|| Error::Invalid(format!("segment {id} is not in the view")))?;
            out.insert(url.to_string(), docs);
        }
        Ok(out)
    }

    /// The live doc with `id`.
    pub async fn get(&self, id: &str) -> Result<Option<Hit>> {
        match &self.searcher {
            Some(s) => get::get(s, id).await,
            None => Ok(None),
        }
    }

    /// [`View::get`] with the rounds, requests and bytes of this call alone.
    pub async fn get_with_counts(&self, id: &str) -> Result<(Option<Hit>, Counts)> {
        scoped(self.get(id)).await
    }
}

/// Runs `fut` with its own counters; the counts come back only if it succeeds.
async fn scoped<T>(fut: impl std::future::Future<Output = Result<T>>) -> Result<(T, Counts)> {
    let (out, counts) = Counters::scope(fut).await;
    Ok((out?, counts))
}

/// Opens views of one index and follows its root. Views share one block cache and reuse open
/// segments by path.
pub struct Reader {
    shared: Arc<Shared>,
    current: ArcSwap<View>,
    refresh_lock: tokio::sync::Mutex<()>,
    follower: Mutex<Option<JoinHandle<()>>>,
    last_error: Mutex<Option<String>>,
}

impl Reader {
    /// Opens the requested snapshot and runs an OpenSearch query without first opening the
    /// complete snapshot. Timestamp-only mandatory range queries with one timestamp sort use
    /// Iceberg metrics to restrict the segment suffixes opened; other requests use the full
    /// snapshot so scoring and response behavior stay unchanged.
    pub async fn search_dsl_at(
        index: &IndexRef,
        config: ReaderConfig,
        snapshot: Option<i64>,
        req: &Request,
    ) -> std::result::Result<Response, OsError> {
        let foyer = config.cache.open().await.map_err(Error::from)?;
        let catalog =
            SpockCatalog::for_reader(Root::from_store(index.store().clone()), foyer.clone());
        let shared = Shared {
            catalog,
            index: index.clone(),
            config,
            foyer: foyer.clone(),
            cache: BlockCache::new(foyer),
            segments: Mutex::default(),
            deletes: Mutex::default(),
        };
        let table = shared.head().await?;
        let candidate_paths = if let Some(field) = TimestampConfig::from_property(
            table
                .metadata()
                .properties()
                .get(TIMESTAMP_PROPERTY)
                .map(String::as_str),
        )?
        .field()
        {
            if let Some((lower, upper)) = req.timestamp_pruning_bounds(field) {
                let pinned = match snapshot {
                    Some(id) => table.metadata().snapshot_by_id(id),
                    None => table.metadata().current_snapshot(),
                };
                if let Some(pinned) = pinned {
                    timestamp_candidate_paths(&table, pinned, field, Some(lower), Some(upper))
                        .await?
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        let view = shared
            .open(&table, snapshot, candidate_paths.as_ref())
            .await?;
        view.search_dsl(req).await
    }

    /// Opens a reader whose current view is the head of `index`.
    pub async fn open(index: &IndexRef, config: ReaderConfig) -> Result<Reader> {
        let foyer = config.cache.open().await?;
        let catalog =
            SpockCatalog::for_reader(Root::from_store(index.store().clone()), foyer.clone());
        let cache = BlockCache::new(foyer.clone());
        let shared = Arc::new(Shared {
            catalog,
            index: index.clone(),
            config,
            foyer,
            cache,
            segments: Mutex::default(),
            deletes: Mutex::default(),
        });
        let view = shared.open_head().await?;
        Ok(Reader {
            shared,
            current: ArcSwap::from_pointee(view),
            refresh_lock: tokio::sync::Mutex::default(),
            follower: Mutex::default(),
            last_error: Mutex::default(),
        })
    }

    /// [`Reader::open`] with the rounds, requests and bytes of this open alone.
    pub async fn open_with_counts(
        index: &IndexRef,
        config: ReaderConfig,
    ) -> Result<(Reader, Counts)> {
        scoped(Reader::open(index, config)).await
    }

    /// Block cache lookups so far.
    pub fn cache_stats(&self) -> CacheStats {
        self.shared.cache.stats()
    }

    /// The current view. Hold it to pin a request to one snapshot.
    pub fn view(&self) -> Arc<View> {
        self.current.load_full()
    }

    /// A view of the snapshot `id`, which later commits do not change.
    pub async fn view_at(&self, id: i64) -> Result<Arc<View>> {
        let table = self.shared.head().await?;
        Ok(Arc::new(self.shared.open(&table, Some(id), None).await?))
    }

    /// Searches the current view.
    pub async fn search(&self, req: &SearchRequest) -> Result<SearchResult> {
        self.view().search(req).await
    }

    /// [`Reader::search`] with the rounds, requests and bytes of this call alone, whatever else
    /// runs on the reader at the same time.
    pub async fn search_with_counts(&self, req: &SearchRequest) -> Result<(SearchResult, Counts)> {
        self.view().search_with_counts(req).await
    }

    /// Runs an OpenSearch `_search` request on the current view.
    pub async fn search_dsl(&self, req: &Request) -> Result<Response, OsError> {
        self.view().search_dsl(req).await
    }

    /// [`Reader::search_dsl`] with the rounds, requests and bytes of this call alone.
    pub async fn search_dsl_with_counts(
        &self,
        req: &Request,
    ) -> Result<(Response, Counts), OsError> {
        self.view().search_dsl_with_counts(req).await
    }

    /// Gets a live doc from the current view.
    pub async fn get(&self, id: &str) -> Result<Option<Hit>> {
        self.view().get(id).await
    }

    /// [`Reader::get`] with the rounds, requests and bytes of this call alone.
    pub async fn get_with_counts(&self, id: &str) -> Result<(Option<Hit>, Counts)> {
        self.view().get_with_counts(id).await
    }

    /// Reads the root (one GET); if it names a new metadata file, opens a view of it and
    /// swaps it in. Returns whether the view changed.
    pub async fn refresh(&self) -> Result<bool> {
        let _guard = self.refresh_lock.lock().await;
        let s = &self.shared;
        let counters = s.index.store().counters();
        let head = counters
            .count_rounds(1, s.index.root_file().read())
            .await?
            .ok_or_else(|| Error::NotFound(s.index.url()))?;
        if head.pointer.metadata_location == self.current.load().metadata_location {
            return Ok(false);
        }
        let table = counters
            .count_rounds(1, s.catalog.table_at(&s.index, &head))
            .await?;
        let view = Arc::new(s.open(&table, None, None).await?);
        self.current.store(view);
        s.prune();
        Ok(true)
    }

    /// Starts a task that calls [`Reader::refresh`] every `reload_secs`. It ends when the
    /// reader is dropped. A failed refresh keeps the old view; see [`Reader::last_error`].
    pub fn follow(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let period = Duration::from_secs(self.shared.config.reload_secs.max(1));
        let task = tokio::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tick.tick().await;
                let Some(reader) = weak.upgrade() else { break };
                let result = reader.refresh().await;
                *reader.last_error.lock().unwrap() = result.err().map(|e| e.to_string());
            }
        });
        if let Some(old) = self.follower.lock().unwrap().replace(task) {
            old.abort();
        }
    }

    /// The error of the last failed refresh, cleared by the next successful one.
    pub fn last_error(&self) -> Option<String> {
        self.last_error.lock().unwrap().clone()
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        if let Some(task) = self.follower.get_mut().unwrap().take() {
            task.abort();
        }
    }
}

impl Shared {
    /// Reads the root and the metadata it names: rounds 1 and 2.
    async fn head(&self) -> Result<Table> {
        let counters = self.index.store().counters();
        let head = counters
            .count_rounds(1, self.index.root_file().read())
            .await?
            .ok_or_else(|| Error::NotFound(self.index.url()))?;
        counters
            .count_rounds(1, self.catalog.table_at(&self.index, &head))
            .await
    }

    async fn open_head(&self) -> Result<View> {
        let table = self.head().await?;
        self.open(&table, None, None).await
    }

    /// Opens the view of `snapshot` (the current one if `None`) of `table`: rounds 3 to 5.
    async fn open(
        &self,
        table: &Table,
        snapshot: Option<i64>,
        candidate_paths: Option<&BTreeSet<String>>,
    ) -> Result<View> {
        let md = table.metadata();
        let location = table.metadata_location().unwrap_or_default().to_string();
        let analyzers = AnalyzerConfig::from_property(
            md.properties().get(ANALYZER_PROPERTY).map(String::as_str),
        )
        .map_err(|e| match e {
            Error::Invalid(message) => Error::Invalid(format!("{}: {message}", self.index.url())),
            other => other,
        })?;
        let synonyms = SynonymConfig::from_property(
            md.properties().get(SYNONYMS_PROPERTY).map(String::as_str),
        )
        .and_then(|synonyms| {
            synonyms.validate_against(&analyzers)?;
            Ok(synonyms)
        })
        .map_err(|e| match e {
            Error::Invalid(message) => Error::Invalid(format!("{}: {message}", self.index.url())),
            other => other,
        })?;
        let timestamp = TimestampConfig::from_property(
            md.properties().get(TIMESTAMP_PROPERTY).map(String::as_str),
        )
        .map_err(|e| match e {
            Error::Invalid(message) => Error::Invalid(format!("{}: {message}", self.index.url())),
            other => other,
        })?;
        match md.properties().get(FORMAT_PROPERTY) {
            None => {}
            Some(v) if v == FORMAT_VERSION => {}
            Some(v) => {
                return Err(Error::Unsupported(format!(
                    "{}: {FORMAT_PROPERTY} is {v:?}, this reader supports {FORMAT_VERSION:?}",
                    self.index.url()
                )));
            }
        }
        #[cfg(debug_assertions)]
        let historical = snapshot.is_some();
        let snapshot = match snapshot {
            Some(id) => Some(
                md.snapshot_by_id(id)
                    .ok_or_else(|| Error::NotFound(format!("snapshot {id}")))?,
            ),
            None => md.current_snapshot(),
        };
        let Some(snapshot) = snapshot else {
            return Ok(View {
                index_name: self.index.name().to_string(),
                snapshot_id: None,
                metadata_location: location,
                segments: vec![],
                searcher: None,
                synonyms: synonyms.clone(),
                timestamp: timestamp.clone(),
            });
        };
        let snapshot_id = snapshot.snapshot_id();

        // Rounds 3 and 4: the manifest list, then the manifests.
        let counters = self.index.store().counters();
        let mut live = live_segments_at_counted(table, snapshot, Some(counters)).await?;
        if let Some(paths) = candidate_paths {
            live.retain(|segment| paths.contains(&segment.path));
        }

        // Round 5: the suffix of each new segment and each new native delete file. Open objects
        // are cloned now, so a concurrent prune cannot drop them under us.
        let mut held: HashMap<String, Arc<OpenSegment>> = HashMap::new();
        let mut held_deletes: HashMap<DeleteKey, Arc<DeleteData>> = HashMap::new();
        let mut new_segments = vec![];
        let mut new_deletes = vec![];
        let delete_keys: Vec<Option<DeleteKey>> = live
            .iter()
            .map(|s| {
                s.delete.as_ref().map(|d| DeleteKey {
                    path: d.path.clone(),
                    offset: d.offset,
                    len: d.len,
                })
            })
            .collect();
        {
            let known = self.segments.lock().unwrap();
            let known_deletes = self.deletes.lock().unwrap();
            for (s, key) in live.iter().zip(&delete_keys) {
                match known.get(&s.path) {
                    Some(seg) => {
                        held.insert(s.path.clone(), seg.clone());
                    }
                    None => new_segments.push(s),
                }
                let Some(key) = key else { continue };
                match known_deletes.get(key) {
                    Some(delete) => {
                        held_deletes.insert(key.clone(), delete.clone());
                    }
                    None => new_deletes.push(key.clone()),
                }
            }
        }
        #[cfg(debug_assertions)]
        if historical && let Some(failpoint) = &self.config.view_open_failpoint {
            failpoint.hit(ViewOpenStep::AfterPinning).await?;
        }

        let suffixes = try_join_all(new_segments.iter().map(|s| self.open_segment(s)));
        let fetch = async {
            futures::try_join!(
                suffixes,
                try_join_all(new_deletes.iter().map(|k| self.read_delete(k)))
            )
        };
        let (heads, deletes) = counters.count_rounds(1, fetch).await?;
        {
            let mut known = self.segments.lock().unwrap();
            for seg in heads {
                let seg = Arc::new(seg);
                known.insert(seg.url.to_string(), seg.clone());
                held.insert(seg.url.to_string(), seg);
            }
            let mut known = self.deletes.lock().unwrap();
            for (k, delete) in new_deletes.into_iter().zip(deletes) {
                let delete = Arc::new(delete);
                known.insert(k.clone(), delete.clone());
                held_deletes.insert(k, delete);
            }
        }

        let mut inputs = vec![];
        for (s, key) in live.iter().zip(&delete_keys) {
            let segment = held
                .get(&s.path)
                .cloned()
                .ok_or_else(|| Error::Invalid(format!("{} was not opened", s.path)))?;
            let delete =
                match key {
                    Some(k) => Some(held_deletes.get(k).cloned().ok_or_else(|| {
                        Error::Invalid(format!("delete {} was not read", k.path))
                    })?),
                    None => None,
                };
            inputs.push(SegmentInput { segment, delete });
        }
        inputs.sort_by(|a, b| a.segment.url.cmp(&b.segment.url));
        let searcher = self
            .build_searcher(&inputs, &analyzers, &synonyms, &timestamp)
            .await?;
        Ok(View {
            index_name: self.index.name().to_string(),
            snapshot_id: Some(snapshot_id),
            metadata_location: location,
            segments: inputs,
            searcher,
            synonyms,
            timestamp,
        })
    }

    /// Opens a segment selected by the snapshot's manifests. With the SSD tier the suffix is
    /// read through the block cache (RAM, then Foyer, then the store), so a restart that
    /// finds the blocks in Foyer opens the segment without a GET.
    async fn open_segment(&self, seg: &LiveSegment) -> Result<OpenSegment> {
        let (url, size) = (seg.path.as_str(), seg.size);
        let store = self.index.store();
        let key = store.key_of(url)?.to_string();
        let url: Arc<str> = Arc::from(url);
        let first_read = seg
            .suffix_start
            .map_or(self.config.first_read, |s| size.saturating_sub(s))
            .min(size);
        // The head is read through the block cache, so its blocks are cached like any other.
        let read = |r: std::ops::Range<u64>| {
            let (cache, url, key) = (self.cache.clone(), url.clone(), key.clone());
            async move {
                let b = cache.read(store, &url, &key, size, r).await?;
                Ok(bytes::Bytes::copy_from_slice(b.as_slice()))
            }
        };
        let head = SegmentHead::read_via(&key, size, first_read, read)
            .await
            .map_err(missing)?;
        Ok(OpenSegment {
            url,
            key,
            size,
            head,
        })
    }

    async fn read_delete(&self, k: &DeleteKey) -> Result<DeleteData> {
        let cache = &self.foyer;
        let size = u64::try_from(k.len)
            .map_err(|_| Error::Invalid("negative delete file length".into()))?;
        let key = format!("del:{}:{}", k.offset, k.path);
        if size <= cache.capacity()
            && let Some(bytes) = cache.read(&key, size, 0..size).await
        {
            return deletes::decode(&bytes, None);
        }
        let bytes = deletes::read_bytes(self.index.store(), &k.path, k.offset, k.len)
            .await
            .map_err(missing)?;
        let deleted = deletes::decode(&bytes, None)?;
        if size <= cache.capacity() {
            cache.insert(&key, &bytes);
        }
        Ok(deleted)
    }

    /// Opens the Tantivy index over `inputs` on a blocking thread: opening reads the hotcache
    /// ranges synchronously, and a miss there blocks on a fetch.
    async fn build_searcher(
        &self,
        inputs: &[SegmentInput],
        analyzers: &AnalyzerConfig,
        synonyms: &SynonymConfig,
        timestamp: &TimestampConfig,
    ) -> Result<Option<SnapshotSearcher>> {
        if inputs.is_empty() {
            return Ok(None);
        }
        let fields = SpockSchema::with_analyzers_and_timestamp(analyzers, timestamp);
        for input in inputs {
            schema::check_schema_json(&input.segment.head.meta.schema, &fields, analyzers)
                .map_err(|e| Error::Invalid(format!("{}: {e}", input.segment.url)))?;
        }
        let (store, cache, rt) = (
            self.index.store().clone(),
            self.cache.clone(),
            Handle::current(),
        );
        let inputs = inputs.to_vec();
        let analyzers = analyzers.clone();
        let synonyms = synonyms.clone();
        let timestamp = timestamp.clone();
        let searcher = crate::storage::spawn_blocking(move || -> Result<SnapshotSearcher> {
            let dir = SnapshotDirectory::new(&store, &cache, rt, &inputs)?;
            let index = Index::open(dir)?;
            analyzers.register(&index)?;
            let fields = SpockSchema::with_analyzers_and_timestamp(&analyzers, &timestamp);
            schema::check_schema(&index.schema(), &fields, &analyzers)?;
            let reader = index
                .reader_builder()
                .reload_policy(ReloadPolicy::Manual)
                .try_into()?;
            SnapshotSearcher::new(index, reader.searcher(), fields, store).with_synonyms(&synonyms)
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(Some(searcher))
    }

    /// Drops open segments and delete files that no view holds any more. This forgets the in-memory
    /// handles only: the cache entries stay, keyed by the immutable object, because a new
    /// snapshot does not rewrite segments and the next snapshot reads the same ones. Nothing
    /// removes cache entries because a snapshot appeared; Foyer evicts by its own budget.
    fn prune(&self) {
        self.segments
            .lock()
            .unwrap()
            .retain(|_, s| Arc::strong_count(s) > 1);
        self.deletes
            .lock()
            .unwrap()
            .retain(|_, d| Arc::strong_count(d) > 1);
    }
}

/// A file that a manifest references but the store lacks is `Unexpected`, like the metadata
/// and manifest files that iceberg reads.
fn missing(e: Error) -> Error {
    match e {
        Error::NotFound(key) => Error::Iceberg(iceberg::Error::new(
            ErrorKind::Unexpected,
            format!("referenced file is missing: {key}"),
        )),
        other => other,
    }
}
