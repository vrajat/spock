//! `Reader` and `View`: open the head or a snapshot of an index, and follow the root.
//!
//! A [`View`] is immutable: opening one takes five rounds, querying reads no metadata. A
//! [`Reader`] swaps its current view with `ArcSwap`; a request in flight keeps its view.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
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

use crate::catalog::{IndexRef, Root, SpockCatalog};
use crate::format::dv;
use crate::format::schema::{
    self, ANALYZER_PROPERTY, ANALYZER_VERSION, FORMAT_PROPERTY, FORMAT_VERSION, SpockSchema,
};
use crate::format::segment::{DEFAULT_FIRST_READ, SegmentHead};
use crate::index::SegmentCache;
use crate::index::cache::{BlockCache, CacheStats};
use crate::index::directory::{OpenSegment, SegmentInput, SnapshotDirectory};
use crate::query::get;
use crate::query::opensearch::{self, OsError, Request, Response};
use crate::query::search::{Hit, SearchRequest, SearchResult, SnapshotSearcher};
use crate::storage::{Counters, Counts};
use crate::table::snapshot::{LiveSegment, live_segments_at_counted};
use crate::{Error, Result};

/// Reader settings.
#[derive(Clone, Debug)]
pub struct ReaderConfig {
    /// Bytes of the first suffix read of a segment file; a longer suffix costs a second read.
    pub first_read: u64,
    /// Memory budget of the block cache.
    pub cache_bytes: usize,
    /// Directory of block files for the block cache's disk tier, if any. It cannot be set
    /// together with `segment_cache`: they are two choices for the same tier.
    pub disk_cache: Option<PathBuf>,
    /// Memory budget for immutable Iceberg metadata. Zero disables the Moka tier.
    pub metadata_cache_bytes: usize,
    /// Optional bounded SSD tier under the block cache. It holds blocks of segments of any
    /// size, plus immutable Iceberg metadata, deletion vectors and segment suffixes. Segments
    /// of at most its `max_object_bytes` are also fetched whole when opened.
    pub segment_cache: Option<SegmentCache>,
    /// Seconds between root checks when following.
    pub reload_secs: u64,
}

impl Default for ReaderConfig {
    fn default() -> Self {
        ReaderConfig {
            first_read: DEFAULT_FIRST_READ,
            cache_bytes: 256 << 20,
            disk_cache: None,
            metadata_cache_bytes: 0,
            segment_cache: None,
            reload_secs: 10,
        }
    }
}

/// The location of a DV blob: it identifies the DV, since DV files are immutable.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DvKey {
    path: String,
    offset: i64,
    len: i64,
}

/// What views of one reader share: the catalog, the cache, and the open segments and DVs.
struct Shared {
    catalog: SpockCatalog,
    index: IndexRef,
    config: ReaderConfig,
    cache: Arc<BlockCache>,
    segments: Mutex<HashMap<String, Arc<OpenSegment>>>,
    dvs: Mutex<HashMap<DvKey, Arc<RoaringTreemap>>>,
}

/// One immutable snapshot of an index, ready to query. A request pins the view it starts on.
pub struct View {
    index_name: String,
    snapshot_id: Option<i64>,
    metadata_location: String,
    segments: Vec<SegmentInput>,
    searcher: Option<SnapshotSearcher>,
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

    /// Runs an OpenSearch `_search` request (see [`crate::query::opensearch`]) on this view.
    pub async fn search_dsl(&self, req: &Request) -> Result<Response, OsError> {
        opensearch::search(&self.index_name, self.searcher.as_ref(), req).await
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
    /// Opens a reader whose current view is the head of `index`.
    pub async fn open(index: &IndexRef, config: ReaderConfig) -> Result<Reader> {
        if config.disk_cache.is_some() && config.segment_cache.is_some() {
            return Err(Error::Invalid(
                "disk_cache and segment_cache are both disk tiers of the block cache; set one"
                    .into(),
            ));
        }
        let catalog = SpockCatalog::for_reader(
            Root::from_store(index.store().clone()),
            config.metadata_cache_bytes,
            config.segment_cache.clone(),
        );
        let (bytes, disk) = (config.cache_bytes, config.disk_cache.clone());
        let ssd = config.segment_cache.clone();
        let cache = crate::storage::spawn_blocking(move || BlockCache::with_ssd(bytes, disk, ssd))
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        let shared = Arc::new(Shared {
            catalog,
            index: index.clone(),
            config,
            cache,
            segments: Mutex::default(),
            dvs: Mutex::default(),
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
        Ok(Arc::new(self.shared.open(&table, Some(id)).await?))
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
        let view = Arc::new(s.open(&table, None).await?);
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
        self.open(&table, None).await
    }

    /// Opens the view of `snapshot` (the current one if `None`) of `table`: rounds 3 to 5.
    async fn open(&self, table: &Table, snapshot: Option<i64>) -> Result<View> {
        let md = table.metadata();
        let location = table.metadata_location().unwrap_or_default().to_string();
        match md.properties().get(ANALYZER_PROPERTY) {
            Some(v) if v == ANALYZER_VERSION => {}
            other => {
                return Err(Error::Invalid(format!(
                    "{}: {ANALYZER_PROPERTY} is {other:?}, this reader needs {ANALYZER_VERSION:?}",
                    self.index.url()
                )));
            }
        }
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
            });
        };
        let snapshot_id = snapshot.snapshot_id();

        // Rounds 3 and 4: the manifest list, then the manifests.
        let counters = self.index.store().counters();
        let live = live_segments_at_counted(table, snapshot, Some(counters)).await?;

        // Round 5: the suffix of each new segment and each new DV. Segments and DVs that are
        // already open are cloned now, so a concurrent prune cannot drop them under us.
        let mut held: HashMap<String, Arc<OpenSegment>> = HashMap::new();
        let mut held_dvs: HashMap<DvKey, Arc<RoaringTreemap>> = HashMap::new();
        let mut new_segments = vec![];
        let mut new_dvs = vec![];
        let dv_keys: Vec<Option<DvKey>> = live
            .iter()
            .map(|s| {
                s.dv.as_ref().map(|d| DvKey {
                    path: d.path.clone(),
                    offset: d.offset,
                    len: d.len,
                })
            })
            .collect();
        {
            let known = self.segments.lock().unwrap();
            let known_dvs = self.dvs.lock().unwrap();
            for (s, key) in live.iter().zip(&dv_keys) {
                match known.get(&s.path) {
                    Some(seg) => {
                        held.insert(s.path.clone(), seg.clone());
                    }
                    None => new_segments.push(s),
                }
                let Some(key) = key else { continue };
                match known_dvs.get(key) {
                    Some(dv) => {
                        held_dvs.insert(key.clone(), dv.clone());
                    }
                    None => new_dvs.push(key.clone()),
                }
            }
        }
        // Whole-segment prefetch of one open is capped at a share of the SSD budget, so it
        // cannot push out the blocks that the current view reads.
        let cache = self.config.segment_cache.as_ref();
        let mut remaining = cache.map_or(0, SegmentCache::prefetch_bytes);
        let suffixes = try_join_all(new_segments.iter().map(|s| {
            let whole = s.size <= remaining && cache.is_some_and(|cache| cache.accepts(s.size));
            if whole {
                remaining -= s.size;
            }
            self.open_segment(s, whole)
        }));
        let fetch = async {
            futures::try_join!(
                suffixes,
                try_join_all(new_dvs.iter().map(|k| self.read_dv(k)))
            )
        };
        let (heads, dvs) = counters.count_rounds(1, fetch).await?;
        {
            let mut known = self.segments.lock().unwrap();
            for seg in heads {
                let seg = Arc::new(seg);
                known.insert(seg.url.to_string(), seg.clone());
                held.insert(seg.url.to_string(), seg);
            }
            let mut known = self.dvs.lock().unwrap();
            for (k, dv) in new_dvs.into_iter().zip(dvs) {
                let dv = Arc::new(dv);
                known.insert(k.clone(), dv.clone());
                held_dvs.insert(k, dv);
            }
        }

        let mut inputs = vec![];
        for (s, key) in live.iter().zip(&dv_keys) {
            let segment = held
                .get(&s.path)
                .cloned()
                .ok_or_else(|| Error::Invalid(format!("{} was not opened", s.path)))?;
            let deleted = match key {
                Some(k) => Some(
                    held_dvs
                        .get(k)
                        .cloned()
                        .ok_or_else(|| Error::Invalid(format!("DV {} was not read", k.path)))?,
                ),
                None => None,
            };
            inputs.push(SegmentInput { segment, deleted });
        }
        inputs.sort_by(|a, b| a.segment.url.cmp(&b.segment.url));
        let searcher = self.build_searcher(&inputs).await?;
        Ok(View {
            index_name: self.index.name().to_string(),
            snapshot_id: Some(snapshot_id),
            metadata_location: location,
            segments: inputs,
            searcher,
        })
    }

    /// Opens a segment selected by the snapshot's manifests. `whole` allows fetching the
    /// whole object (small segments, within the prefetch budget).
    async fn open_segment(&self, seg: &LiveSegment, whole: bool) -> Result<OpenSegment> {
        let (url, size) = (seg.path.as_str(), seg.size);
        let store = self.index.store();
        let key = store.key_of(url)?.to_string();
        let url: Arc<str> = Arc::from(url);
        let first_read = seg
            .suffix_start
            .map_or(self.config.first_read, |s| size.saturating_sub(s))
            .min(size);
        let head = match &self.config.segment_cache {
            Some(ssd) => {
                self.open_head_cached(ssd, &url, &key, size, first_read, whole)
                    .await?
            }
            None => SegmentHead::read(store, &key, size, first_read)
                .await
                .map_err(missing)?,
        };
        Ok(OpenSegment {
            url,
            key,
            size,
            head,
        })
    }

    /// The head of a segment with the SSD tier: the cached suffix, else the bytes that blocks
    /// already hold, else the whole object (if `whole`) or the suffix from the store. The
    /// suffix is cached for any segment size, so a restart opens an unchanged snapshot
    /// without reading the segment.
    async fn open_head_cached(
        &self,
        ssd: &SegmentCache,
        url: &Arc<str>,
        key: &str,
        size: u64,
        first_read: u64,
        whole: bool,
    ) -> Result<SegmentHead> {
        let name = format!("suffix:{size}:{url}");
        if let Some(bytes) = ssd.metadata(&name).await
            && let Ok((head, _)) = SegmentHead::from_suffix(key, size, bytes)
        {
            return Ok(head);
        }
        let from_blocks = |r| self.range_via_cache(url, key, size, r, false);
        if let Ok((head, suffix)) = SegmentHead::read_via(key, size, first_read, from_blocks).await
        {
            ssd.cache_metadata(&name, &suffix);
            return Ok(head);
        }
        if whole {
            let _permit = ssd.fill_slot().await;
            let bytes = self.index.store().read(key).await.map_err(missing)?;
            if bytes.len() as u64 != size {
                return Err(Error::Invalid(format!(
                    "{url}: size differs from the manifest"
                )));
            }
            let (head, suffix) = SegmentHead::from_suffix(key, size, bytes.clone())?;
            // The disk writes finish in the background; `SegmentCache::close` flushes them.
            self.cache.install(url, &bytes);
            ssd.cache_metadata(&name, &suffix);
            return Ok(head);
        }
        let with_store = |r| self.range_via_cache(url, key, size, r, true);
        let (head, suffix) = SegmentHead::read_via(key, size, first_read, with_store)
            .await
            .map_err(missing)?;
        ssd.cache_metadata(&name, &suffix);
        Ok(head)
    }

    /// A range of a segment from memory or the SSD tier, else (if `remote`) from the store.
    async fn range_via_cache(
        &self,
        url: &Arc<str>,
        key: &str,
        size: u64,
        range: std::ops::Range<u64>,
        remote: bool,
    ) -> Result<bytes::Bytes> {
        if let Some(b) = self.cache.cached(url, size, range.clone()).await {
            return Ok(bytes::Bytes::copy_from_slice(b.as_slice()));
        }
        if !remote {
            return Err(Error::NotFound(key.to_string()));
        }
        self.index.store().read_range(key, range).await
    }

    async fn read_dv(&self, k: &DvKey) -> Result<RoaringTreemap> {
        let Some(cache) = &self.config.segment_cache else {
            return dv::read(self.index.store(), &k.path, k.offset, k.len)
                .await
                .map_err(missing);
        };
        let size = u64::try_from(k.len)
            .map_err(|_| Error::Invalid("negative deletion vector length".into()))?;
        let key = format!("dv:{}:{}", k.offset, k.path);
        if size <= cache.disk_bytes()
            && let Some(bytes) = cache.read(&key, size, 0..size).await
        {
            return dv::decode(&bytes);
        }
        let bytes = dv::read_blob(self.index.store(), &k.path, k.offset, k.len)
            .await
            .map_err(missing)?;
        let deleted = dv::decode(&bytes)?;
        if size <= cache.disk_bytes() {
            cache.insert(&key, &bytes);
        }
        Ok(deleted)
    }

    /// Opens the Tantivy index over `inputs` on a blocking thread: opening reads the hotcache
    /// ranges synchronously, and a miss there blocks on a fetch.
    async fn build_searcher(&self, inputs: &[SegmentInput]) -> Result<Option<SnapshotSearcher>> {
        if inputs.is_empty() {
            return Ok(None);
        }
        let (store, cache, rt) = (
            self.index.store().clone(),
            self.cache.clone(),
            Handle::current(),
        );
        let inputs = inputs.to_vec();
        let searcher = crate::storage::spawn_blocking(move || -> Result<SnapshotSearcher> {
            let dir = SnapshotDirectory::new(&store, &cache, rt, &inputs)?;
            let index = Index::open(dir)?;
            schema::register_analyzer(&index);
            let fields = SpockSchema::new();
            check_schema(&index, &fields)?;
            let reader = index
                .reader_builder()
                .reload_policy(ReloadPolicy::Manual)
                .try_into()?;
            Ok(SnapshotSearcher::new(
                index,
                reader.searcher(),
                fields,
                store,
            ))
        })
        .await
        .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        Ok(Some(searcher))
    }

    /// Drops open segments and DVs that no view holds any more.
    fn prune(&self) {
        self.segments
            .lock()
            .unwrap()
            .retain(|_, s| Arc::strong_count(s) > 1);
        self.dvs
            .lock()
            .unwrap()
            .retain(|_, d| Arc::strong_count(d) > 1);
    }
}

/// A segment's schema must name the fields at the ids the reader uses.
fn check_schema(index: &Index, fields: &SpockSchema) -> Result<()> {
    let schema = index.schema();
    let same = [
        ("_id", fields.id),
        ("title", fields.title),
        ("body", fields.body),
        ("attrs", fields.attrs),
        ("_source", fields.source),
    ]
    .iter()
    .all(|(name, field)| schema.get_field(name).ok() == Some(*field));
    if same {
        Ok(())
    } else {
        Err(Error::Invalid(
            "segment schema is not the spock schema".into(),
        ))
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
