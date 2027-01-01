//! Merge: pick live segments, download them with their native `.del` files, merge them with
//! Tantivy (deleted docs are dropped), upload the result and commit a Replace snapshot.
//!
//! The heap and the merge rounds follow `build_segment`: at most `MERGE_FANIN` segments per merge.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use iceberg::spec::DataFile;
use tantivy::Index;
use tantivy::indexer::NoMergePolicy;
use tokio::io::AsyncWriteExt;

use crate::catalog::{IndexRef, Root, SpockCatalog};
use crate::failpoint::Failpoint;
use crate::format::analysis::AnalyzerConfig;
use crate::format::deletes;
use crate::format::schema::{
    self, ANALYZER_PROPERTY, SpockSchema, TIMESTAMP_PROPERTY, TimestampConfig,
};
use crate::format::segment::{
    self, DEFAULT_FIRST_READ, MERGE_FANIN, SegmentHead, SegmentMeta, arena_bytes,
};
use crate::index::directory::DELETE_OPSTAMP;
use crate::maintainer::merge_policy::{self, MergePolicyConfig};
use crate::maintainer::tokens;
use crate::table::settle::settle;
use crate::table::snapshot::{DeleteRef, LiveSegment, SnapshotBuilder};
use crate::{Error, Result};

/// A step of a merge, where a [`MergeFailpoint`] can act.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeStep {
    /// After the segment is uploaded and before the Replace commit.
    MergeBeforeCommit,
    /// After a successful Replace commit, as if the response was lost.
    MergeAfterCommit,
}

/// Failpoint configured for a merge step.
pub type MergeFailpoint = Failpoint<MergeStep>;

/// Merge settings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MergeMode {
    /// Merge policy on partitioned tables; preserve full compaction on unpartitioned tables.
    #[default]
    Auto,
    /// Select one policy batch.
    Log,
    /// Merge all live segments (one partition at a time for partitioned tables).
    Full,
}

#[derive(Clone, Debug)]
pub struct MergeConfig {
    /// How live segments are selected.
    pub mode: MergeMode,
    /// Policy settings used by `Log` and partitioned `Auto` mode.
    pub policy: MergePolicyConfig,
    /// Tantivy heap of the merge; at least 46, like the writer's.
    pub heap_mib: usize,
    /// A single segment is merged only when more than this share of its docs is deleted.
    /// With several live segments, all of them are merged.
    pub deleted_ratio: f64,
    /// Most merge attempts: the first and the restarts after `Stale`.
    pub max_attempts: u32,
    /// Most Replace commits per attempt: the first and the rebases after `Conflict`.
    pub max_commit_attempts: u32,
    /// Where segments are downloaded and merged; the system temp dir if `None`.
    pub temp_dir: Option<PathBuf>,
    /// Test hook.
    pub failpoint: Option<MergeFailpoint>,
}

impl Default for MergeConfig {
    fn default() -> Self {
        MergeConfig {
            mode: MergeMode::Auto,
            policy: MergePolicyConfig::default(),
            heap_mib: 256,
            deleted_ratio: 0.10,
            max_attempts: 5,
            max_commit_attempts: 32,
            temp_dir: None,
            failpoint: None,
        }
    }
}

/// What a merge did. Nothing was merged when `merged` is empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MergeReport {
    /// URLs of the segments that were replaced.
    pub merged: Vec<String>,
    /// URL of the merged segment.
    pub segment: Option<String>,
    /// Id of the Replace snapshot.
    pub snapshot_id: Option<i64>,
    /// Docs in the merged segment.
    pub live_docs: u64,
    /// Deleted docs that the merge dropped.
    pub dropped_docs: u64,
    /// Merge attempts: 1 plus the restarts.
    pub attempts: u32,
}

/// The segments picked, as they were when picked.
struct Picked {
    segments: Vec<LiveSegment>,
    /// The suffix of each segment, in the same order.
    heads: Vec<SegmentHead>,
    /// The `merged → delete file` map that `replace` checks.
    map: BTreeMap<String, Option<DeleteRef>>,
    /// Every doc is deleted: the segments are dropped and nothing replaces them.
    reclaim: bool,
    /// Deleted docs in the picked segments.
    deleted: u64,
}

/// Merges the segments of one index.
pub struct Merger {
    index: IndexRef,
    catalog: SpockCatalog,
    config: MergeConfig,
}

impl Merger {
    pub fn new(index: &IndexRef, config: MergeConfig) -> Merger {
        let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
        Merger {
            index: index.clone(),
            catalog,
            config,
        }
    }

    /// Merges the live segments if there is more than one or enough docs are deleted.
    /// A `Conflict` rebuilds the Replace on the new head with the same map; `Stale` (a merged
    /// segment got a new delete file or is gone) starts over, up to `max_attempts`.
    pub async fn merge(&self) -> Result<MergeReport> {
        arena_bytes(self.config.heap_mib)?;
        for attempt in 1..=self.config.max_attempts {
            let builder = SnapshotBuilder::new(&self.catalog, &self.index).await?;
            let properties = builder.table().metadata().properties();
            let analyzers = AnalyzerConfig::from_property(
                properties.get(ANALYZER_PROPERTY).map(String::as_str),
            )?;
            let timestamp = TimestampConfig::from_property(
                properties.get(TIMESTAMP_PROPERTY).map(String::as_str),
            )?;
            let timestamp_metrics = segment::timestamp_metrics_enabled(
                builder.table().metadata().current_schema(),
                &timestamp,
            );
            let Some(picked) = self.pick(&builder).await? else {
                return Ok(MergeReport {
                    attempts: attempt,
                    ..MergeReport::default()
                });
            };
            if picked.reclaim {
                match self.commit(builder, &picked.map, None).await {
                    Ok(snapshot_id) => {
                        return Ok(MergeReport {
                            merged: picked.map.into_keys().collect(),
                            snapshot_id: Some(snapshot_id),
                            dropped_docs: picked.deleted,
                            attempts: attempt,
                            ..MergeReport::default()
                        });
                    }
                    Err(Error::Stale(_)) => continue,
                    Err(e) => return Err(e),
                }
            }
            let (built, dropped) = self
                .build(&picked, &analyzers, &timestamp, timestamp_metrics)
                .await?;
            let store = self.index.store();
            let key = format!(
                "{}data/{}.seg.puffin",
                self.index.prefix(),
                uuid::Uuid::new_v4()
            );
            let file = segment::write_segment(store, &key, &built).await?;
            let live_docs = u64::from(built.meta.max_doc);
            let timestamp_bounds = built.timestamp_bounds;
            tokio::task::spawn_blocking(move || drop(built))
                .await
                .map_err(join_error)?;
            let url = store.url_of(&key);
            let source = picked
                .segments
                .first()
                .ok_or_else(|| Error::Invalid("empty merge pick".into()))?;
            let data_file = file.data_file_with_partition_struct_and_bounds(
                &url,
                source.partition_spec_id,
                source.partition.clone(),
                timestamp_bounds.filter(|_| timestamp_metrics),
            )?;
            self.hit(MergeStep::MergeBeforeCommit).await?;
            match self.commit(builder, &picked.map, Some(&data_file)).await {
                Ok(snapshot_id) => {
                    return Ok(MergeReport {
                        merged: picked.map.into_keys().collect(),
                        segment: Some(url),
                        snapshot_id: Some(snapshot_id),
                        live_docs,
                        dropped_docs: dropped,
                        attempts: attempt,
                    });
                }
                Err(Error::Stale(_)) => {
                    // The merged segment was never referenced; remove it now.
                    store.delete(&key).await?;
                }
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    /// Commits the Replace on `builder`'s head; after `Conflict`, on each new head with the
    /// same map. An unclear error is settled by reading the root for this snapshot id, as the
    /// writer does: found means committed, an unmoved root means the error stands, another
    /// commit means a rebase. Returns the snapshot id.
    async fn commit(
        &self,
        mut builder: SnapshotBuilder<'_>,
        map: &BTreeMap<String, Option<DeleteRef>>,
        file: Option<&DataFile>,
    ) -> Result<i64> {
        for _ in 0..self.config.max_commit_attempts {
            let id = builder.snapshot_id();
            let base_location = builder.table().metadata_location().map(String::from);
            let result = match file {
                Some(f) => builder.replace(map, f.clone()).await,
                None => builder.reclaim(map).await,
            };
            let result = match result {
                Ok(_) => self.hit(MergeStep::MergeAfterCommit).await,
                Err(e) => Err(e),
            };
            match result {
                Ok(()) => return Ok(id),
                Err(e @ Error::Stale(_)) => return Err(e),
                Err(e) => {
                    if settle(&self.catalog, &self.index, e, base_location.as_deref(), id)
                        .await?
                        .is_some()
                    {
                        return Ok(id);
                    }
                    builder = SnapshotBuilder::new(&self.catalog, &self.index).await?;
                }
            }
        }
        Err(Error::Conflict)
    }

    /// Acts on the failpoint if it is set for `step` and has not fired.
    async fn hit(&self, step: MergeStep) -> Result<()> {
        match &self.config.failpoint {
            Some(fp) => fp.hit(step).await,
            None => Ok(()),
        }
    }

    /// Picks the segments to merge, or `None` when there is nothing to do: one
    /// segment with few deleted docs, or no segment. When every doc is deleted the pick is a
    /// reclaim: the segments go and no segment is added.
    async fn pick(&self, builder: &SnapshotBuilder<'_>) -> Result<Option<Picked>> {
        let segments = builder.live_segments().await?;
        let default_spec_id = builder
            .table()
            .metadata()
            .default_partition_spec()
            .spec_id();
        if segments
            .iter()
            .any(|segment| segment.partition_spec_id != default_spec_id)
        {
            return Err(Error::Unsupported(format!(
                "merge does not support partition spec evolution (default spec {default_spec_id})"
            )));
        }
        let partitioned = segments.iter().any(|s| !s.partition.fields().is_empty());
        let candidates = match (self.config.mode, partitioned) {
            (MergeMode::Full, false) | (MergeMode::Auto, false) => segments.clone(),
            (MergeMode::Full, true) => full_partition_batch(&segments),
            (MergeMode::Auto, true) | (MergeMode::Log, _) => {
                merge_policy::select_merge_candidates(&segments, &self.config.policy)
            }
        };
        if candidates.is_empty() {
            return Ok(None);
        }
        let first = &candidates[0];
        if candidates.iter().any(|s| {
            s.partition_spec_id != first.partition_spec_id || s.partition != first.partition
        }) {
            return Err(Error::Invalid(
                "merge selection contains more than one Iceberg partition".into(),
            ));
        }
        let map: BTreeMap<_, _> = candidates
            .iter()
            .map(|s| (s.path.clone(), s.delete.clone()))
            .collect();
        let segments = candidates;
        let metadata_total = segments.iter().map(|s| s.records).sum::<u64>();
        let metadata_deleted = segments
            .iter()
            .filter_map(|s| s.delete.as_ref())
            .map(|d| d.records)
            .sum::<u64>();
        let wanted = match (self.config.mode, partitioned, segments.len()) {
            (MergeMode::Full | MergeMode::Log, _, n) => n > 1 || metadata_deleted > 0,
            (_, true, _) => segments.len() > 1 || metadata_deleted > 0,
            (_, false, 0) => false,
            (_, false, 1) => {
                metadata_deleted as f64 > self.config.deleted_ratio * metadata_total as f64
                    && metadata_deleted > 0
            }
            (_, false, _) => true,
        };
        if !wanted {
            return Ok(None);
        }
        if segments
            .iter()
            .any(|s| s.delete.as_ref().is_some_and(|d| d.records > s.records))
        {
            return Err(Error::Invalid(
                "delete count exceeds segment record count".into(),
            ));
        }
        let store = self.index.store();
        let mut total = 0u64;
        let mut deleted = 0u64;
        let mut heads = vec![];
        for s in &segments {
            let head = open_head(&self.index, s).await?;
            let max_doc = head.meta.max_doc;
            if u64::from(max_doc) != s.records {
                return Err(Error::Invalid(format!(
                    "{}: segment header has {max_doc} docs, manifest has {}",
                    s.path, s.records
                )));
            }
            total += u64::from(max_doc);
            heads.push(head);
            if let Some(d) = &s.delete {
                let actual = deletes::read(store, &d.path, d.offset, d.len, Some(max_doc)).await?;
                if u64::from(actual.deleted) != d.records {
                    return Err(Error::Invalid(format!(
                        "{}: delete file has {} deleted docs, manifest has {}",
                        d.path, actual.deleted, d.records
                    )));
                }
                deleted += u64::from(actual.deleted);
            }
        }
        Ok(Some(Picked {
            segments,
            heads,
            map,
            reclaim: deleted >= total,
            deleted,
        }))
    }

    /// Downloads the picked segments with their `.del` files, merges them, and returns the
    /// merged segment and the number of deleted docs it dropped.
    async fn build(
        &self,
        picked: &Picked,
        analyzers: &AnalyzerConfig,
        timestamp: &TimestampConfig,
        timestamp_metrics: bool,
    ) -> Result<(segment::BuiltSegment, u64)> {
        let fields = SpockSchema::with_analyzers_and_timestamp(analyzers, timestamp);
        for head in &picked.heads {
            schema::check_schema_json(&head.meta.schema, &fields, analyzers)?;
        }
        let dir = match &self.config.temp_dir {
            Some(parent) => tempfile::TempDir::new_in(parent)?,
            None => tempfile::TempDir::new()?,
        };
        let store = self.index.store();
        let mut listed = vec![];
        let mut with_deletes = BTreeSet::new();
        let mut dropped = 0;
        for (s, head) in picked.segments.iter().zip(&picked.heads) {
            let key = store.key_of(&s.path)?;
            for (name, range) in &head.files {
                let mut out = tokio::fs::File::create(dir.path().join(name)).await?;
                let mut at = range.start;
                while at < range.end {
                    let end = (at + (1 << 20)).min(range.end);
                    out.write_all(&store.read_range(key, at..end).await?)
                        .await?;
                    at = end;
                }
                out.flush().await?;
            }
            let mut count = 0;
            if let Some(d) = &s.delete {
                let delete =
                    deletes::read(store, &d.path, d.offset, d.len, Some(head.meta.max_doc)).await?;
                if delete.max_doc != head.meta.max_doc {
                    return Err(Error::Invalid(format!(
                        "{}: delete file has {} docs, segment has {}",
                        s.path, delete.max_doc, head.meta.max_doc
                    )));
                }
                let name = format!("{}.{DELETE_OPSTAMP}.del", head.meta.segment_id);
                tokio::fs::write(dir.path().join(name), delete.bytes.as_slice()).await?;
                count = delete.deleted;
                dropped += u64::from(delete.deleted);
                with_deletes.insert(head.meta.segment_id.clone());
            }
            listed.push((head.meta.clone(), count));
        }
        let refs: Vec<(&SegmentMeta, u32)> = listed.iter().map(|(m, c)| (m, *c)).collect();
        let mut meta: serde_json::Value = serde_json::from_slice(
            &SegmentMeta::index_meta_json_with_deletes(&refs, DELETE_OPSTAMP)?,
        )?;
        // The index opstamp must not be below its segments' delete opstamp.
        meta["opstamp"] = DELETE_OPSTAMP.into();
        tokio::fs::write(dir.path().join("meta.json"), serde_json::to_vec(&meta)?).await?;

        let heap_mib = self.config.heap_mib;
        let analyzers = analyzers.clone();
        let timestamp = timestamp.clone();
        let expected = listed
            .iter()
            .map(|(m, c)| u64::from(m.max_doc) - u64::from(*c))
            .sum::<u64>();
        let built = tokio::task::spawn_blocking(move || {
            merge_dir(
                dir,
                &with_deletes,
                heap_mib,
                &analyzers,
                &timestamp,
                timestamp_metrics,
            )
        })
        .await
        .map_err(join_error)??;
        if u64::from(built.meta.max_doc) != expected {
            return Err(Error::Invalid(format!(
                "merged segment has {} docs, expected {expected}",
                built.meta.max_doc
            )));
        }
        Ok((built, dropped))
    }
}

/// Reads the suffix of a live segment.
async fn open_head(index: &IndexRef, s: &LiveSegment) -> Result<SegmentHead> {
    let store = index.store();
    let first = s
        .suffix_start
        .map_or(DEFAULT_FIRST_READ, |at| s.size.saturating_sub(at))
        .min(s.size);
    SegmentHead::read(store, store.key_of(&s.path)?, s.size, first).await
}

/// Full mode still merges one partition at a time and obeys the memory-bounded fan-in.
/// Skip clean singleton partitions so they cannot starve a later partition that can merge.
fn full_partition_batch(segments: &[LiveSegment]) -> Vec<LiveSegment> {
    let mut partitions: Vec<Vec<&LiveSegment>> = Vec::new();
    for segment in segments {
        if let Some(partition) = partitions.iter_mut().find(|partition| {
            partition.first().is_some_and(|first| {
                first.partition_spec_id == segment.partition_spec_id
                    && first.partition == segment.partition
            })
        }) {
            partition.push(segment);
        } else {
            partitions.push(vec![segment]);
        }
    }
    for mut partition in partitions {
        if partition.len() < 2 && partition[0].delete.is_none() {
            continue;
        }
        partition.truncate(MERGE_FANIN);
        return partition.into_iter().cloned().collect();
    }
    Vec::new()
}

/// Merges every segment of the Tantivy index in `dir` into one, in rounds of `MERGE_FANIN`.
/// A segment with deletes is merged even alone, which drops its deleted docs.
fn merge_dir(
    dir: tempfile::TempDir,
    with_deletes: &BTreeSet<String>,
    heap_mib: usize,
    analyzers: &AnalyzerConfig,
    timestamp: &TimestampConfig,
    timestamp_metrics: bool,
) -> Result<segment::BuiltSegment> {
    let index = Index::open_in_dir(dir.path())?;
    analyzers.register(&index)?;
    let fields = SpockSchema::with_analyzers_and_timestamp(analyzers, timestamp);
    schema::check_schema(&index.schema(), &fields, analyzers)?;
    let mut writer =
        index.writer_with_num_threads::<tantivy::TantivyDocument>(1, arena_bytes(heap_mib)?)?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    let mut ids = index.searchable_segment_ids()?;
    let flushed = ids.len();
    // Exact live token totals of the inputs, for the merges that drop deleted docs (see `tokens`).
    let exact = if with_deletes.is_empty() {
        None
    } else {
        Some(tokens::live_totals(&index, analyzers)?)
    };
    let mut first = true;
    while ids.len() > 1 || (first && !with_deletes.is_empty()) {
        for chunk in ids.chunks(MERGE_FANIN) {
            let deletes = first
                && chunk
                    .iter()
                    .any(|id| with_deletes.contains(&id.uuid_string()));
            if chunk.len() > 1 || deletes {
                let merged = writer.merge(chunk).wait()?;
                if let (true, Some(exact), Some(merged)) = (deletes, &exact, merged) {
                    let parts = chunk
                        .iter()
                        .map(|id| {
                            exact.get(id).copied().ok_or_else(|| {
                                Error::Invalid(format!("no token totals for {}", id.uuid_string()))
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    // `None`: an input merged before totals were exact; Tantivy's estimate stands.
                    if let Some(parts) = parts.into_iter().collect::<Option<Vec<_>>>() {
                        tokens::patch(&index, dir.path(), &merged, tokens::sum(parts))?;
                    }
                }
            }
        }
        first = false;
        ids = index.searchable_segment_ids()?;
    }
    writer.wait_merging_threads()?;
    let mut built = segment::finish_segment(dir, &index, flushed, analyzers)?;
    if timestamp_metrics && let Some(name) = timestamp.field() {
        let reader = index.reader()?;
        let searcher = reader.searcher();
        let [segment] = searcher.segment_readers() else {
            return Err(Error::Invalid(format!(
                "expected one segment, got {}",
                searcher.segment_readers().len()
            )));
        };
        let column = segment.fast_fields().date(name)?;
        let mut bounds: Option<(i64, i64)> = None;
        for doc in 0..built.meta.max_doc {
            for value in column.values_for_doc(doc) {
                let micros = value.into_timestamp_micros();
                bounds = Some(match bounds {
                    Some((min, max)) => (min.min(micros), max.max(micros)),
                    None => (micros, micros),
                });
            }
        }
        built.timestamp_bounds = bounds;
    }
    Ok(built)
}

fn join_error(e: tokio::task::JoinError) -> Error {
    Error::Io(std::io::Error::other(e))
}
