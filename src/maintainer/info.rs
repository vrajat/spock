//! Info: what an index holds: snapshots, live segments, the deleted ratio, and bytes by kind.

use serde::Serialize;

use crate::catalog::{IndexRef, Root, SpockCatalog};
use crate::format::analysis::{AnalysisReport, AnalyzerConfig};
use crate::format::deletes;
use crate::format::schema::{ANALYZER_PROPERTY, TIMESTAMP_PROPERTY, TimestampConfig};
use crate::maintainer::reach;
use crate::table::snapshot::{LAST_BATCH_ID, live_segments_at};
use crate::{Error, Result};

/// Reads an index's persisted [`AnalyzerConfig`] from its table metadata without opening any
/// segments, so an empty index still resolves its analysis.
pub async fn index_config(index: &IndexRef) -> Result<AnalyzerConfig> {
    let store = index.store();
    let catalog = SpockCatalog::new(Root::from_store(store.clone()));
    let (_, table) = catalog.head(index).await?;
    let md = table.metadata();
    AnalyzerConfig::from_property(md.properties().get(ANALYZER_PROPERTY).map(String::as_str))
        .map_err(|e| match e {
            Error::Invalid(message) => Error::Invalid(format!("{}: {message}", index.url())),
            other => other,
        })
}

/// Resolves the analyzer for `field` or an explicit `analyzer` override from an index's
/// persisted configuration and analyzes `input` with it. Only the index metadata is read, so
/// an empty index works.
pub async fn inspect_index(
    index: &IndexRef,
    field: Option<&str>,
    analyzer: Option<&str>,
    input: &str,
) -> Result<AnalysisReport> {
    index_config(index).await?.inspect(field, analyzer, input)
}

/// One snapshot of the table.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SnapshotInfo {
    pub id: i64,
    pub timestamp_ms: i64,
    /// `append`, `overwrite` or `replace`.
    pub operation: String,
    /// The batch a load committed; none for a merge.
    pub batch_id: Option<u64>,
}

/// One live segment of the current snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SegmentInfo {
    pub url: String,
    pub bytes: u64,
    /// Docs in the segment, deleted ones included.
    pub docs: u64,
    pub deleted: u64,
}

/// Bytes of the files that the table's snapshots reach, by kind.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct BytesByKind {
    pub segments: u64,
    pub deletes: u64,
    pub manifests: u64,
    pub metadata: u64,
}

/// What `spock info` reports.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct IndexInfo {
    pub url: String,
    /// The resolved analyzer configuration from `spock.analyzer`.
    pub analyzer: AnalyzerConfig,
    /// The timestamp field named by `spock.timestamp-field`, if the contract is set.
    pub timestamp_field: Option<String>,
    pub last_batch_id: Option<u64>,
    pub current_snapshot: Option<i64>,
    pub snapshots: Vec<SnapshotInfo>,
    pub segments: Vec<SegmentInfo>,
    /// Docs in the live segments, deleted ones included.
    pub docs: u64,
    pub deleted: u64,
    /// `deleted / docs`; 0 for an index with no docs.
    pub deleted_ratio: f64,
    pub bytes: BytesByKind,
}

/// Reads the head and reports on it: snapshots oldest first, the live segments with their
/// deleted-doc counts, and the sizes of every file that `reach` finds.
pub async fn info(index: &IndexRef) -> Result<IndexInfo> {
    let store = index.store();
    let catalog = SpockCatalog::new(Root::from_store(store.clone()));
    let (_, table) = catalog.head(index).await?;
    let md = table.metadata();
    let analyzer =
        AnalyzerConfig::from_property(md.properties().get(ANALYZER_PROPERTY).map(String::as_str))
            .map_err(|e| match e {
            Error::Invalid(message) => Error::Invalid(format!("{}: {message}", index.url())),
            other => other,
        })?;
    let timestamp =
        TimestampConfig::from_property(md.properties().get(TIMESTAMP_PROPERTY).map(String::as_str))
            .map_err(|e| match e {
                Error::Invalid(message) => Error::Invalid(format!("{}: {message}", index.url())),
                other => other,
            })?;

    let mut ordered: Vec<_> = md.snapshots().collect();
    ordered.sort_by_key(|s| s.sequence_number());
    let snapshots = ordered
        .into_iter()
        .map(|s| SnapshotInfo {
            id: s.snapshot_id(),
            timestamp_ms: s.timestamp_ms(),
            operation: s.summary().operation.as_str().to_string(),
            batch_id: s
                .summary()
                .additional_properties
                .get("spock.batch-id")
                .and_then(|b| b.parse().ok()),
        })
        .collect();

    let mut segments = vec![];
    if let Some(current) = md.current_snapshot() {
        for s in live_segments_at(&table, current).await? {
            let max_doc = u32::try_from(s.records)
                .map_err(|_| Error::Invalid(format!("{} has more than u32::MAX docs", s.path)))?;
            let deleted = match &s.delete {
                Some(d) => u64::from(
                    deletes::read(store, &d.path, d.offset, d.len, Some(max_doc))
                        .await?
                        .deleted,
                ),
                None => 0,
            };
            segments.push(SegmentInfo {
                url: s.path,
                bytes: s.size,
                docs: s.records,
                deleted,
            });
        }
    }
    segments.sort_by(|a, b| a.url.cmp(&b.url));
    let docs: u64 = segments.iter().map(|s| s.docs).sum();
    let deleted: u64 = segments.iter().map(|s| s.deleted).sum();

    let mut bytes = BytesByKind::default();
    for key in reach(index, &table).await? {
        let size = store
            .stat(&key)
            .await?
            .ok_or_else(|| Error::NotFound(store.url_of(&key)))?
            .size;
        let kind = if key.ends_with(".seg.puffin") {
            &mut bytes.segments
        } else if key.ends_with(".del.puffin") {
            &mut bytes.deletes
        } else if key.ends_with(".avro") {
            &mut bytes.manifests
        } else {
            &mut bytes.metadata
        };
        *kind += size;
    }
    Ok(IndexInfo {
        url: index.url(),
        analyzer,
        timestamp_field: timestamp.field().map(str::to_string),
        last_batch_id: md
            .properties()
            .get(LAST_BATCH_ID)
            .and_then(|b| b.parse().ok()),
        current_snapshot: md.current_snapshot().map(|s| s.snapshot_id()),
        snapshots,
        segments,
        docs,
        deleted,
        deleted_ratio: if docs == 0 {
            0.0
        } else {
            deleted as f64 / docs as f64
        },
        bytes,
    })
}
