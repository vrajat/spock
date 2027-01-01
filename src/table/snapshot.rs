//! Append, Overwrite and Replace snapshots, built by hand and committed through the root CAS.
//!
//! Each snapshot sets `first_row_id = next_row_id` and adds the new segments' docs as rows.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{SystemTime, UNIX_EPOCH};

use futures::{TryStreamExt, future::try_join_all};
use iceberg::expr::Reference;
use iceberg::spec::{
    DataContentType, DataFile, Datum, MAIN_BRANCH, ManifestContentType, ManifestEntryRef,
    ManifestFile, ManifestListWriter, ManifestWriter, ManifestWriterBuilder, Operation,
    PrimitiveType, Snapshot, SnapshotRef, SnapshotReference, SnapshotRetention, Summary, Type,
};
use iceberg::table::Table;
use roaring::RoaringTreemap;

use crate::catalog::{Head, IndexRef, SpockCatalog};
use crate::format::deletes;
use crate::storage::Counters;
use crate::{Error, Result};

/// Table property: the id of the last committed batch.
pub const LAST_BATCH_ID: &str = "spock.last-batch-id";

/// The batch an Append or Overwrite commits; it fills the snapshot summary.
#[derive(Clone, Debug)]
pub struct Batch {
    pub id: u64,
    pub upserts: u64,
    pub deletes: u64,
}

/// Where a segment's native delete lives: its `*.del.puffin` and the blob range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteRef {
    pub path: String,
    pub offset: i64,
    pub len: i64,
    pub records: u64,
}

/// A live segment of a snapshot: its file, where the suffix starts, and its current delete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveSegment {
    pub path: String,
    pub size: u64,
    /// Docs in the segment, deleted ones included.
    pub records: u64,
    /// Iceberg partition value for the data file.
    pub partition: iceberg::spec::Struct,
    /// Spec used by the manifest carrying the data file.
    pub partition_spec_id: i32,
    /// `split_offsets[0]` of the data file: where the segment's suffix starts.
    pub suffix_start: Option<u64>,
    pub delete: Option<DeleteRef>,
}

/// One base manifest and its live entries.
struct BaseManifest {
    file: ManifestFile,
    entries: Vec<ManifestEntryRef>,
}

/// Builds one snapshot on the head it read. A lost CAS is `Conflict`; the caller reads a
/// new head and builds again.
pub struct SnapshotBuilder<'a> {
    catalog: &'a SpockCatalog,
    index: &'a IndexRef,
    head: Head,
    table: Table,
    id: i64,
    uuid: uuid::Uuid,
    manifests: usize,
}

impl<'a> SnapshotBuilder<'a> {
    /// Reads the head of `index` as the base.
    pub async fn new(
        catalog: &'a SpockCatalog,
        index: &'a IndexRef,
    ) -> Result<SnapshotBuilder<'a>> {
        let (head, table) = catalog.head(index).await?;
        let uuid = uuid::Uuid::new_v4();
        Ok(SnapshotBuilder {
            catalog,
            index,
            head,
            table,
            id: (uuid.as_u64_pair().0 & i64::MAX as u64) as i64,
            uuid,
            manifests: 0,
        })
    }

    /// The id this builder's commit will give its snapshot.
    pub fn snapshot_id(&self) -> i64 {
        self.id
    }

    /// The base table.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Live segments of the base with their sizes and current native deletes.
    pub async fn live_segments(&self) -> Result<Vec<LiveSegment>> {
        let Some(snapshot) = self.table.metadata().current_snapshot() else {
            return Ok(vec![]);
        };
        live_segments_at(&self.table, snapshot).await
    }

    /// Live segments of the base and their current native delete.
    pub async fn live(&self) -> Result<BTreeMap<String, Option<DeleteRef>>> {
        Ok(self
            .live_segments()
            .await?
            .into_iter()
            .map(|s| (s.path, s.delete))
            .collect())
    }

    /// Adds `segments` (data file entries from `SegmentFile::data_file`) in a new manifest.
    pub async fn append(self, segments: Vec<DataFile>, batch: &Batch) -> Result<Table> {
        if segments.is_empty() {
            return Err(Error::Invalid("an append needs a segment".into()));
        }
        let base = self.base().await?;
        let (data, deletes) = split(base);
        let data = data.into_iter().map(|m| m.file).collect();
        let deletes = deletes.into_iter().map(|m| m.file).collect();
        self.finish(Operation::Append, data, segments, deletes, Some(batch))
            .await
    }

    /// Adds `segments` and deletes the doc ids in `deletes` (segment path → doc ids). A
    /// touched segment's new native delete is the union with its old one, which this snapshot
    /// removes. A segment that is not live is `Stale`; a doc id past a segment's `record_count`
    /// is `Invalid`.
    pub async fn overwrite(
        self,
        segments: Vec<DataFile>,
        deletes: BTreeMap<String, RoaringTreemap>,
        batch: &Batch,
    ) -> Result<Table> {
        let base = self.base().await?;
        let live = live_data_metadata(&base);
        let (data, old_deletes) = split(base);
        let old = deletes_by_segment(&old_deletes);
        let store = self.index.store();
        let mut delete_targets = vec![];
        for (segment, mut ids) in deletes {
            let Some(metadata) = live.get(&segment) else {
                return Err(Error::Stale(format!("{segment} is not a live segment")));
            };
            if let Some(max) = ids.max().filter(|m| m >= &metadata.records) {
                return Err(Error::Invalid(format!(
                    "{segment}: delete position {max} is not below its {} docs",
                    metadata.records
                )));
            }
            let max_doc = u32::try_from(metadata.records).map_err(|_| {
                Error::Invalid(format!(
                    "{segment}: {} docs exceed Tantivy's doc id range",
                    metadata.records
                ))
            })?;
            if let Some(entry) = old.get(&segment) {
                let old = deletes::read_entry(store, entry.data_file(), Some(max_doc)).await?;
                ids |= old.to_roaring()?;
            }
            delete_targets.push(deletes::DeleteTarget {
                segment,
                max_doc,
                deleted: ids,
                partition: metadata.partition.clone(),
                // The spec id belongs to the manifest carrying this data file; Iceberg
                // exposes it on the manifest file but not on DataFile itself.
                partition_spec_id: metadata.partition_spec_id,
            });
        }
        let new_deletes = if delete_targets.is_empty() {
            vec![]
        } else {
            let key = format!(
                "{}data/{}{}",
                self.index.prefix(),
                uuid::Uuid::new_v4(),
                deletes::DELETE_FILE_SUFFIX
            );
            deletes::write_delete_file_for_targets(store, &key, &delete_targets).await?
        };
        let touched = delete_targets.iter().map(|d| d.segment.clone()).collect();
        let data = data.into_iter().map(|m| m.file).collect();
        let mut this = self;
        let deletes = this
            .rewrite_deletes(old_deletes, &touched, new_deletes)
            .await?;
        this.finish(Operation::Overwrite, data, segments, deletes, Some(batch))
            .await
    }

    /// Replaces the `merged` segments with `segment` and drops their native deletes. `merged`
    /// maps each segment to the delete it was merged with; `Stale` if one is gone or changed.
    pub async fn replace(
        self,
        merged: &BTreeMap<String, Option<DeleteRef>>,
        segment: DataFile,
    ) -> Result<Table> {
        self.replace_with(merged, Some(segment)).await
    }

    /// Drops the fully deleted `merged` segments and their deletes with a Replace that adds no
    /// segment; the checks are those of [`SnapshotBuilder::replace`].
    pub async fn reclaim(self, merged: &BTreeMap<String, Option<DeleteRef>>) -> Result<Table> {
        self.replace_with(merged, None).await
    }

    async fn replace_with(
        mut self,
        merged: &BTreeMap<String, Option<DeleteRef>>,
        segment: Option<DataFile>,
    ) -> Result<Table> {
        let base = self.base().await?;
        let live = live_map(&base);
        for (path, delete) in merged {
            match live.get(path) {
                Some(current) if current == delete => {}
                Some(_) => return Err(Error::Stale(format!("{path} has a new delete"))),
                None => return Err(Error::Stale(format!("{path} is not a live segment"))),
            }
        }
        let merged: BTreeSet<String> = merged.keys().cloned().collect();
        let (data, old_deletes) = split(base);
        let mut kept = vec![];
        for m in data {
            let touches = m
                .entries
                .iter()
                .any(|e| merged.contains(e.data_file().file_path()));
            if !touches {
                kept.push(m.file);
                continue;
            }
            // Nothing left to keep: the manifest would be all Deleted, which no list carries.
            if m.entries
                .iter()
                .all(|e| merged.contains(e.data_file().file_path()))
            {
                continue;
            }
            let mut w = self.writer(true)?;
            for e in &m.entries {
                if merged.contains(e.data_file().file_path()) {
                    remove(&mut w, e)?;
                } else {
                    keep(&mut w, e)?;
                }
            }
            // Live entries carry their first row ids, so the rewrite takes no new ones.
            let mut file = w.write_manifest_file().await?;
            file.first_row_id = m.file.first_row_id;
            kept.push(file);
        }
        let deletes = self.rewrite_deletes(old_deletes, &merged, vec![]).await?;
        self.finish(
            Operation::Replace,
            kept,
            segment.into_iter().collect(),
            deletes,
            None,
        )
        .await
    }

    /// The current snapshot's manifests with their live entries; empty for a new index.
    async fn base(&self) -> Result<Vec<BaseManifest>> {
        let Some(snapshot) = self.table.metadata().current_snapshot() else {
            return Ok(vec![]);
        };
        load_manifests(&self.table, snapshot, None).await
    }

    /// Keeps the delete manifests as they are when nothing changes; otherwise writes one
    /// delete manifest without the deletes of `drop` and with `add`.
    async fn rewrite_deletes(
        &mut self,
        base: Vec<BaseManifest>,
        drop: &BTreeSet<String>,
        add: Vec<DataFile>,
    ) -> Result<Vec<ManifestFile>> {
        let dropped = |e: &ManifestEntryRef| {
            e.data_file()
                .referenced_data_file()
                .is_some_and(|s| drop.contains(&s))
        };
        if add.is_empty() && !base.iter().flat_map(|m| &m.entries).any(dropped) {
            return Ok(base.into_iter().map(|m| m.file).collect());
        }
        if add.is_empty() && base.iter().flat_map(|m| &m.entries).all(dropped) {
            return Ok(vec![]);
        }
        let mut w = self.writer(false)?;
        for e in base.iter().flat_map(|m| &m.entries) {
            if dropped(e) {
                remove(&mut w, e)?;
            } else {
                keep(&mut w, e)?;
            }
        }
        let seq = self.sequence_number();
        for d in add {
            w.add_file(d, seq)?;
        }
        Ok(vec![w.write_manifest_file().await?])
    }

    fn sequence_number(&self) -> i64 {
        self.table.metadata().last_sequence_number() + 1
    }

    /// A data or delete manifest writer at `metadata/<uuid>-m<n>.avro`.
    fn writer(&mut self, data: bool) -> Result<ManifestWriter> {
        let md = self.table.metadata();
        let location = format!(
            "{}/metadata/{}-m{}.avro",
            md.location(),
            self.uuid,
            self.manifests
        );
        self.manifests += 1;
        let builder = ManifestWriterBuilder::new(
            self.catalog.file_io().new_output(location)?,
            Some(self.id),
            md.current_schema().clone(),
            md.default_partition_spec().as_ref().clone(),
        );
        Ok(if data {
            builder.build_v3_data()
        } else {
            builder.build_v3_deletes()
        })
    }

    /// Writes the new data manifest and the manifest list, then commits the snapshot.
    async fn finish(
        mut self,
        operation: Operation,
        mut data: Vec<ManifestFile>,
        segments: Vec<DataFile>,
        deletes: Vec<ManifestFile>,
        batch: Option<&Batch>,
    ) -> Result<Table> {
        let seq = self.sequence_number();
        let md = self.table.metadata().clone();
        let first_row_id = md.next_row_id();
        let added_rows: u64 = segments.iter().map(|s| s.record_count()).sum();
        let added_files = segments.len();
        if !segments.is_empty() {
            let mut w = self.writer(true)?;
            for s in segments {
                w.add_file(s, seq)?;
            }
            data.push(w.write_manifest_file().await?);
        }

        // A manifest with no live entry (only Deleted ones) adds nothing to this snapshot or any
        // later one: leave it out of the list. A count that is unknown keeps the manifest.
        let dead = |m: &ManifestFile| live_files(m) == Some(0);
        data.retain(|m| !dead(m));
        let deletes: Vec<ManifestFile> = deletes.into_iter().filter(|m| !dead(m)).collect();

        let file_io = self.catalog.file_io();
        let list = format!(
            "{}/metadata/snap-{}-{}.avro",
            md.location(),
            self.id,
            self.uuid
        );
        let parent = md.current_snapshot().map(|s| s.snapshot_id());
        let output = file_io.new_output(&list)?.writer().await?;
        let mut lw = ManifestListWriter::v3(output, self.id, parent, seq, Some(first_row_id));
        let segment_count = count_files(&data);
        let total_records: u64 = data.iter().map(live_rows).sum();
        let total_delete_files = count_files(&deletes);
        lw.add_manifests(data.into_iter().chain(deletes))?;
        if lw.next_row_id() != Some(first_row_id + added_rows) {
            return Err(Error::Invalid(format!(
                "manifest list assigns row ids up to {:?}, expected {}",
                lw.next_row_id(),
                first_row_id + added_rows
            )));
        }
        lw.close().await?;

        let mut summary = HashMap::from([
            ("spock.segments".into(), segment_count.to_string()),
            ("added-data-files".into(), added_files.to_string()),
            ("total-records".into(), total_records.to_string()),
            ("total-delete-files".into(), total_delete_files.to_string()),
        ]);
        let mut properties = HashMap::new();
        if let Some(b) = batch {
            summary.insert("spock.batch-id".into(), b.id.to_string());
            summary.insert("spock.upserts".into(), b.upserts.to_string());
            summary.insert("spock.deletes".into(), b.deletes.to_string());
            properties.insert(LAST_BATCH_ID.to_string(), b.id.to_string());
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| Error::Invalid(e.to_string()))?
            .as_millis() as i64;
        let snapshot = Snapshot::builder()
            .with_snapshot_id(self.id)
            .with_parent_snapshot_id(parent)
            .with_sequence_number(seq)
            .with_timestamp_ms(now.max(md.last_updated_ms()))
            .with_manifest_list(list)
            .with_summary(Summary {
                operation,
                additional_properties: summary,
            })
            .with_schema_id(md.current_schema_id())
            .with_row_range(first_row_id, added_rows)
            .build();
        let base_location = self.head.pointer.metadata_location.clone();
        let metadata = md
            .into_builder(Some(base_location))
            .set_properties(properties)?
            .add_snapshot(snapshot)?
            .set_ref(
                MAIN_BRANCH,
                SnapshotReference::new(self.id, SnapshotRetention::branch(None, None, None)),
            )?
            .build()?
            .metadata;
        self.catalog.commit(self.index, &self.head, metadata).await
    }
}

/// The manifest list of `snapshot` (one round), then its manifests in parallel (one round).
async fn load_manifests(
    table: &Table,
    snapshot: &SnapshotRef,
    counters: Option<&Counters>,
) -> Result<Vec<BaseManifest>> {
    let reader = table.manifest_list_reader(snapshot);
    let list = metadata_round(counters, reader.load()).await?;
    let manifests = try_join_all(list.entries().iter().map(|file| async move {
        let manifest = table.manifest_reader().read(file).await?;
        let entries = manifest
            .entries()
            .iter()
            .filter(|e| e.is_alive())
            .cloned()
            .collect();
        Ok::<_, Error>(BaseManifest {
            file: file.clone(),
            entries,
        })
    }));
    metadata_round(counters, manifests).await
}

async fn metadata_round<T>(counters: Option<&Counters>, load: impl Future<Output = T>) -> T {
    match counters {
        Some(counters) => counters.count_rounds(1, load).await,
        None => load.await,
    }
}

/// The live segments of `snapshot` with their native deletes. A delete without a blob range is
/// `Invalid`.
pub async fn live_segments_at(table: &Table, snapshot: &SnapshotRef) -> Result<Vec<LiveSegment>> {
    live_segments_at_counted(table, snapshot, None).await
}

/// Plans candidate data-file paths for an inclusive millisecond timestamp interval.
/// `None` means that the table cannot safely use this planner and the caller should scan its
/// normal live-file list. Iceberg's inclusive metrics evaluator retains files with unknown
/// bounds, so this allowlist only removes files proven not to overlap the interval.
pub(crate) async fn timestamp_candidate_paths(
    table: &Table,
    snapshot: &SnapshotRef,
    timestamp_field: &str,
    lower_ms: Option<i64>,
    upper_ms: Option<i64>,
) -> Result<Option<BTreeSet<String>>> {
    if lower_ms.is_none() && upper_ms.is_none() {
        return Ok(None);
    }
    let Some(field) = table
        .metadata()
        .current_schema()
        .field_by_name(timestamp_field)
    else {
        return Ok(None);
    };
    if field.field_type.as_ref() != &Type::Primitive(PrimitiveType::Timestamptz) {
        return Ok(None);
    }

    let micros = |ms: i64| ms.checked_mul(1_000);
    let mut predicate = None;
    if let Some(ms) = lower_ms {
        let Some(value) = micros(ms) else {
            return Ok(None);
        };
        predicate = Some(
            Reference::new(timestamp_field)
                .greater_than_or_equal_to(Datum::timestamptz_micros(value)),
        );
    }
    if let Some(ms) = upper_ms {
        let Some(value) = micros(ms) else {
            return Ok(None);
        };
        let upper =
            Reference::new(timestamp_field).less_than_or_equal_to(Datum::timestamptz_micros(value));
        predicate = Some(match predicate {
            Some(lower) => lower.and(upper),
            None => upper,
        });
    }
    let Some(predicate) = predicate else {
        return Ok(None);
    };

    let scan = table
        .scan()
        .snapshot_id(snapshot.snapshot_id())
        .with_filter(predicate)
        .build()?;
    let paths = scan
        .plan_files()
        .await?
        .map_ok(|task| task.data_file_path().to_string())
        .try_collect::<BTreeSet<_>>()
        .await?;
    Ok(Some(paths))
}

pub(crate) async fn live_segments_at_counted(
    table: &Table,
    snapshot: &SnapshotRef,
    counters: Option<&Counters>,
) -> Result<Vec<LiveSegment>> {
    let base = load_manifests(table, snapshot, counters).await?;
    let deletes = deletes_by_segment(&base);
    base.iter()
        .flat_map(|m| m.entries.iter().map(move |e| (m.file.partition_spec_id, e)))
        .filter(|(_, e)| e.data_file().content_type() == DataContentType::Data)
        .map(|(partition_spec_id, e)| {
            let f = e.data_file();
            let path = f.file_path().to_string();
            let delete = match deletes.get(&path) {
                None => None,
                Some(d) => {
                    let d = d.data_file();
                    let (Some(offset), Some(len)) = (d.content_offset(), d.content_size_in_bytes())
                    else {
                        return Err(Error::Invalid(format!(
                            "{} has no delete range",
                            d.file_path()
                        )));
                    };
                    Some(DeleteRef {
                        path: d.file_path().to_string(),
                        offset,
                        len,
                        records: d.record_count(),
                    })
                }
            };
            let suffix_start = f
                .split_offsets()
                .and_then(|o| o.first())
                .and_then(|o| u64::try_from(*o).ok());
            Ok(LiveSegment {
                path,
                size: f.file_size_in_bytes(),
                records: f.record_count(),
                partition: f.partition().clone(),
                partition_spec_id,
                suffix_start,
                delete,
            })
        })
        .collect()
}

fn split(base: Vec<BaseManifest>) -> (Vec<BaseManifest>, Vec<BaseManifest>) {
    base.into_iter()
        .partition(|m| m.file.content == ManifestContentType::Data)
}

fn live_map(base: &[BaseManifest]) -> BTreeMap<String, Option<DeleteRef>> {
    // Data entries have no referenced data file, so this sees only the native deletes.
    let deletes = deletes_by_segment(base);
    live_segments(base)
        .into_iter()
        .map(|s| {
            let delete = deletes.get(&s).map(|e| {
                let d = e.data_file();
                DeleteRef {
                    path: d.file_path().to_string(),
                    offset: d.content_offset().unwrap_or(-1),
                    len: d.content_size_in_bytes().unwrap_or(-1),
                    records: d.record_count(),
                }
            });
            (s, delete)
        })
        .collect()
}

struct LiveDataMetadata {
    records: u64,
    partition: iceberg::spec::Struct,
    partition_spec_id: i32,
}

/// Live data-file metadata needed to validate and write matching position deletes.
fn live_data_metadata(base: &[BaseManifest]) -> BTreeMap<String, LiveDataMetadata> {
    base.iter()
        .flat_map(|m| {
            m.entries
                .iter()
                .filter(|e| e.data_file().content_type() == DataContentType::Data)
                .map(move |e| (e, m.file.partition_spec_id))
        })
        .map(|(e, partition_spec_id)| {
            let data_file = e.data_file();
            (
                data_file.file_path().to_string(),
                LiveDataMetadata {
                    records: data_file.record_count(),
                    partition: data_file.partition().clone(),
                    partition_spec_id,
                },
            )
        })
        .collect()
}

fn live_segments(base: &[BaseManifest]) -> BTreeSet<String> {
    base.iter()
        .flat_map(|m| &m.entries)
        .filter(|e| e.data_file().content_type() == DataContentType::Data)
        .map(|e| e.data_file().file_path().to_string())
        .collect()
}

fn deletes_by_segment(deletes: &[BaseManifest]) -> BTreeMap<String, ManifestEntryRef> {
    deletes
        .iter()
        .flat_map(|m| &m.entries)
        .filter_map(|e| Some((e.data_file().referenced_data_file()?, e.clone())))
        .collect()
}

/// Live (Added or Existing) files in a manifest; `None` if its counts are not known.
fn live_files(m: &ManifestFile) -> Option<u64> {
    Some(u64::from(m.added_files_count? + m.existing_files_count?))
}

/// Rows in the live files of a manifest.
fn live_rows(m: &ManifestFile) -> u64 {
    m.added_rows_count.unwrap_or(0) + m.existing_rows_count.unwrap_or(0)
}

/// Live data files in `manifests`, from their counts.
fn count_files(manifests: &[ManifestFile]) -> u64 {
    manifests
        .iter()
        .map(|m| (m.added_files_count.unwrap_or(0) + m.existing_files_count.unwrap_or(0)) as u64)
        .sum()
}

fn keep(w: &mut ManifestWriter, e: &ManifestEntryRef) -> Result<()> {
    let (snapshot_id, seq) = entry_ids(e)?;
    w.add_existing_file(
        e.data_file().clone(),
        snapshot_id,
        seq,
        e.file_sequence_number,
    )?;
    Ok(())
}

fn remove(w: &mut ManifestWriter, e: &ManifestEntryRef) -> Result<()> {
    let (_, seq) = entry_ids(e)?;
    w.add_delete_file(e.data_file().clone(), seq, e.file_sequence_number)?;
    Ok(())
}

fn entry_ids(e: &ManifestEntryRef) -> Result<(i64, i64)> {
    match (e.snapshot_id(), e.sequence_number()) {
        (Some(s), Some(q)) => Ok((s, q)),
        _ => Err(Error::Invalid(format!(
            "{}: manifest entry without snapshot id or sequence number",
            e.data_file().file_path()
        ))),
    }
}
