//! P1.4: native delete files and the Append, Overwrite and Replace snapshots.

use std::collections::{BTreeMap, HashMap};

use futures::TryStreamExt;
use iceberg::puffin::PuffinReader;
use iceberg::spec::{DataContentType, DataFile, NestedField, PrimitiveType, Schema, Type};
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableCreation};
use roaring::RoaringTreemap;
use tantivy::directory::{FileSlice, footer::Footer};
use tempfile::TempDir;

use spock::catalog::{IndexRef, Root, SpockCatalog};
use spock::format::deletes;
use spock::format::schema::Doc;
use spock::format::segment::{self, BuildConfig, META_BLOB};
use spock::table::snapshot::{Batch, DeleteRef, LAST_BATCH_ID, SnapshotBuilder};

fn schema() -> Schema {
    let field = |id, name| NestedField::optional(id, name, Type::Primitive(PrimitiveType::String));
    Schema::builder()
        .with_fields(vec![
            field(1, "id").into(),
            field(2, "title").into(),
            field(3, "body").into(),
            field(4, "url").into(),
        ])
        .build()
        .unwrap()
}

fn docs(prefix: &str, n: usize) -> impl Iterator<Item = spock::Result<Doc>> {
    let prefix = prefix.to_string();
    (0..n).map(move |i| {
        Ok(Doc {
            id: format!("{prefix}-{i}"),
            title: format!("title {prefix} {i}"),
            body: format!("body of {prefix} number {i} with a few words"),
            url: None,
            fields: BTreeMap::new(),
            timestamp: None,
        })
    })
}

fn bitmap(ids: &[u64]) -> RoaringTreemap {
    ids.iter().copied().collect()
}

/// Changes a `.del` body and rebuilds its Tantivy footer with a valid checksum.
fn rewrite_delete_body(bytes: &[u8], change: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let (_, body) = Footer::extract_footer(FileSlice::from(bytes.to_vec())).unwrap();
    let original_body = body.read_bytes().unwrap();
    let body_len = original_body.len();
    let mut body = original_body.as_slice().to_vec();
    change(&mut body);
    let mut footer: serde_json::Value =
        serde_json::from_slice(&bytes[body_len..bytes.len() - 8]).unwrap();
    footer["crc"] = crc32fast::hash(&body).into();
    let footer = serde_json::to_vec(&footer).unwrap();
    body.extend_from_slice(&footer);
    body.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    body.extend_from_slice(&bytes[bytes.len() - 4..]);
    body
}

/// Builds and writes a real segment of `n` docs; returns its data file entry.
async fn segment(index: &IndexRef, name: &str, n: usize) -> DataFile {
    let built = segment::build_segment(
        docs(name, n),
        &BuildConfig {
            heap_mib: 46,
            ..BuildConfig::default()
        },
    )
    .unwrap();
    let key = format!("{}data/{}.seg.puffin", index.prefix(), uuid::Uuid::new_v4());
    let file = segment::write_segment(index.store(), &key, &built)
        .await
        .unwrap();
    let entry = file.data_file(&index.store().url_of(&key)).unwrap();
    let meta = file
        .blobs
        .iter()
        .find(|b| b.blob_type == META_BLOB)
        .unwrap();
    assert_eq!(entry.split_offsets(), Some(&[meta.offset as i64][..]));
    assert_eq!(entry.record_count(), n as u64);
    entry
}

/// Planned segments: path → its native delete (file, doc ids) if it has one.
type Planned = BTreeMap<String, Option<(String, RoaringTreemap)>>;

async fn plan(index: &IndexRef, table: &Table) -> Planned {
    let snapshot = table.metadata().current_snapshot().unwrap().snapshot_id();
    let tasks: Vec<_> = table
        .scan()
        .snapshot_id(snapshot)
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = Planned::new();
    for t in tasks {
        let delete = match t.deletes() {
            [] => None,
            [d] => {
                assert_eq!(d.file_type, DataContentType::PositionDeletes);
                assert_eq!(d.referenced_data_file.as_deref(), Some(t.data_file_path()));
                assert!(d.file_path.ends_with(deletes::DELETE_FILE_SUFFIX));
                // The exact blob range contains a complete footer-containing `.del` file.
                let (offset, len) = (d.content_offset.unwrap(), d.content_size_in_bytes.unwrap());
                assert!(offset >= 4 && (offset + len) as u64 <= d.file_size_in_bytes);
                let expected_max_doc = t.record_count().map(|n| u32::try_from(n).unwrap());
                let data =
                    deletes::read(index.store(), &d.file_path, offset, len, expected_max_doc)
                        .await
                        .unwrap();
                assert_eq!(u64::from(data.deleted), d.record_count.unwrap());
                let ids = data.to_roaring().unwrap();
                Some((d.file_path.clone(), ids))
            }
            more => panic!("{} has {} deletes", t.data_file_path(), more.len()),
        };
        out.insert(t.data_file_path().to_string(), delete);
    }
    out
}

fn ids(planned: &Planned, segment: &DataFile) -> Option<RoaringTreemap> {
    planned[segment.file_path()]
        .as_ref()
        .map(|(_, ids)| ids.clone())
}

/// The `merged → delete` map for `segments`, taken from a `live()` map.
fn merged_map(live: &Live, segments: &[&DataFile]) -> Live {
    segments
        .iter()
        .map(|s| (s.file_path().to_string(), live[s.file_path()].clone()))
        .collect()
}

type Live = BTreeMap<String, Option<DeleteRef>>;

async fn new_index(dir: &TempDir) -> (SpockCatalog, IndexRef) {
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let catalog = SpockCatalog::new(root.clone());
    let creation = TableCreation::builder()
        .name("idx".to_string())
        .schema(schema())
        .build();
    catalog
        .create_table(&NamespaceIdent::new("ns".into()), creation)
        .await
        .unwrap();
    (catalog, root.namespace("ns").unwrap().index("idx").unwrap())
}

fn summary(table: &Table) -> HashMap<String, String> {
    let s = table.metadata().current_snapshot().unwrap();
    s.summary().additional_properties.clone()
}

/// Done when: after Append → Overwrite → Overwrite on the same segment → Replace, each step
/// plans the expected segments with exactly their current native deletes, and `next_row_id` advances
/// by the added docs.
#[tokio::test(flavor = "multi_thread")]
async fn append_overwrite_overwrite_replace() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let batch = |id| Batch {
        id,
        upserts: 1,
        deletes: 1,
    };

    // Append: one segment, no native deletes.
    let a = segment(&index, "a", 20).await;
    let b0 = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    assert_eq!(b0.table().metadata().next_row_id(), 0);
    let t1 = b0.append(vec![a.clone()], &batch(1)).await.unwrap();
    assert_eq!(t1.metadata().next_row_id(), 20);
    let snap = t1.metadata().current_snapshot().unwrap();
    assert_eq!(snap.row_range(), Some((0, 20)));
    assert_eq!(t1.metadata().properties()[LAST_BATCH_ID], "1");
    assert_eq!(summary(&t1)["spock.batch-id"], "1");
    assert_eq!(summary(&t1)["spock.segments"], "1");
    let p1 = plan(&index, &t1).await;
    assert_eq!(p1.len(), 1);
    assert_eq!(ids(&p1, &a), None);

    // Overwrite: a new segment and the first delete on `a`.
    let b = segment(&index, "b", 10).await;
    let t2 = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .overwrite(
            vec![b.clone()],
            BTreeMap::from([(a.file_path().to_string(), bitmap(&[1, 3]))]),
            &batch(2),
        )
        .await
        .unwrap();
    assert_eq!(t2.metadata().next_row_id(), 30);
    let snap = t2.metadata().current_snapshot().unwrap();
    assert_eq!(snap.row_range(), Some((20, 10)));
    assert_eq!(summary(&t2)["spock.segments"], "2");
    let p2 = plan(&index, &t2).await;
    assert_eq!(p2.len(), 2);
    assert_eq!(ids(&p2, &a), Some(bitmap(&[1, 3])));
    assert_eq!(ids(&p2, &b), None);

    // Overwrite on the same segment: `a`'s delete is the union, and the old one is gone.
    let c = segment(&index, "c", 5).await;
    let t3 = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .overwrite(
            vec![c.clone()],
            BTreeMap::from([
                (a.file_path().to_string(), bitmap(&[3, 5])),
                (b.file_path().to_string(), bitmap(&[0])),
            ]),
            &batch(3),
        )
        .await
        .unwrap();
    assert_eq!(t3.metadata().next_row_id(), 35);
    let p3 = plan(&index, &t3).await;
    assert_eq!(p3.len(), 3);
    assert_eq!(ids(&p3, &a), Some(bitmap(&[1, 3, 5])));
    assert_eq!(ids(&p3, &b), Some(bitmap(&[0])));
    assert_eq!(ids(&p3, &c), None);
    let delete_file = |p: &Planned, s: &DataFile| p[s.file_path()].clone().unwrap().0;
    assert_ne!(delete_file(&p2, &a), delete_file(&p3, &a));
    assert_eq!(delete_file(&p3, &a), delete_file(&p3, &b));
    assert_eq!(t3.metadata().properties()[LAST_BATCH_ID], "3");

    // Replace: `a` and `b` merge into `m`; their native deletes go too.
    let m = segment(&index, "m", 26).await;
    let builder = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    let live = builder.live().await.unwrap();
    assert_eq!(live.len(), 3);
    assert_eq!(live[c.file_path()], None);
    let a_delete = live[a.file_path()].clone().unwrap();
    assert_eq!(a_delete.path, delete_file(&p3, &a));
    let merged = merged_map(&live, &[&a, &b]);
    let t4 = builder.replace(&merged, m.clone()).await.unwrap();
    assert_eq!(t4.metadata().next_row_id(), 61);
    let snap = t4.metadata().current_snapshot().unwrap();
    assert_eq!(snap.row_range(), Some((35, 26)));
    assert_eq!(summary(&t4)["spock.segments"], "2");
    assert!(!summary(&t4).contains_key("spock.batch-id"));
    let p4 = plan(&index, &t4).await;
    assert_eq!(p4.len(), 2);
    assert_eq!(ids(&p4, &c), None);
    assert_eq!(ids(&p4, &m), None);
    assert_eq!(t4.metadata().properties()[LAST_BATCH_ID], "3");

    // The head is the last commit, and an old snapshot still plans its own files.
    let reloaded = catalog
        .load_table(&SpockCatalog::ident(&index))
        .await
        .unwrap();
    assert_eq!(reloaded.metadata().next_row_id(), 61);
    let old = t4
        .scan()
        .snapshot_id(t3.metadata().current_snapshot().unwrap().snapshot_id())
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(old.len(), 3);
}

/// Every live entry keeps its first row id across a Replace that rewrites its manifest.
#[tokio::test(flavor = "multi_thread")]
async fn replace_keeps_first_row_ids() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let batch = Batch {
        id: 1,
        upserts: 9,
        deletes: 0,
    };
    let (a, b, c) = (
        segment(&index, "a", 4).await,
        segment(&index, "b", 3).await,
        segment(&index, "c", 2).await,
    );
    let segs = vec![a.clone(), b.clone(), c.clone()];
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(segs, &batch)
        .await
        .unwrap();
    let m = segment(&index, "m", 4).await;
    let builder = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    let merged = merged_map(&builder.live().await.unwrap(), &[&a]);
    let t = builder.replace(&merged, m.clone()).await.unwrap();
    assert_eq!(t.metadata().next_row_id(), 13);
    let tasks: Vec<_> = t
        .scan()
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let first: BTreeMap<_, _> = tasks
        .iter()
        .map(|t| (t.data_file_path().to_string(), t.first_row_id()))
        .collect();
    assert_eq!(first[b.file_path()], Some(4));
    assert_eq!(first[c.file_path()], Some(7));
    assert_eq!(first[m.file_path()], Some(9));
}

/// A Replace or Overwrite naming a segment that is not live is refused.
#[tokio::test(flavor = "multi_thread")]
async fn unknown_segment_is_refused() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let m = segment(&index, "m", 2).await;
    let err = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .replace(
            &BTreeMap::from([("file:///nope.seg.puffin".to_string(), None)]),
            m,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, spock::Error::Stale(_)), "{err}");
    let batch = Batch {
        id: 1,
        upserts: 0,
        deletes: 1,
    };
    let err = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .overwrite(
            vec![],
            BTreeMap::from([("file:///nope.seg.puffin".to_string(), bitmap(&[0]))]),
            &batch,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, spock::Error::Stale(_)), "{err}");
}

/// An Overwrite whose delete position is not below the segment's doc count is refused.
#[tokio::test(flavor = "multi_thread")]
async fn delete_position_past_record_count_is_refused() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let seg = segment(&index, "a", 3).await;
    let path = seg.file_path().to_string();
    let batch = |id| Batch {
        id,
        upserts: 1,
        deletes: 0,
    };
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![seg], &batch(1))
        .await
        .unwrap();
    let err = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .overwrite(
            vec![],
            BTreeMap::from([(path.clone(), bitmap(&[0, 3]))]),
            &batch(2),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, spock::Error::Invalid(_)), "{err}");
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .overwrite(vec![], BTreeMap::from([(path, bitmap(&[0, 2]))]), &batch(2))
        .await
        .unwrap();
}

/// Two builders on the same head: the second commit is a `Conflict`.
#[tokio::test(flavor = "multi_thread")]
async fn lost_cas_is_conflict() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let (a, b) = (segment(&index, "a", 2).await, segment(&index, "b", 2).await);
    let first = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    let second = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    let batch = |id| Batch {
        id,
        upserts: 2,
        deletes: 0,
    };
    first.append(vec![a], &batch(1)).await.unwrap();
    let err = second.append(vec![b], &batch(2)).await.unwrap_err();
    assert!(matches!(err, spock::Error::Conflict), "{err}");
}

/// Native `.del` bytes round-trip and malformed input is rejected without Tantivy assertions.
#[test]
fn native_delete_round_trip_and_corruption() {
    let deleted = bitmap(&[0, 7, 15]);
    let bytes = deletes::encode(16, &deleted).unwrap();
    let data = deletes::decode(&bytes, Some(16)).unwrap();
    assert_eq!(data.bytes.as_slice(), bytes);
    assert_eq!(data.deleted, 3);
    assert_eq!(data.max_doc, 16);
    assert_eq!(data.to_roaring().unwrap(), deleted);
    assert!(deletes::decode(&bytes, Some(15)).is_err());
    assert!(deletes::encode(15, &deleted).is_err());

    let mut flipped = bytes.clone();
    flipped[5] ^= 0xFF;
    let err = deletes::decode(&flipped, Some(16)).unwrap_err();
    assert!(err.to_string().contains("checksum"), "{err}");
    for len in 0..8 {
        assert!(deletes::decode(&bytes[..len], None).is_err());
    }
    assert!(deletes::decode(&bytes[..bytes.len() - 1], None).is_err());

    // These have valid footer checksums, so they exercise the alive-bitset checks themselves.
    let short_body = rewrite_delete_body(&bytes, |body| body.truncate(4));
    assert!(deletes::decode(&short_body, Some(16)).is_err());
    let long_body = rewrite_delete_body(&bytes, |body| body.push(0));
    assert!(deletes::decode(&long_body, Some(16)).is_err());
    let padding = rewrite_delete_body(&bytes, |body| body[11] |= 0x80);
    let err = deletes::decode(&padding, Some(16)).unwrap_err();
    assert!(err.to_string().contains("past max_doc"), "{err}");
}

/// A `*.del.puffin` is a valid Puffin file with one complete native `.del` blob per segment.
#[tokio::test(flavor = "multi_thread")]
async fn delete_file_reads_with_iceberg_puffin_reader() {
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let catalog = SpockCatalog::new(root.clone());
    let store = root.store();
    let native_deletes = vec![
        ("file:///s/one.seg.puffin".to_string(), 12, bitmap(&[1, 2])),
        ("file:///s/two.seg.puffin".to_string(), 10, bitmap(&[9])),
    ];
    let key = "ns/idx/data/x.del.puffin";
    let entries = deletes::write_delete_file(store, key, &native_deletes)
        .await
        .unwrap();
    assert_eq!(entries.len(), 2);

    let input = catalog.file_io().new_input(store.url_of(key)).unwrap();
    let reader = PuffinReader::new(input).await.unwrap();
    let blobs = reader.file_metadata().await.unwrap().blobs().to_vec();
    assert_eq!(blobs.len(), 2);
    for ((segment, max_doc, deleted), (blob, entry)) in
        native_deletes.iter().zip(blobs.iter().zip(&entries))
    {
        assert_eq!(blob.blob_type(), deletes::DELETE_BLOB);
        assert!(blob.fields().is_empty());
        assert_eq!(blob.properties()["referenced-data-file"], *segment);
        assert_eq!(blob.properties()["cardinality"], deleted.len().to_string());
        assert_eq!(entry.content_type(), DataContentType::PositionDeletes);
        assert_eq!(
            entry.referenced_data_file().as_deref(),
            Some(segment.as_str())
        );
        assert_eq!(entry.content_offset(), Some(blob.offset() as i64));
        assert_eq!(entry.content_size_in_bytes(), Some(blob.length() as i64));
        assert_eq!(entry.record_count(), deleted.len());
        assert!(entry.file_path().ends_with(deletes::DELETE_FILE_SUFFIX));
        let bytes = reader.blob(blob).await.unwrap();
        assert_eq!(bytes.data(), deletes::encode(*max_doc, deleted).unwrap());
        let read = deletes::read_entry(store, entry, Some(*max_doc))
            .await
            .unwrap();
        assert_eq!(read.bytes.as_slice(), bytes.data());
        assert_eq!(read.deleted as u64, deleted.len());
        assert_eq!(read.max_doc, *max_doc);
        assert_eq!(read.to_roaring().unwrap(), *deleted);
        assert!(
            deletes::read_entry(store, entry, Some(*max_doc + 1))
                .await
                .is_err()
        );
    }
}

/// Done when: a Replace whose merged segments' native deletes changed since the merge read them is
/// refused with `Stale`; with a fresh map it commits and drops the segment and its delete.
#[tokio::test(flavor = "multi_thread")]
async fn replace_refuses_stale_deletes() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let batch = |id| Batch {
        id,
        upserts: 0,
        deletes: 1,
    };
    let overwrite = |ids: &'static [u64], id| {
        let (catalog, index) = (&catalog, &index);
        async move {
            let a = SnapshotBuilder::new(catalog, index).await.unwrap();
            let seg = a.live().await.unwrap().into_keys().next().unwrap();
            a.overwrite(vec![], BTreeMap::from([(seg, bitmap(ids))]), &batch(id))
                .await
                .unwrap();
        }
    };
    let a = segment(&index, "a", 6).await;
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![a.clone()], &batch(1))
        .await
        .unwrap();
    overwrite(&[1], 2).await;
    let read = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    let captured = merged_map(&read.live().await.unwrap(), &[&a]);
    assert!(captured[a.file_path()].is_some());
    overwrite(&[2], 3).await;

    let m = segment(&index, "m", 4).await;
    let err = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .replace(&captured, m.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, spock::Error::Stale(_)), "{err}");

    let builder = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    let fresh = merged_map(&builder.live().await.unwrap(), &[&a]);
    assert_ne!(fresh, captured);
    let t = builder.replace(&fresh, m.clone()).await.unwrap();
    let planned = plan(&index, &t).await;
    assert_eq!(planned.len(), 1);
    assert_eq!(ids(&planned, &m), None);
    assert!(!planned.contains_key(a.file_path()));
    let live = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .live()
        .await
        .unwrap();
    assert_eq!(live, BTreeMap::from([(m.file_path().to_string(), None)]));
}

fn stat(table: &Table, key: &str) -> u64 {
    summary(table)[key].parse().unwrap()
}

/// The summary carries the standard totals across Append, Overwrite and Replace.
#[tokio::test(flavor = "multi_thread")]
async fn summaries_carry_standard_totals() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let batch = |id| Batch {
        id,
        upserts: 1,
        deletes: 1,
    };
    let (a, b, m) = (
        segment(&index, "a", 20).await,
        segment(&index, "b", 10).await,
        segment(&index, "m", 26).await,
    );

    let t1 = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![a.clone()], &batch(1))
        .await
        .unwrap();
    assert_eq!(stat(&t1, "added-data-files"), 1);
    assert_eq!(stat(&t1, "total-records"), 20);
    assert_eq!(stat(&t1, "total-delete-files"), 0);

    // Overwrite adds `b` and a first delete on `a`; the delete file holds one entry per segment.
    let t2 = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .overwrite(
            vec![b.clone()],
            BTreeMap::from([(a.file_path().to_string(), bitmap(&[1, 3]))]),
            &batch(2),
        )
        .await
        .unwrap();
    assert_eq!(stat(&t2, "added-data-files"), 1);
    assert_eq!(stat(&t2, "total-records"), 30);
    assert_eq!(stat(&t2, "total-delete-files"), 1);

    // An overwrite that adds nothing: no added files, the totals stay.
    let t3 = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .overwrite(
            vec![],
            BTreeMap::from([(b.file_path().to_string(), bitmap(&[0]))]),
            &batch(3),
        )
        .await
        .unwrap();
    assert_eq!(stat(&t3, "added-data-files"), 0);
    assert_eq!(stat(&t3, "total-records"), 30);
    assert_eq!(stat(&t3, "total-delete-files"), 2);

    // Replace `a` and `b` with `m`: their records and native deletes leave the totals.
    let builder = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    let merged = merged_map(&builder.live().await.unwrap(), &[&a, &b]);
    let t4 = builder.replace(&merged, m).await.unwrap();
    assert_eq!(stat(&t4, "added-data-files"), 1);
    assert_eq!(stat(&t4, "total-records"), 26);
    assert_eq!(stat(&t4, "total-delete-files"), 0);
    assert_eq!(stat(&t4, "spock.segments"), 1);
}

/// A manifest whose entries are all Deleted is left out of the next manifest list.
#[tokio::test(flavor = "multi_thread")]
async fn manifests_without_live_entries_leave_the_list() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let batch = |id| Batch {
        id,
        upserts: 1,
        deletes: 1,
    };
    let (a, b, c) = (
        segment(&index, "a", 6).await,
        segment(&index, "b", 5).await,
        segment(&index, "c", 4).await,
    );
    for (s, id) in [(&a, 1), (&b, 2)] {
        SnapshotBuilder::new(&catalog, &index)
            .await
            .unwrap()
            .append(vec![s.clone()], &batch(id))
            .await
            .unwrap();
    }
    // Delete every doc of `a`, then reclaim it: its manifest and the delete manifest go dead.
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .overwrite(
            vec![],
            BTreeMap::from([(a.file_path().to_string(), bitmap(&[0, 1, 2, 3, 4, 5]))]),
            &batch(3),
        )
        .await
        .unwrap();
    let builder = SnapshotBuilder::new(&catalog, &index).await.unwrap();
    let merged = merged_map(&builder.live().await.unwrap(), &[&a]);
    let reclaimed = builder.reclaim(&merged).await.unwrap();
    let t = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![c.clone()], &batch(4))
        .await
        .unwrap();

    for table in [&reclaimed, &t] {
        let snapshot = table.metadata().current_snapshot().unwrap();
        let list = table.manifest_list_reader(snapshot).load().await.unwrap();
        for m in list.entries() {
            let live = m.added_files_count.unwrap() + m.existing_files_count.unwrap();
            assert!(live > 0, "{} has no live entry", m.manifest_path);
        }
    }
    let snapshot = t.metadata().current_snapshot().unwrap();
    let list = t.manifest_list_reader(snapshot).load().await.unwrap();
    assert_eq!(list.entries().len(), 2, "b's and c's manifests");

    let live = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .live()
        .await
        .unwrap();
    let mut want = vec![b.file_path().to_string(), c.file_path().to_string()];
    want.sort();
    assert_eq!(live.keys().cloned().collect::<Vec<_>>(), want);
    assert_eq!(stat(&t, "total-records"), 9);
    assert_eq!(stat(&t, "spock.segments"), 2);
}
