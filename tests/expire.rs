//! P1.9: expire and gc: reachability, grace, never-delete rules, delete files, pinned views.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::json;
use spock::Error;
use spock::catalog::{IndexRef, Root, SpockCatalog};
use spock::maintainer::{ExpireConfig, GcConfig, MergeConfig, Merger, expire, gc, reach};
use spock::query::search::SearchRequest;
use spock::reader::{Reader, ReaderConfig};
use spock::writer::{Failpoint, Pause, Step, Writer, WriterConfig};
use tempfile::TempDir;

fn writer_config() -> WriterConfig {
    WriterConfig {
        heap_mib: 46,
        ..WriterConfig::default()
    }
}

async fn new_index() -> (TempDir, IndexRef) {
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    Writer::create_index(&index).await.unwrap();
    (dir, index)
}

fn upsert(id: &str, version: &str) -> String {
    json!({
        "op": "upsert", "id": id,
        "title": format!("title {id} {version}"),
        "body": format!("body {version}marker of {id}"),
        "fields": {"version": version},
    })
    .to_string()
}

fn delete(id: &str) -> String {
    json!({"op": "delete", "id": id}).to_string()
}

fn upserts(prefix: &str, n: usize, version: &str) -> Vec<String> {
    (0..n)
        .map(|i| upsert(&format!("{prefix}-{i}"), version))
        .collect()
}

fn batch_file(dir: &Path, name: &str, lines: &[String]) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    path
}

async fn load(index: &IndexRef, dir: &Path, id: u64, lines: &[String]) {
    let file = batch_file(dir, &format!("b{id}"), lines);
    Writer::new(index, writer_config())
        .load(&file, id)
        .await
        .unwrap();
}

async fn merge(index: &IndexRef) {
    let config = MergeConfig {
        heap_mib: 46,
        ..MergeConfig::default()
    };
    let report = Merger::new(index, config).merge().await.unwrap();
    assert!(!report.merged.is_empty());
}

/// Every object under the index, as keys.
fn files(dir: &Path) -> BTreeSet<String> {
    fn walk(base: &Path, at: &Path, out: &mut BTreeSet<String>) {
        for e in std::fs::read_dir(at).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                walk(base, &p, out);
            } else {
                out.insert(p.strip_prefix(base).unwrap().to_string_lossy().to_string());
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(dir, &dir.join("ns/idx"), &mut out);
    out
}

async fn head_reach(index: &IndexRef) -> BTreeSet<String> {
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(index).await.unwrap();
    reach(index, &table).await.unwrap()
}

async fn count(reader: &Reader) -> u64 {
    let req = SearchRequest {
        k: 1,
        ..SearchRequest::default()
    };
    reader.search(&req).await.unwrap().total
}

fn now_expiring() -> ExpireConfig {
    ExpireConfig {
        older_than: Duration::ZERO,
        retain_last: 1,
    }
}

fn zero_grace() -> GcConfig {
    GcConfig {
        grace: Duration::ZERO,
    }
}

/// Done when (AC8): after load, change, merge, expire and gc, every file a kept snapshot
/// references exists; the leftovers of a failed writer and a losing committer's metadata
/// file go after the grace period and not before; a view on a kept snapshot answers.
#[tokio::test(flavor = "multi_thread")]
async fn load_change_merge_expire_gc_keeps_what_is_reachable() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 40, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 40, "v1")).await;
    let mut change = upserts("a", 10, "v2");
    change.push(delete("b-0"));
    load(&index, dir.path(), 3, &change).await;

    // The leftovers: a writer that failed after its segment upload, and a committer that lost
    // the root CAS (its metadata file, manifests and manifest list are never referenced).
    let failing = Writer::new(
        &index,
        WriterConfig {
            failpoint: Some(Failpoint::fail(Step::Upload)),
            ..writer_config()
        },
    );
    let file = batch_file(dir.path(), "failed", &upserts("x", 20, "v1"));
    assert!(matches!(failing.load(&file, 4).await, Err(Error::Io(_))));
    let pause = Pause::new();
    let slow = Writer::new(
        &index,
        WriterConfig {
            failpoint: Some(Failpoint::pause(Step::BeforeCommit, pause.clone())),
            ..writer_config()
        },
    );
    let file = batch_file(dir.path(), "slow", &upserts("s", 10, "v1"));
    let handle = tokio::spawn(async move { slow.load(&file, 6).await });
    pause.reached().await;
    load(&index, dir.path(), 5, &upserts("n", 10, "v1")).await;
    pause.resume();
    handle.await.unwrap().unwrap();

    merge(&index).await;
    let before_expire = files(dir.path());
    let report = expire(&index, &now_expiring()).await.unwrap();
    assert_eq!(report.expired.len(), 5, "{report:?}");
    assert!(!report.deleted.is_empty());
    for key in &report.deleted {
        assert!(!dir.path().join(key).exists());
    }

    let kept = head_reach(&index).await;
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let docs = count(&reader).await;
    assert_eq!(docs, 40 + 39 + 10 + 10);
    let pinned = reader.view();

    // Within the grace period nothing is removed.
    let young = gc(&index, &GcConfig::default()).await.unwrap();
    assert!(young.deleted.is_empty());
    assert_eq!(young.young, 4, "{young:?}");
    let mut protected = kept.clone();
    protected.insert("ns/idx/metadata/root.json".into());
    protected.insert("ns/idx/metadata/root.json.lock".into());
    let leftovers: BTreeSet<_> = files(dir.path()).difference(&protected).cloned().collect();
    assert_eq!(
        leftovers.len(),
        4,
        "failed segment, loser metadata, manifest, list: {leftovers:?}"
    );
    let data = |keys: &BTreeSet<String>| -> BTreeSet<String> {
        keys.iter()
            .filter(|k| k.contains("/data/"))
            .cloned()
            .collect()
    };
    assert!(data(&before_expire).is_superset(&data(&files(dir.path()))));

    // After it, exactly the unreachable files go.
    tokio::time::sleep(Duration::from_millis(30)).await;
    let old = gc(&index, &zero_grace()).await.unwrap();
    let removed: BTreeSet<_> = old.deleted.iter().cloned().collect();
    assert_eq!(removed, leftovers);
    assert_eq!(files(dir.path()), protected, "nothing unreachable remains");
    for key in &kept {
        assert!(dir.path().join(key).exists(), "{key} is missing");
    }

    assert_eq!(pinned.num_docs(), docs);
    let fresh = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(count(&fresh).await, docs);
    let again = gc(&index, &zero_grace()).await.unwrap();
    assert!(again.deleted.is_empty());
}

/// A view on a kept snapshot still answers after expire and gc; one on an expired snapshot
/// is gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_on_a_kept_snapshot_answers() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 20, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 20, "v1")).await;
    merge(&index).await;
    load(&index, dir.path(), 3, &upserts("c", 20, "v1")).await;

    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(&index).await.unwrap();
    let ids: Vec<i64> = table
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    assert_eq!(ids.len(), 4);
    let mut by_time = table.metadata().snapshots().collect::<Vec<_>>();
    by_time.sort_by_key(|s| s.sequence_number());
    let (second_newest, oldest) = (by_time[2].snapshot_id(), by_time[0].snapshot_id());

    let config = ExpireConfig {
        older_than: Duration::ZERO,
        retain_last: 2,
    };
    let report = expire(&index, &config).await.unwrap();
    assert_eq!(report.expired.len(), 2);
    tokio::time::sleep(Duration::from_millis(30)).await;
    gc(&index, &zero_grace()).await.unwrap();

    let view = reader.view_at(second_newest).await.unwrap();
    assert_eq!(view.num_docs(), 40);
    let head = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(count(&head).await, 60);
    assert!(reader.view_at(oldest).await.is_err());
}

/// Nothing is expired inside `older_than`; `retain_last` below 1 is refused.
#[tokio::test(flavor = "multi_thread")]
async fn expire_keeps_recent_snapshots() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 10, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 10, "v1")).await;
    let report = expire(&index, &ExpireConfig::default()).await.unwrap();
    assert!(report.expired.is_empty() && report.deleted.is_empty());
    let bad = ExpireConfig {
        retain_last: 0,
        ..ExpireConfig::default()
    };
    assert!(matches!(expire(&index, &bad).await, Err(Error::Invalid(_))));
}

/// A `*.del.puffin` stays while any live entry of a kept snapshot points at it (one file holds
/// native delete blobs for several segments), and goes when none does.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_file_is_reachable_while_any_live_entry_points_at_it() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 20, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 20, "v1")).await;
    // One delete Puffin for both segments.
    load(&index, dir.path(), 3, &[delete("a-1"), delete("b-1")]).await;
    let delete_files = |d: &Path| -> BTreeSet<String> {
        files(d)
            .into_iter()
            .filter(|k| k.ends_with(".del.puffin"))
            .collect()
    };
    let first = delete_files(dir.path());
    assert_eq!(first.len(), 1);
    // Segment a gets a new native delete file; the old Puffin still holds b's delete blob.
    load(&index, dir.path(), 4, &[delete("a-2")]).await;
    assert_eq!(delete_files(dir.path()).len(), 2);
    expire(&index, &now_expiring()).await.unwrap();
    assert!(
        delete_files(dir.path()).is_superset(&first),
        "b's delete blob is still referenced"
    );
    // Segment b gets a new delete file too: the first Puffin has no live blob left.
    load(&index, dir.path(), 5, &[delete("b-2")]).await;
    expire(&index, &now_expiring()).await.unwrap();
    let left = delete_files(dir.path());
    assert_eq!(left.len(), 2, "{left:?}");
    assert!(left.is_disjoint(&first));
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(count(&reader).await, 36);
}

/// Deferred note: gc removes `root.json.tmp-*` leftovers after the grace period and never
/// deletes `root.json` or `root.json.lock`, even when the grace period is zero.
#[tokio::test(flavor = "multi_thread")]
async fn gc_removes_root_tmp_leftovers_and_never_root_or_its_lock() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 10, "v1")).await;
    let meta = dir.path().join("ns/idx/metadata");
    std::fs::write(meta.join("root.json.tmp-1234"), b"{}").unwrap();
    std::fs::write(meta.join("stray.txt"), b"x").unwrap();
    assert!(meta.join("root.json.lock").exists());

    let young = gc(&index, &GcConfig::default()).await.unwrap();
    assert!(young.deleted.is_empty());
    assert!(meta.join("root.json.tmp-1234").exists());

    tokio::time::sleep(Duration::from_millis(30)).await;
    let report = gc(&index, &zero_grace()).await.unwrap();
    let removed: BTreeSet<_> = report.deleted.iter().map(String::as_str).collect();
    assert_eq!(
        removed,
        BTreeSet::from([
            "ns/idx/metadata/root.json.tmp-1234",
            "ns/idx/metadata/stray.txt"
        ])
    );
    assert!(meta.join("root.json").exists());
    assert!(meta.join("root.json.lock").exists());
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(count(&reader).await, 10);
}

/// An expire that finds nothing to expire commits nothing: the root and the metadata files
/// are unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn expire_with_nothing_to_expire_commits_nothing() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 10, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 10, "v1")).await;
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (head, _) = catalog.head(&index).await.unwrap();
    let before = files(dir.path());

    let report = expire(&index, &ExpireConfig::default()).await.unwrap();
    assert!(report.expired.is_empty() && report.deleted.is_empty());
    let (after, _) = catalog.head(&index).await.unwrap();
    assert_eq!(after.pointer, head.pointer);
    assert_eq!(files(dir.path()), before);
}
