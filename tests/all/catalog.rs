//! P1.1: store, root CAS, namespaces and `SpockCatalog` on temp `file://` roots.

use std::collections::HashMap;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use bytes::Bytes;
use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableCreation, TableIdent};
use spock::Error;
use spock::catalog::{Root, SpockCatalog};
use spock::storage::{Kind, Store};
use tempfile::TempDir;

const RACE_ROOT: &str = "SPOCK_TEST_RACE_ROOT";
const RACE_WORKER: &str = "SPOCK_TEST_RACE_WORKER";
const CAS_GO: &str = "SPOCK_TEST_CAS_GO";
const WORKERS: usize = 4;
const COMMITS: usize = 10;

fn url(dir: &TempDir) -> String {
    format!("file://{}", dir.path().display())
}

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

fn creation(name: &str) -> TableCreation {
    TableCreation::builder()
        .name(name.to_string())
        .schema(schema())
        .properties(HashMap::from([
            ("commit.retry.min-wait-ms".to_string(), "5".to_string()),
            ("commit.retry.max-wait-ms".to_string(), "50".to_string()),
        ]))
        .build()
}

fn ns(name: &str) -> NamespaceIdent {
    NamespaceIdent::new(name.to_string())
}

async fn create(catalog: &SpockCatalog, namespace: &str, index: &str) {
    catalog
        .create_table(&ns(namespace), creation(index))
        .await
        .unwrap();
}

#[tokio::test]
async fn create_writes_a_v3_table_and_root_version_0() {
    let dir = TempDir::new().unwrap();
    let catalog = SpockCatalog::new(Root::open(&url(&dir)).unwrap());
    let table = catalog
        .create_table(&ns("tenant"), creation("docs"))
        .await
        .unwrap();
    assert_eq!(table.metadata().format_version(), FormatVersion::V3);
    let index = catalog
        .root()
        .namespace("tenant")
        .unwrap()
        .index("docs")
        .unwrap();
    assert_eq!(table.metadata().location(), index.url());

    let head = index.root_file().read().await.unwrap().unwrap();
    assert_eq!(head.pointer.version, 0);
    let location = table.metadata_location().unwrap();
    assert_eq!(head.pointer.metadata_location, location);
    let file = location.rsplit('/').next().unwrap();
    let id = file.strip_suffix(".metadata.json").unwrap();
    assert!(
        uuid::Uuid::parse_str(id).is_ok(),
        "metadata/<uuid>.metadata.json: {file}"
    );
}

/// Done when: two commits from the same base give one success and one `Conflict`.
#[tokio::test]
async fn two_commits_from_one_base_one_conflicts() {
    let dir = TempDir::new().unwrap();
    let catalog = SpockCatalog::new(Root::open(&url(&dir)).unwrap());
    create(&catalog, "tenant", "docs").await;
    let root = catalog
        .root()
        .namespace("tenant")
        .unwrap()
        .index("docs")
        .unwrap()
        .root_file();
    let base = root.read().await.unwrap().unwrap();

    let (a, b) = tokio::join!(
        root.cas(&base, "file:///a.metadata.json".into()),
        root.cas(&base, "file:///b.metadata.json".into()),
    );
    let (won, lost) = match (a, b) {
        (Ok(won), Err(lost)) | (Err(lost), Ok(won)) => (won, lost),
        other => panic!("expected one success and one conflict, got {other:?}"),
    };
    assert!(matches!(lost, Error::Conflict), "{lost:?}");
    assert_eq!(root.read().await.unwrap().unwrap(), won);
    assert_eq!(won.pointer.version, 1);

    let mapped = iceberg::Error::from(lost);
    assert_eq!(mapped.kind(), ErrorKind::CatalogCommitConflicts);
    assert!(mapped.retryable());
}

/// Done when: several OS processes race on one fs root with no lost commit.
#[tokio::test]
async fn processes_race_without_lost_commits() {
    let dir = TempDir::new().unwrap();
    let catalog = SpockCatalog::new(Root::open(&url(&dir)).unwrap());
    create(&catalog, "tenant", "docs").await;

    let exe = std::env::current_exe().unwrap();
    let children: Vec<_> = (0..WORKERS)
        .map(|w| {
            Command::new(&exe)
                .args([
                    "catalog::race_worker",
                    "--exact",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env(RACE_ROOT, url(&dir))
                .env(RACE_WORKER, w.to_string())
                .stdout(Stdio::null())
                .spawn()
                .unwrap()
        })
        .collect();
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }

    let ident = TableIdent::from_strs(["tenant", "docs"]).unwrap();
    let table = catalog.load_table(&ident).await.unwrap();
    let index = catalog.index(&ident).unwrap();
    let head = index.root_file().read().await.unwrap().unwrap();
    assert_eq!(head.pointer.version, (WORKERS * COMMITS) as u64);
    let props = table.metadata().properties();
    for w in 0..WORKERS {
        for c in 0..COMMITS {
            assert_eq!(
                props.get(&format!("race.w{w}.c{c}")).map(String::as_str),
                Some("done")
            );
        }
    }
    assert_eq!(table.metadata().metadata_log().len(), WORKERS * COMMITS);
}

/// The child side of `processes_race_without_lost_commits`; a no-op unless spawned by it.
#[tokio::test]
async fn race_worker() {
    let (Ok(root), Ok(worker)) = (std::env::var(RACE_ROOT), std::env::var(RACE_WORKER)) else {
        return;
    };
    let catalog = SpockCatalog::new(Root::open(&root).unwrap());
    let ident = TableIdent::from_strs(["tenant", "docs"]).unwrap();
    for c in 0..COMMITS {
        loop {
            let table = catalog.load_table(&ident).await.unwrap();
            let tx = Transaction::new(&table);
            let tx = tx
                .update_table_properties()
                .set(format!("race.w{worker}.c{c}"), "done".to_string())
                .apply(tx)
                .unwrap();
            match tx.commit(&catalog).await {
                Ok(_) => break,
                Err(e) if e.kind() == ErrorKind::CatalogCommitConflicts => continue,
                Err(e) => panic!("worker {worker} commit {c}: {e}"),
            }
        }
    }
}

/// Done when: several OS processes CAS from one base, and exactly one wins.
#[tokio::test]
async fn processes_cas_from_one_base_one_wins() {
    let dir = TempDir::new().unwrap();
    let catalog = SpockCatalog::new(Root::open(&url(&dir)).unwrap());
    create(&catalog, "tenant", "docs").await;
    let sync = TempDir::new().unwrap();
    let go = sync.path().join("go");

    let exe = std::env::current_exe().unwrap();
    let children: Vec<_> = (0..WORKERS)
        .map(|w| {
            Command::new(&exe)
                .args(["catalog::cas_worker", "--exact", "--test-threads=1"])
                .env(RACE_ROOT, url(&dir))
                .env(RACE_WORKER, w.to_string())
                .env(CAS_GO, &go)
                .stdout(Stdio::null())
                .spawn()
                .unwrap()
        })
        .collect();
    while !(0..WORKERS).all(|w| sync.path().join(format!("ready-{w}")).exists()) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::write(&go, b"").unwrap();

    let mut codes: Vec<_> = children
        .into_iter()
        .map(|mut c| c.wait().unwrap().code())
        .collect();
    codes.sort();
    assert_eq!(codes, [Some(0), Some(3), Some(3), Some(3)]);
    let root = catalog
        .root()
        .namespace("tenant")
        .unwrap()
        .index("docs")
        .unwrap()
        .root_file();
    assert_eq!(root.read().await.unwrap().unwrap().pointer.version, 1);
}

/// The child side of `processes_cas_from_one_base_one_wins`: exit 0 on a win, 3 on `Conflict`.
#[tokio::test]
async fn cas_worker() {
    let (Ok(root), Ok(worker), Ok(go)) = (
        std::env::var(RACE_ROOT),
        std::env::var(RACE_WORKER),
        std::env::var(CAS_GO),
    ) else {
        return;
    };
    let go = Path::new(&go);
    let catalog = SpockCatalog::new(Root::open(&root).unwrap());
    let file = catalog
        .root()
        .namespace("tenant")
        .unwrap()
        .index("docs")
        .unwrap()
        .root_file();
    let base = file.read().await.unwrap().unwrap();
    std::fs::write(go.with_file_name(format!("ready-{worker}")), b"").unwrap();
    while !go.exists() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    match file
        .cas(&base, format!("file:///w{worker}.metadata.json"))
        .await
    {
        Ok(_) => std::process::exit(0),
        Err(Error::Conflict) => std::process::exit(3),
        Err(e) => panic!("worker {worker}: {e:?}"),
    }
}

/// Done when: creating an existing index fails.
#[tokio::test]
async fn creating_an_existing_index_fails() {
    let dir = TempDir::new().unwrap();
    let catalog = SpockCatalog::new(Root::open(&url(&dir)).unwrap());
    create(&catalog, "tenant", "docs").await;

    let err = catalog
        .create_table(&ns("tenant"), creation("docs"))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::TableAlreadyExists);

    let root = catalog
        .root()
        .namespace("tenant")
        .unwrap()
        .index("docs")
        .unwrap()
        .root_file();
    let err = root
        .create("file:///other.metadata.json".into())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::AlreadyExists(_)), "{err:?}");
    assert_eq!(root.read().await.unwrap().unwrap().pointer.version, 0);
}

/// Done when: listing returns the namespaces and indexes created.
#[tokio::test]
async fn listing_returns_created_namespaces_and_indexes() {
    let dir = TempDir::new().unwrap();
    let catalog = SpockCatalog::new(Root::open(&url(&dir)).unwrap());
    create(&catalog, "app-1", "docs").await;
    create(&catalog, "app-1", "logs_2").await;
    create(&catalog, "tenant_b", "docs").await;
    // A prefix without root.json and a prefix with an invalid name are not indexes.
    std::fs::create_dir_all(dir.path().join("app-1/half-made/data")).unwrap();
    std::fs::create_dir_all(dir.path().join("Not.A.Namespace")).unwrap();

    let root = catalog.root();
    assert_eq!(root.namespaces().await.unwrap(), ["app-1", "tenant_b"]);
    let app = root.namespace("app-1").unwrap();
    assert_eq!(app.indexes().await.unwrap(), ["docs", "logs_2"]);
    assert_eq!(
        root.namespace("tenant_b").unwrap().indexes().await.unwrap(),
        ["docs"]
    );
    assert!(
        root.namespace("empty")
            .unwrap()
            .indexes()
            .await
            .unwrap()
            .is_empty()
    );

    let tables = catalog.list_tables(&ns("app-1")).await.unwrap();
    let names: Vec<_> = tables.iter().map(|t| t.name()).collect();
    assert_eq!(names, ["docs", "logs_2"]);
    assert!(
        catalog
            .table_exists(&TableIdent::from_strs(["app-1", "docs"]).unwrap())
            .await
            .unwrap()
    );
    assert!(
        !catalog
            .table_exists(&TableIdent::from_strs(["app-1", "half-made"]).unwrap())
            .await
            .unwrap()
    );
}

#[test]
fn names_follow_the_naming_rule() {
    let dir = TempDir::new().unwrap();
    let root = Root::open(&url(&dir)).unwrap();
    for ok in ["a", "tenant-1", "logs_2", &"x".repeat(64)] {
        assert!(root.namespace(ok).is_ok(), "{ok}");
    }
    for bad in ["", "Upper", "dot.ted", "sla/sh", "spa ce", &"x".repeat(65)] {
        assert!(
            matches!(root.namespace(bad), Err(Error::Invalid(_))),
            "{bad}"
        );
    }
}

/// Done when: a crate `Transaction` (set a property) commits through `SpockCatalog`.
#[tokio::test]
async fn transaction_commits_through_the_catalog() {
    let dir = TempDir::new().unwrap();
    let catalog = SpockCatalog::new(Root::open(&url(&dir)).unwrap());
    create(&catalog, "tenant", "docs").await;
    let ident = TableIdent::from_strs(["tenant", "docs"]).unwrap();
    let before = catalog.load_table(&ident).await.unwrap();

    let tx = Transaction::new(&before);
    let tx = tx
        .update_table_properties()
        .set("spock.last-batch-id".to_string(), "7".to_string())
        .apply(tx)
        .unwrap();
    let committed = tx.commit(&catalog).await.unwrap();

    let after = catalog.load_table(&ident).await.unwrap();
    assert_eq!(after.metadata_location(), committed.metadata_location());
    assert_ne!(after.metadata_location(), before.metadata_location());
    assert_eq!(
        after
            .metadata()
            .properties()
            .get("spock.last-batch-id")
            .map(String::as_str),
        Some("7")
    );
    let head = catalog
        .index(&ident)
        .unwrap()
        .root_file()
        .read()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.pointer.version, 1);
    let log = after.metadata().metadata_log();
    assert_eq!(log.len(), 1);
    assert_eq!(
        Some(log[0].metadata_file.as_str()),
        before.metadata_location()
    );
}

/// Done when: the counters see every metadata read.
#[tokio::test]
async fn counters_see_every_metadata_read() {
    let dir = TempDir::new().unwrap();
    let catalog = SpockCatalog::new(Root::open(&url(&dir)).unwrap());
    create(&catalog, "tenant", "docs").await;
    let ident = TableIdent::from_strs(["tenant", "docs"]).unwrap();
    let counters = catalog.root().store().counters();

    let start = counters.snapshot();
    let table = catalog.load_table(&ident).await.unwrap();
    let load = counters.snapshot().since(&start);
    let size = |rel: &str| std::fs::metadata(dir.path().join(rel)).unwrap().len();
    let metadata_file = table
        .metadata_location()
        .unwrap()
        .rsplit('/')
        .next()
        .unwrap();
    let expected = size("tenant/docs/metadata/root.json")
        + size(&format!("tenant/docs/metadata/{metadata_file}"));
    assert_eq!(
        load.requests(Kind::Get),
        2,
        "root.json + metadata: {load:?}"
    );
    assert_eq!(load.bytes(Kind::Get), expected);
    assert_eq!(load.total_requests(), 2, "{load:?}");

    // A commit reads the root and the metadata, then writes metadata and root.
    let start = counters.snapshot();
    let tx = Transaction::new(&table);
    let tx = tx
        .update_table_properties()
        .set("k".to_string(), "v".to_string())
        .apply(tx)
        .unwrap();
    tx.commit(&catalog).await.unwrap();
    let commit = counters.snapshot().since(&start);
    // load_table for the refresh, then the catalog's own load, then the CAS's root read.
    assert_eq!(commit.requests(Kind::Get), 5, "{commit:?}");
    assert_eq!(commit.requests(Kind::Put), 2, "{commit:?}");

    // Range reads through iceberg's FileIO are counted too.
    let start = counters.snapshot();
    let location = table.metadata_location().unwrap();
    let reader = table
        .file_io()
        .new_input(location)
        .unwrap()
        .reader()
        .await
        .unwrap();
    assert_eq!(reader.read(0..16).await.unwrap().len(), 16);
    let range = counters.snapshot().since(&start);
    assert_eq!(range.requests(Kind::RangeGet), 1);
    assert_eq!(range.bytes(Kind::RangeGet), 16);
}

#[tokio::test]
async fn store_reads_writes_lists_and_deletes() {
    let dir = TempDir::new().unwrap();
    let store = Store::open(&url(&dir)).unwrap();
    store
        .write("a/x.bin", Bytes::from_static(b"0123456789"))
        .await
        .unwrap();
    store
        .write("a/b/y.bin", Bytes::from_static(b"y"))
        .await
        .unwrap();

    assert_eq!(
        &store.read_range("a/x.bin", 2..5).await.unwrap()[..],
        b"234"
    );
    assert_eq!(
        &store.read_suffix("a/x.bin", 10, 3).await.unwrap()[..],
        b"789"
    );
    assert_eq!(store.stat("a/x.bin").await.unwrap().unwrap().size, 10);
    assert!(store.stat("a/none").await.unwrap().is_none());
    assert!(matches!(
        store.read("a/none").await,
        Err(Error::NotFound(_))
    ));

    let err = store
        .write_if_not_exists("a/x.bin", Bytes::from_static(b"z"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::AlreadyExists(_)), "{err:?}");
    store
        .write_if_not_exists("a/z.bin", Bytes::from_static(b"z"))
        .await
        .unwrap();

    let mut listed: Vec<_> = store
        .list("a/")
        .await
        .unwrap()
        .into_iter()
        .map(|e| (e.key, e.is_dir))
        .collect();
    listed.sort();
    let expected = [("a/b/", true), ("a/x.bin", false), ("a/z.bin", false)];
    assert_eq!(listed, expected.map(|(k, d)| (k.to_string(), d)));

    store.delete("a/x.bin").await.unwrap();
    assert!(store.stat("a/x.bin").await.unwrap().is_none());

    let counts = store.counters().snapshot();
    assert_eq!(counts.requests(Kind::Put), 4);
    assert_eq!(counts.requests(Kind::RangeGet), 2);
    assert_eq!(counts.requests(Kind::Get), 1);
    assert_eq!(counts.requests(Kind::List), 1);
    assert_eq!(counts.requests(Kind::Delete), 1);
    assert_eq!(counts.requests(Kind::Head), 3);
}
