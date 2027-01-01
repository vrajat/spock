//! P2.1: spock on an `s3://` root. Every test returns early unless `SPOCK_S3_TEST_URL` names a
//! bucket and prefix (`s3://bucket/some/prefix`); region, credentials and an optional
//! `SPOCK_S3_ENDPOINT` come from the environment. Each test works under its own uuid prefix
//! and removes it at the end.

use super::common;

use bytes::Bytes;
use common::cli::{Cli, run_flow};
use spock::catalog::{IndexRef, Root};
use spock::storage::{Kind, Store};
use spock::writer::Writer;
use spock::{Error, Result};

/// A root URL unique to one test, or `None` when S3 tests are off.
fn s3_root() -> Option<String> {
    let base = std::env::var("SPOCK_S3_TEST_URL").ok()?;
    Some(format!(
        "{}/{}",
        base.trim_end_matches('/'),
        uuid::Uuid::new_v4()
    ))
}

fn index_at(url: &str) -> IndexRef {
    Root::open(url)
        .unwrap()
        .namespace("ns")
        .unwrap()
        .index("idx")
        .unwrap()
}

/// Deletes everything the test wrote.
async fn cleanup(url: &str) {
    Store::open(url)
        .unwrap()
        .delete_prefix("ns/")
        .await
        .unwrap();
}

/// Done when (AC9): the P1.10 flow gives the same results on a real S3 prefix as on `file://`.
#[test]
fn the_cli_flow_matches_file_root() {
    let Some(url) = s3_root() else { return };
    let on_file = run_flow(&Cli::new());
    let on_s3 = run_flow(&Cli::at(&url));
    assert_eq!(on_s3, on_file);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(cleanup(&url));
}

/// Done when: two writers racing from the same base give exactly one `Conflict` from the root
/// CAS (a 412 on `If-Match`), and the root names the winner's metadata.
#[tokio::test(flavor = "multi_thread")]
async fn two_racing_root_swaps_give_one_conflict() {
    let Some(url) = s3_root() else { return };
    let index = index_at(&url);
    Writer::create_index(&index).await.unwrap();
    let root = index.root_file();
    let base = root.read().await.unwrap().unwrap();
    assert!(matches!(base.tag, spock::catalog::Tag::ETag(_)));

    let swap = |name: &str| {
        let root = root.clone();
        let base = base.clone();
        let location = format!("{url}/ns/idx/metadata/{name}.metadata.json");
        async move { (location.clone(), root.cas(&base, location).await) }
    };
    let ((loc_a, a), (loc_b, b)) = tokio::join!(swap("a"), swap("b"));
    let results: Vec<Result<_>> = vec![a, b];
    let wins: Vec<_> = results.iter().filter(|r| r.is_ok()).collect();
    let conflicts = results
        .iter()
        .filter(|r| matches!(r, Err(Error::Conflict)))
        .count();
    assert_eq!((wins.len(), conflicts), (1, 1), "{results:?}");

    let head = root.read().await.unwrap().unwrap();
    let winner = if results[0].is_ok() { loc_a } else { loc_b };
    assert_eq!(head.pointer.metadata_location, winner);
    assert_eq!(head.pointer.version, base.pointer.version + 1);
    // The tag the winner got back is the ETag of what it wrote.
    let won = results.into_iter().find_map(|r| r.ok()).unwrap();
    assert_eq!(won.tag, head.tag);
    // A swap from the old tag still conflicts.
    let late = root.cas(&base, "late".into()).await.unwrap_err();
    assert!(matches!(late, Error::Conflict), "{late:?}");
    cleanup(&url).await;
}

/// Done when: creating an index that exists fails with `AlreadyExists`, through the writer and
/// through the root's `If-None-Match: *`, and leaves the root as it was.
#[tokio::test(flavor = "multi_thread")]
async fn creating_an_existing_index_fails() {
    let Some(url) = s3_root() else { return };
    let index = index_at(&url);
    Writer::create_index(&index).await.unwrap();
    let before = index.root_file().read().await.unwrap().unwrap();

    let again = Writer::create_index(&index).await.unwrap_err();
    assert!(matches!(again, Error::AlreadyExists(_)), "{again:?}");
    let raced = index
        .root_file()
        .create("s3://elsewhere/x.metadata.json".into())
        .await
        .unwrap_err();
    assert!(matches!(raced, Error::AlreadyExists(_)), "{raced:?}");
    assert_eq!(index.root_file().read().await.unwrap().unwrap(), before);
    cleanup(&url).await;
}

/// A segment larger than one part goes up through the multipart writer, counts as initiate,
/// each part and complete (five PUTs for 20 MiB in 8 MiB parts) and reads back intact; the LIST entry carries its last-modified time, and URLs round-trip.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_upload_is_multipart_and_lists_with_a_modification_time() {
    let Some(url) = s3_root() else { return };
    let store = Store::open(&url).unwrap();
    assert!(store.local_root().is_none());
    let key = "ns/idx/data/big.seg.puffin";
    assert_eq!(store.key_of(&store.url_of(key)).unwrap(), key);

    let part = vec![7u8; 1 << 20];
    let parts = 20;
    let mut writer = store.writer(key).await.unwrap();
    for _ in 0..parts {
        writer.write(Bytes::from(part.clone())).await.unwrap();
    }
    let size = writer.close().await.unwrap();
    assert_eq!(size, (parts << 20) as u64);
    let counts = store.counters().snapshot();
    assert_eq!(
        counts.requests(Kind::Put),
        1 + 3 + 1,
        "initiate, 3 parts, complete"
    );
    assert_eq!(counts.bytes(Kind::Put), size);

    assert_eq!(store.stat(key).await.unwrap().unwrap().size, size);
    let tail = store.read_suffix(key, size, 16).await.unwrap();
    assert_eq!(&tail[..], &[7u8; 16]);
    let listed = store.list("ns/idx/data/").await.unwrap();
    assert_eq!(listed.len(), 1);
    assert!(listed[0].last_modified_ms.is_some(), "{listed:?}");
    cleanup(&url).await;
}
