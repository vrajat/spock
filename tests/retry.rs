//! Read retry: a local HTTP server answers throttling errors for its first requests, then
//! serves the object. Needs the `server` feature (axum is the test server).
#![cfg(feature = "server")]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::http::{StatusCode, Uri, header};
use axum::response::IntoResponse;
use bytes::Bytes;
use spock::Error;
use spock::storage::{Kind, RetryPolicy, Store, StoreOptions};

/// Fails the first `fail_first` requests with `status`; a path ending in `missing` is 404.
async fn serve(fail_first: u64, status: StatusCode) -> (String, Arc<AtomicU64>) {
    let hits = Arc::new(AtomicU64::new(0));
    let seen = hits.clone();
    let app = Router::new().fallback(move |uri: Uri| {
        let seen = seen.clone();
        async move {
            let n = seen.fetch_add(1, Ordering::SeqCst);
            if uri.path().ends_with("missing") {
                return (StatusCode::NOT_FOUND, "<Error><Code>NoSuchKey</Code></Error>")
                    .into_response();
            }
            if n < fail_first {
                let body = "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>";
                return (status, [(header::RETRY_AFTER, "60")], body).into_response();
            }
            ([(header::CONTENT_TYPE, "application/octet-stream")], "hello").into_response()
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), hits)
}

fn store(endpoint: String, max_attempts: u32) -> Store {
    Store::open_with(
        "s3://bucket/prefix",
        &StoreOptions {
            retry: RetryPolicy {
                max_attempts,
                base_delay: Duration::from_millis(1),
                max_delay: Duration::from_millis(10),
            },
            s3_endpoint: Some(endpoint),
            s3_credentials: Some(("key".into(), "secret".into())),
        },
    )
    .unwrap()
}

#[tokio::test]
async fn read_retries_throttling_until_it_succeeds() {
    for status in [
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::TOO_MANY_REQUESTS,
    ] {
        let (endpoint, hits) = serve(3, status).await;
        let store = store(endpoint, 5);
        let got = store.read("obj").await.unwrap();
        assert_eq!(got, Bytes::from_static(b"hello"), "{status}");
        assert_eq!(hits.load(Ordering::SeqCst), 4, "{status}");
        let counts = store.counters().snapshot();
        assert_eq!(counts.requests(Kind::Get), 4, "each attempt is a request");
        assert_eq!(counts.retries(), 3);
        assert_eq!(counts.bytes(Kind::Get), 5, "only the success moved bytes");
    }
}

#[tokio::test]
async fn range_read_head_and_scope_count_retries() {
    let (endpoint, hits) = serve(2, StatusCode::SERVICE_UNAVAILABLE).await;
    let store = store(endpoint, 5);
    let (res, counts) =
        spock::storage::Counters::scope(async { store.read_range("obj", 0..5).await }).await;
    res.unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 3);
    assert_eq!(counts.requests(Kind::RangeGet), 3);
    assert_eq!(counts.retries(), 2);

    let (endpoint, _) = serve(1, StatusCode::TOO_MANY_REQUESTS).await;
    let store = store_for_head(endpoint);
    let meta = store.stat("obj").await.unwrap().unwrap();
    assert_eq!(meta.size, 5);
    assert_eq!(store.counters().snapshot().requests(Kind::Head), 2);
}

fn store_for_head(endpoint: String) -> Store {
    store(endpoint, 5)
}

#[tokio::test]
async fn gives_up_after_max_attempts() {
    let (endpoint, hits) = serve(100, StatusCode::SERVICE_UNAVAILABLE).await;
    let store = store(endpoint, 3);
    let err = store.read("obj").await.unwrap_err();
    assert!(!matches!(err, Error::NotFound(_)), "{err}");
    assert_eq!(hits.load(Ordering::SeqCst), 3);
    assert_eq!(store.counters().snapshot().retries(), 2);
}

#[tokio::test]
async fn not_found_is_not_retried() {
    let (endpoint, hits) = serve(0, StatusCode::SERVICE_UNAVAILABLE).await;
    let store = store(endpoint, 5);
    let err = store.read("missing").await.unwrap_err();
    assert!(matches!(err, Error::NotFound(_)), "{err}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let counts = store.counters().snapshot();
    assert_eq!(counts.requests(Kind::Get), 1);
    assert_eq!(counts.retries(), 0);
}

#[tokio::test]
async fn writes_are_not_retried() {
    let (endpoint, hits) = serve(100, StatusCode::SERVICE_UNAVAILABLE).await;
    let store = store(endpoint, 5);
    store
        .write_if_not_exists("obj", Bytes::from_static(b"x"))
        .await
        .unwrap_err();
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert_eq!(store.counters().snapshot().retries(), 0);
}
