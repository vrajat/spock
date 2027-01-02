//! The OpenSearch-subset HTTP server over one namespace (feature `server`).
//!
//! `GET /` (an OpenSearch-compatible cluster info shape so Grafana detects OpenSearch),
//! `GET|POST /{index}/_search`, `GET|POST /{index}/_count`, `GET /{index}/_doc/{id}`,
//! `POST /_msearch`, `GET /{index}/_mapping`, `GET /{index}/_field_caps`, `GET /_cat/indices`
//! and `GET /{index}/_settings/{name}`. With the `ingest` feature, `POST /_bulk` and
//! `POST /{index}/_bulk` are also registered: they validate a batch against the target
//! index's contract and write it to that index's configured sink, while the read routes stay
//! read-only. Indexes open on first use and are kept; each request pins the view that is
//! current when it starts, and the first request after the refresh interval re-reads the root
//! and moves the index to a new head if there is one.
//!
//! Request work is bounded: [`ServerConfig::max_request_bytes`] caps any request body (a
//! larger body is a 413 `content_too_large_exception` before any index read), and
//! [`ServerConfig::max_msearch_items`] caps `_msearch` header/body pairs (more pairs are a 400
//! `illegal_argument_exception` before parsing or executing any item). A `_msearch` batch pins
//! one view per index it opens, and `_cat/indices` opens no readers only for the strictly
//! metadata-free `h=index` projection; any `status`/`health`/`docs.count` request resolves
//! availability per index and keeps an unopenable index as an unavailable row.
//!
//! Requests are handled by the futures that hyper polls on the connection task, so a request
//! is always polled to completion or dropped (a client that disconnects drops it). The block
//! cache also flushes registered blocks on a timer, so even a future that is polled once and
//! then parked cannot stall the reads that wait on its blocks.

#[cfg(feature = "ingest")]
mod bulk;
mod discovery;
mod handlers;
mod index;
mod msearch;

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use tokio::sync::OnceCell;

use crate::catalog::Namespace;
use crate::query::opensearch::OsError;
use crate::reader::ReaderConfig;

pub use index::IndexHandle;

/// Default cap on request body bytes (1 MiB).
pub const DEFAULT_MAX_REQUEST_BYTES: usize = 1_048_576;
/// Default cap on `_msearch` header/body pairs.
pub const DEFAULT_MAX_MSEARCH_ITEMS: usize = 64;

/// Server settings.
#[derive(Clone)]
pub struct ServerConfig {
    /// Reader settings of every index. The Foyer cache in `reader.cache` is opened once and
    /// shared by every index.
    pub reader: ReaderConfig,
    /// Minimum time between two root checks of an index; zero checks on every request.
    pub refresh: Duration,
    /// Largest accepted request body in bytes. Larger bodies get a 413
    /// `content_too_large_exception` before any index or storage read. Default 1 MiB.
    pub max_request_bytes: usize,
    /// Largest accepted `_msearch` item count (header/body pairs). Larger requests get a 400
    /// `illegal_argument_exception` before parsing or executing any item. Default 64.
    pub max_msearch_items: usize,
    /// Sinks that accept `_bulk` requests, by index name. An index without a sink is a 404.
    #[cfg(feature = "ingest")]
    pub ingest_sinks:
        std::collections::HashMap<String, std::sync::Arc<dyn crate::ingest::BatchSink>>,
}

impl std::fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("ServerConfig");
        d.field("reader", &self.reader)
            .field("refresh", &self.refresh)
            .field("max_request_bytes", &self.max_request_bytes)
            .field("max_msearch_items", &self.max_msearch_items);
        #[cfg(feature = "ingest")]
        d.field(
            "ingest_sinks",
            &self.ingest_sinks.keys().collect::<Vec<_>>(),
        );
        d.finish()
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            reader: ReaderConfig::default(),
            refresh: Duration::from_secs(1),
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            max_msearch_items: DEFAULT_MAX_MSEARCH_ITEMS,
            #[cfg(feature = "ingest")]
            ingest_sinks: std::collections::HashMap::new(),
        }
    }
}

/// What the routes share. No lock is held across an await.
pub(crate) struct App {
    pub(crate) namespace: Namespace,
    pub(crate) config: ServerConfig,
    indexes: Mutex<std::collections::HashMap<String, Arc<OnceCell<Arc<IndexHandle>>>>>,
}

impl App {
    /// The open index `name`, opening it on first use. A name that is not a valid index name
    /// of the namespace, or an index that does not exist, is a 404.
    pub(crate) async fn index(&self, name: &str) -> Result<Arc<IndexHandle>, OsError> {
        let not_found = || {
            OsError::new(
                404,
                "index_not_found_exception",
                format!("no such index [{name}]"),
            )
        };
        let index_ref = self.namespace.index(name).map_err(|_| not_found())?;
        let cell = self
            .indexes
            .lock()
            .unwrap()
            .entry(name.to_string())
            .or_default()
            .clone();
        let opened = cell
            .get_or_try_init(|| async {
                IndexHandle::open(&index_ref, &self.config)
                    .await
                    .map(Arc::new)
            })
            .await;
        match opened {
            Ok(handle) => Ok(handle.clone()),
            Err(e) => {
                // Do not keep a cell for a name that never opened.
                let mut map = self.indexes.lock().unwrap();
                if map
                    .get(name)
                    .is_some_and(|c| Arc::ptr_eq(c, &cell) && !c.initialized())
                {
                    map.remove(name);
                }
                Err(match e {
                    crate::Error::NotFound(_) => not_found(),
                    other => other.into(),
                })
            }
        }
    }
}

/// The router over `namespace` with the default [`ServerConfig`].
pub fn router(namespace: Namespace) -> Router {
    router_with(namespace, ServerConfig::default())
}

/// The router over `namespace`.
pub fn router_with(namespace: Namespace, config: ServerConfig) -> Router {
    let max_request_bytes = config.max_request_bytes;
    let app = Arc::new(App {
        namespace,
        config,
        indexes: Mutex::default(),
    });
    let router = Router::new()
        .route("/", get(handlers::info))
        .route(
            "/{index}/_search",
            get(handlers::search).post(handlers::search),
        )
        .route(
            "/{index}/_count",
            get(handlers::count).post(handlers::count),
        )
        .route("/{index}/_doc/{id}", get(handlers::doc))
        .route("/_msearch", post(msearch::msearch))
        .route("/{index}/_mapping", get(discovery::mapping))
        .route("/{index}/_field_caps", get(discovery::field_caps))
        .route("/_cat/indices", get(discovery::cat_indices))
        .route("/{index}/_settings/{name}", get(discovery::settings));
    #[cfg(feature = "ingest")]
    let router = router
        .route("/_bulk", post(bulk::bulk))
        .route("/{index}/_bulk", post(bulk::bulk_index));
    router
        .fallback(handlers::not_found)
        .layer(DefaultBodyLimit::max(max_request_bytes))
        .layer(axum::middleware::map_response(handlers::json_errors))
        .with_state(app)
}

/// Serves `namespace` on `listener` until `shutdown` completes.
pub async fn serve(
    namespace: Namespace,
    config: ServerConfig,
    listener: tokio::net::TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, router_with(namespace, config))
        .with_graceful_shutdown(shutdown)
        .await
}
