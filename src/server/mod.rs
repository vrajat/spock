//! The OpenSearch-subset HTTP server over one namespace (feature `server`).
//!
//! `GET /`, `GET|POST /{index}/_search`, `GET|POST /{index}/_count` and
//! `GET /{index}/_doc/{id}`. The server only reads. Indexes open on first use and are kept; each
//! request pins the view that is current when it starts, and the first request after the refresh
//! interval re-reads the root and moves the index to a new head if there is one.
//!
//! Requests are handled by the futures that hyper polls on the connection task, so a request
//! is always polled to completion or dropped (a client that disconnects drops it). The block
//! cache also flushes registered blocks on a timer, so even a future that is polled once and
//! then parked cannot stall the reads that wait on its blocks.

mod handlers;
mod index;

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use tokio::sync::OnceCell;

use crate::catalog::Namespace;
use crate::index::cache::BlockCache;
use crate::query::opensearch::OsError;
use crate::reader::ReaderConfig;

pub use index::IndexHandle;

/// Server settings.
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// Reader settings of every index. The block cache is per index.
    pub reader: ReaderConfig,
    /// Minimum time between two root checks of an index; zero checks on every request.
    pub refresh: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            reader: ReaderConfig::default(),
            refresh: Duration::from_secs(1),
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

/// The router over `namespace`. The disk cache directory is not cleaned here; see [`serve`].
pub fn router_with(namespace: Namespace, config: ServerConfig) -> Router {
    let app = Arc::new(App {
        namespace,
        config,
        indexes: Mutex::default(),
    });
    Router::new()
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
        .fallback(handlers::not_found)
        .layer(axum::middleware::map_response(handlers::json_errors))
        .with_state(app)
}

/// Removes the leftovers of older layouts from the disk cache directory, if there is one (see
/// [`BlockCache::housekeeping`]). Returns the number of files removed.
pub async fn clean_disk_cache(config: &ServerConfig) -> std::io::Result<usize> {
    let Some(dir) = config.reader.disk_cache.clone() else {
        return Ok(0);
    };
    if !dir.exists() {
        return Ok(0);
    }
    tokio::task::spawn_blocking(move || BlockCache::housekeeping(&dir))
        .await
        .map_err(std::io::Error::other)?
}

/// Cleans the disk cache directory, then serves `namespace` on `listener` until `shutdown`
/// completes.
pub async fn serve(
    namespace: Namespace,
    config: ServerConfig,
    listener: tokio::net::TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    clean_disk_cache(&config).await?;
    axum::serve(listener, router_with(namespace, config))
        .with_graceful_shutdown(shutdown)
        .await
}
