//! spock: Tantivy search indexes on object storage, with Apache Iceberg v3 as the metadata layer.

#[cfg(feature = "bench")]
pub mod bench;
pub mod cache;
pub mod catalog;
pub mod failpoint;
pub mod format;
pub mod index;
pub mod ingest;
pub mod maintainer;
pub mod query;
pub mod reader;
#[cfg(feature = "server")]
pub mod server;
pub mod storage;
pub mod table;
pub mod writer;

/// Errors returned by spock.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// A conditional root write lost the race: the root changed since it was read.
    #[error("commit conflict: the root changed since it was read")]
    Conflict,
    /// The base changed so that the prepared change no longer applies; redo it.
    #[error("stale: {0}")]
    Stale(String),
    /// The object or index already exists.
    #[error("already exists: {0}")]
    AlreadyExists(String),
    /// The object or index does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// A namespace or index name, URL or path that spock does not accept.
    #[error("invalid: {0}")]
    Invalid(String),
    /// A newer batch id committed first, so this batch must not be applied (exit code 3).
    #[error("lost race: batch {batch_id} is not newer than the index's last batch {last}")]
    LostRace { batch_id: u64, last: u64 },
    /// A bad batch line; `line` counts from 1.
    #[error("batch line {line}: {reason}")]
    Batch { line: u64, reason: String },
    /// A feature that is not built yet.
    #[error("unsupported: {0}")]
    Unsupported(String),
    /// The streaming ingest buffer failed.
    #[error("buffer: {0}")]
    Buffer(String),
    /// Another buffer consumer took over this source.
    #[error("fenced: another buffer consumer took over")]
    Fenced,
    #[error("storage: {0}")]
    Storage(#[from] opendal::Error),
    #[error("iceberg: {0}")]
    Iceberg(#[from] iceberg::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("tantivy: {0}")]
    Tantivy(#[from] tantivy::TantivyError),
}

/// Result with the crate [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// The iceberg error kind this error maps to.
    fn iceberg_kind(&self) -> iceberg::ErrorKind {
        use iceberg::ErrorKind as K;
        match self {
            Error::Conflict | Error::Stale(_) => K::CatalogCommitConflicts,
            Error::AlreadyExists(_) => K::TableAlreadyExists,
            Error::NotFound(_) => K::TableNotFound,
            Error::Invalid(_) | Error::Batch { .. } | Error::LostRace { .. } => K::DataInvalid,
            Error::Unsupported(_) => K::FeatureUnsupported,
            Error::Iceberg(e) => e.kind(),
            Error::Buffer(_) | Error::Fenced => K::Unexpected,
            Error::Storage(_) | Error::Io(_) | Error::Json(_) | Error::Tantivy(_) => K::Unexpected,
        }
    }
}

impl From<Error> for iceberg::Error {
    /// Maps spock errors to iceberg kinds. `Conflict` becomes a retryable
    /// `CatalogCommitConflicts`, so `Transaction::commit` retries it; `Stale` is a
    /// non-retryable one.
    fn from(e: Error) -> Self {
        match e {
            Error::Iceberg(inner) => inner,
            other => iceberg::Error::new(other.iceberg_kind(), other.to_string())
                .with_retryable(matches!(other, Error::Conflict)),
        }
    }
}
