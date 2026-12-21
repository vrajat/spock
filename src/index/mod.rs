//! The read side of a snapshot: block cache and the Tantivy `Directory`.

pub mod cache;
pub mod directory;
mod segment_cache;

pub use segment_cache::{
    CacheConfig, ClassOpenTimings, ClassStats, DroppedWrites, OpenTimings, SegmentCache,
};
