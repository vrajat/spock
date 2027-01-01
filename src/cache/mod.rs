//! The Foyer segment and metadata caches and the coalescing block fetcher in front of them.

mod block;
mod segment_cache;

pub use block::{BLOCK, BlockCache, COALESCE_EXTRA, CacheStats, FLUSH_AFTER, plan_runs};
pub use segment_cache::{
    CacheConfig, ClassOpenTimings, ClassStats, DroppedWrites, OpenTimings, SegmentCache,
};
