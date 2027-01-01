//! Object storage: the counted store and local root CAS.

pub mod local_cas;
pub mod store;

pub use store::{
    Counters, Counts, Kind, ListEntry, ObjectMeta, RetryPolicy, Store, StoreOptions, spawn_blocking,
};
