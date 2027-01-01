//! Catalog: `root.json` CAS, root / namespace / index addressing, and the iceberg `Catalog`.

pub mod iceberg_io;

#[allow(clippy::module_inception)]
pub mod catalog;
pub mod namespace;
pub mod root;

pub use catalog::SpockCatalog;
pub use namespace::{IndexRef, Namespace, Root, validate_name};
pub use root::{Head, Pointer, RootFile, Tag};
