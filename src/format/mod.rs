//! On-storage formats: the Tantivy schema and document type, and segment files.

pub mod analysis;
pub mod deletes;
pub mod puffin;
pub mod schema;
pub mod segment;
pub mod synonyms;

pub use schema::TimestampConfig;
