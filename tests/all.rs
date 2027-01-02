mod common;

#[path = "all/analyze.rs"]
mod analyze;
#[path = "all/batch.rs"]
mod batch;
#[cfg(feature = "bench")]
#[path = "all/bench_smoke.rs"]
mod bench_smoke;
#[path = "all/cache.rs"]
mod cache;
#[path = "all/catalog.rs"]
mod catalog;
#[path = "all/cli.rs"]
mod cli;
#[path = "all/cold.rs"]
mod cold;
#[path = "all/expire.rs"]
mod expire;
#[cfg(feature = "server")]
#[path = "all/grafana.rs"]
mod grafana;
#[cfg(feature = "ingest")]
#[path = "all/ingest.rs"]
mod ingest;
#[path = "all/merge.rs"]
mod merge;
#[path = "all/merge_memory.rs"]
mod merge_memory;
#[path = "all/opensearch.rs"]
mod opensearch;
#[path = "all/query_parser.rs"]
mod query_parser;
#[path = "all/reader.rs"]
mod reader;
#[cfg(feature = "server")]
#[path = "all/retry.rs"]
mod retry;
#[path = "all/s3.rs"]
mod s3;
#[path = "all/segment.rs"]
mod segment;
#[cfg(feature = "server")]
#[path = "all/server.rs"]
mod server;
#[path = "all/snapshot.rs"]
mod snapshot;
#[path = "all/synonyms.rs"]
mod synonyms;
#[path = "all/terms_bench.rs"]
mod terms_bench;
#[path = "all/writer.rs"]
mod writer;
#[path = "all/writer_memory.rs"]
mod writer_memory;
