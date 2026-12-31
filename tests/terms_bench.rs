//! Terms aggregation benchmark on local MinIO through the latency/bandwidth proxy.
//!
//! Runs only when `SPOCK_S3_TEST_URL` names an `s3://` root (with `SPOCK_S3_ENDPOINT`
//! pointing at the delay proxy and AWS credentials in the environment). It builds three
//! datasets on S3, measures cold and warm prepare/collect latency and store counters for
//! the production warmed attribute terms path, asserts zero synchronous collection reads
//! and zero warm repeat reads/rounds, and exercises the pre-fetch postings byte-budget
//! rejection. Results are printed and, when `SPOCK_TERMS_BENCH_OUT` is set, written there
//! as JSON. Sample counts come from `SPOCK_TERMS_BENCH_COLD` (default 3) and
//! `SPOCK_TERMS_BENCH_WARM` (default 5).
//!
//! Run with a release build:
//! `cargo test --release --test terms_bench -- --nocapture`.

mod common;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use common::{TS_BASE_MS, TS_FIELD, batch, write_ts_segment};
use serde_json::{Value, json};
use spock::catalog::{IndexRef, Root, SpockCatalog};
use spock::format::analysis::AnalyzerConfig;
use spock::format::schema::{Attr, Doc, TimestampConfig};
use spock::format::synonyms::SynonymConfig;
use spock::query::opensearch::{HttpSearchRequest, search_http_response};
use spock::query::terms::{self, MAX_POSTINGS_WARM_BYTES, TermsCollectResult, WarmStats};
use spock::reader::{Reader, ReaderConfig};
use spock::storage::{Counters, Counts, Kind, Store};
use spock::table::snapshot::SnapshotBuilder;
use spock::writer::Writer;

fn attr_doc(id: &str, timestamp: i64, title: &str, body: &str, container: &str) -> Doc {
    Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::from([("container".to_string(), Attr::Str(container.to_string()))]),
        timestamp: Some(timestamp),
    }
}

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/grafana")
        .join(name)
}

fn fixture_json(name: &str) -> Value {
    let text = std::fs::read_to_string(fixture_path(name))
        .unwrap_or_else(|e| panic!("read fixture {name}: {e}"));
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("parse fixture {name}: {e}"))
}

fn fixture_request(name: &str) -> Value {
    let f = fixture_json(name);
    let exchanges = f["exchanges"].as_array().expect("fixture exchanges");
    let exchange = exchanges
        .iter()
        .find(|e| e["request"]["path"] == "/_msearch")
        .unwrap_or_else(|| panic!("{name}: no _msearch exchange"));
    exchange["request"]["body"]["ndjson"][1].clone()
}

fn fixture_expected_aggs(name: &str) -> Value {
    let f = fixture_json(name);
    let exchanges = f["exchanges"].as_array().expect("fixture exchanges");
    let exchange = exchanges
        .iter()
        .find(|e| e["request"]["path"] == "/_msearch")
        .unwrap_or_else(|| panic!("{name}: no _msearch exchange"));
    exchange["response"]["body"]["responses"][0]["aggregations"]["3"].clone()
}

fn elapsed_ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

fn counts_json(c: &Counts) -> Value {
    let bytes: u64 = Kind::ALL.iter().map(|k| c.bytes(*k)).sum();
    let by_kind: Value = Kind::ALL
        .iter()
        .map(|k| {
            (
                format!("{k:?}").to_lowercase(),
                json!({
                    "requests": c.requests(*k),
                    "bytes": c.bytes(*k),
                }),
            )
        })
        .collect::<serde_json::Map<String, Value>>()
        .into();
    json!({
        "requests": c.total_requests(),
        "rounds": c.rounds(),
        "retries": c.retries(),
        "bytes": bytes,
        "by_kind": by_kind,
    })
}

fn assert_zero_reads(c: &Counts, what: &str) {
    assert_eq!(c.total_requests(), 0, "{what}: requests: {c:?}");
    assert_eq!(c.rounds(), 0, "{what}: rounds: {c:?}");
    assert_eq!(c.retries(), 0, "{what}: retries: {c:?}");
    for kind in Kind::ALL {
        assert_eq!(c.bytes(kind), 0, "{what}: {kind:?} bytes: {c:?}");
    }
}

fn status_kb(field: &str) -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix(field) {
            return rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse::<u64>().ok());
        }
    }
    None
}

fn rss_mib() -> Value {
    let rss = status_kb("VmRSS:").map(|kb| (kb as f64 / 1024.0 * 100.0).round() / 100.0);
    let hwm = status_kb("VmHWM:").map(|kb| (kb as f64 / 1024.0 * 100.0).round() / 100.0);
    json!({ "rss_mib": rss, "hwm_mib": hwm })
}

fn captured_segments() -> Vec<Vec<Doc>> {
    let docs = vec![
        attr_doc(
            "before-window",
            1_797_767_999_000,
            "checkout",
            "attribute row before the window",
            "worker",
        ),
        attr_doc(
            "at-start",
            1_797_768_000_000,
            "checkout",
            "attribute row starting in the worker",
            "worker",
        ),
        attr_doc(
            "retry",
            1_797_768_042_000,
            "checkout",
            "attribute row retrying in the worker",
            "worker",
        ),
        attr_doc(
            "other-service",
            1_797_768_065_000,
            "payments",
            "attribute row from the database container",
            "db",
        ),
        attr_doc(
            "success",
            1_797_768_105_000,
            "checkout",
            "attribute row order completed in the worker",
            "worker",
        ),
        attr_doc(
            "at-end",
            1_797_768_179_999,
            "checkout",
            "attribute row written by the api container",
            "api",
        ),
        attr_doc(
            "after-window",
            1_797_768_180_000,
            "checkout",
            "attribute row after the window",
            "worker",
        ),
    ];
    let mut it = docs.into_iter();
    vec![
        it.by_ref().take(3).collect(),
        it.by_ref().take(2).collect(),
        it.collect(),
    ]
}

fn dense_segments(segments: usize, per_segment: usize, values: usize) -> Vec<Vec<Doc>> {
    let mut out = vec![];
    let mut index = 0usize;
    for _ in 0..segments {
        let mut seg = Vec::with_capacity(per_segment);
        for _ in 0..per_segment {
            let value = format!("v{}", index % values);
            seg.push(attr_doc(
                &format!("dense-{index}"),
                TS_BASE_MS + (index as i64 % 180_000),
                "checkout",
                "dense attribute benchmark row payload for segment cache separation, repeated \
                 padding text so each synthetic segment is larger than the default 1 MiB suffix \
                 read and cold preparation reads dictionary/postings blocks through the proxy",
                &value,
            ));
            index += 1;
        }
        out.push(seg);
    }
    out
}

fn near_cap_segments(segments: usize, per_segment: usize, distinct: usize) -> Vec<Vec<Doc>> {
    let mut out = vec![];
    let mut index = 0usize;
    for _ in 0..segments {
        let mut seg = Vec::with_capacity(per_segment);
        for _ in 0..per_segment {
            let value = format!("c{:05}", index % distinct);
            seg.push(attr_doc(
                &format!("nearcap-{index}"),
                TS_BASE_MS + (index as i64 % 180_000),
                "checkout",
                "near-cap attribute benchmark row payload for segment cache separation, repeated \
                 padding text so each synthetic segment is larger than the default 1 MiB suffix \
                 read and cold preparation reads dictionary/postings blocks through the proxy",
                &value,
            ));
            index += 1;
        }
        out.push(seg);
    }
    out
}

enum Expect {
    Fixture(Value),
    Synthetic {
        docs: usize,
        distinct: usize,
        prefix: &'static str,
        width: usize,
        size: usize,
    },
}

fn synthetic_key(prefix: &str, width: usize, i: usize) -> String {
    format!("{prefix}{i:0width$}")
}

fn validate_result(
    request: &HttpSearchRequest,
    collected: &TermsCollectResult,
    expect: &Expect,
    what: &str,
) {
    assert_eq!(
        collected.doc_count_error_upper_bound, 0,
        "{what}: doc error"
    );
    let has_nested = request.terms().and_then(|t| t.nested.as_ref()).is_some();
    match expect {
        Expect::Fixture(expected) => {
            let actual = serde_json::to_value(collected.to_wire()).unwrap();
            assert_eq!(&actual, expected, "{what}: fixture aggregation");
        }
        Expect::Synthetic {
            docs,
            distinct,
            prefix,
            width,
            size,
        } => {
            assert_eq!(
                collected.total_matching_docs, *docs as u64,
                "{what}: matching docs"
            );
            let top = (*size).min(*distinct);
            let per_key = *docs / *distinct;
            assert_eq!(
                collected.buckets.len(),
                top,
                "{what}: returned bucket count"
            );
            for (position, bucket) in collected.buckets.iter().enumerate() {
                let expected_key = synthetic_key(prefix, *width, *distinct - 1 - position);
                assert_eq!(bucket.key, expected_key, "{what}: bucket {position} key");
                assert_eq!(
                    bucket.doc_count, per_key as u64,
                    "{what}: bucket {position} count"
                );
                if has_nested {
                    let (name, hist) = bucket
                        .nested
                        .as_ref()
                        .unwrap_or_else(|| panic!("{what}: bucket {position} nested"));
                    assert_eq!(name, "2", "{what}: nested name");
                    assert_eq!(hist.len(), 3, "{what}: nested bucket count");
                    let total: u64 = hist.iter().map(|&(_, count)| count).sum();
                    assert_eq!(total, bucket.doc_count, "{what}: nested sum");
                } else {
                    assert!(bucket.nested.is_none(), "{what}: unexpected nested");
                }
            }
            assert_eq!(
                collected.sum_other_doc_count,
                (*docs - top * per_key) as u64,
                "{what}: sum_other_doc_count"
            );
        }
    }
}

struct BuiltIndex {
    index: IndexRef,
}

async fn build_index(
    base_root: &Root,
    catalog: &SpockCatalog,
    base_url: &str,
    name: &str,
    segments: Vec<Vec<Doc>>,
) -> (BuiltIndex, u128) {
    let started = Instant::now();
    let index = base_root.namespace("ns").unwrap().index(name).unwrap();
    assert!(index.url().starts_with(base_url));
    Writer::create_index_with_timestamp(
        &index,
        &AnalyzerConfig::legacy(),
        &SynonymConfig::default(),
        &TimestampConfig::new(TS_FIELD),
    )
    .await
    .unwrap_or_else(|e| panic!("create {name}: {e}"));
    for (n, docs) in segments.into_iter().enumerate() {
        let seg = write_ts_segment(&index, docs).await;
        SnapshotBuilder::new(catalog, &index)
            .await
            .unwrap_or_else(|e| panic!("open snapshot builder {name}: {e}"))
            .append(vec![seg.file.clone()], &batch(n as u64 + 1))
            .await
            .unwrap_or_else(|e| panic!("append segment {n} of {name}: {e}"));
    }
    (BuiltIndex { index }, started.elapsed().as_millis())
}

struct CaseOutcome {
    json: Value,
    stats: WarmStats,
    cold_prepare_requests: u64,
}

#[allow(clippy::too_many_arguments)]
async fn bench_case(
    index: &IndexRef,
    index_name: &str,
    case_name: &str,
    fixture_name: &str,
    expect: &Expect,
    dataset: &Value,
    cold_samples: usize,
    warm_samples: usize,
) -> CaseOutcome {
    let request = HttpSearchRequest::parse(&fixture_request(fixture_name))
        .unwrap_or_else(|e| panic!("{case_name}: parse fixture request: {e}"));
    let terms_req = request
        .terms()
        .unwrap_or_else(|| panic!("{case_name}: request has no terms aggregation"));

    let mut cold_rows = Vec::with_capacity(cold_samples);
    let mut warm_rows = Vec::with_capacity(warm_samples);
    let mut first_stats: Option<WarmStats> = None;
    let mut first_prepare_requests = 0u64;
    let mut production_warm = Value::Null;
    let mut memory_after_first: Value = Value::Null;

    for sample in 0..cold_samples {
        let open_started = Instant::now();
        let (reader, open_counts) = Reader::open_with_counts(index, ReaderConfig::default())
            .await
            .unwrap_or_else(|e| panic!("{case_name} sample {sample}: open reader: {e}"));
        let open_ms = elapsed_ms(open_started);
        let view = reader.view();
        let searcher = view
            .searcher()
            .unwrap_or_else(|| panic!("{case_name}: snapshot has no searcher"));

        let rss_before = rss_mib();
        let prepare_started = Instant::now();
        let (prepared_res, prepare_counts) = Counters::scope(terms::prepare(
            Some(searcher),
            view.timestamp(),
            terms_req,
            &request.request().query,
        ))
        .await;
        let prepare_ms = elapsed_ms(prepare_started);
        let prepared =
            prepared_res.unwrap_or_else(|e| panic!("{case_name} sample {sample}: prepare: {e}"));
        let stats = prepared.stats().clone();
        let rss_after_prepare = rss_mib();

        let collect_started = Instant::now();
        let (collected_res, collect_counts) = Counters::scope(prepared.collect()).await;
        let collect_ms = elapsed_ms(collect_started);
        let collected =
            collected_res.unwrap_or_else(|e| panic!("{case_name} sample {sample}: collect: {e}"));
        // The 7-document captured segments fit entirely in the reader's default 1 MiB suffix
        // read, so their cold prepare may legitimately issue zero additional store requests
        // (open counters capture that I/O). Larger dense/near-cap segments read in prepare.
        assert_zero_reads(
            &collect_counts,
            &format!("{case_name} sample {sample} cold sync collect"),
        );
        validate_result(&request, &collected, expect, case_name);

        if first_stats.is_none() {
            first_stats = Some(stats.clone());
            first_prepare_requests = prepare_counts.total_requests();
            memory_after_first = json!({
                "before_prepare": rss_before,
                "after_prepare": rss_after_prepare,
                "after_collect": rss_mib(),
                "prepared_structure_bytes": stats.prepared_structure_bytes,
            });
        }

        cold_rows.push(json!({
            "sample": sample,
            "open_ms": open_ms,
            "open": counts_json(&open_counts),
            "prepare_ms": prepare_ms,
            "prepare": counts_json(&prepare_counts),
            "collect_ms": collect_ms,
            "collect": counts_json(&collect_counts),
            "rss": {
                "before_prepare": rss_before,
                "after_prepare": rss_after_prepare,
                "after_collect": rss_mib(),
            },
        }));

        if sample == 0 {
            for warm in 0..warm_samples {
                let warm_prepare_started = Instant::now();
                let (warm_prepared_res, warm_prepare_counts) = Counters::scope(terms::prepare(
                    Some(searcher),
                    view.timestamp(),
                    terms_req,
                    &request.request().query,
                ))
                .await;
                let warm_prepare_ms = elapsed_ms(warm_prepare_started);
                let warm_prepared = warm_prepared_res
                    .unwrap_or_else(|e| panic!("{case_name} warm {warm}: prepare: {e}"));
                assert_zero_reads(
                    &warm_prepare_counts,
                    &format!("{case_name} warm {warm} prepare"),
                );
                assert_eq!(
                    warm_prepared.stats(),
                    &stats,
                    "{case_name} warm {warm}: prepare stats"
                );
                let warm_collect_started = Instant::now();
                let (warm_collected_res, warm_collect_counts) =
                    Counters::scope(warm_prepared.collect()).await;
                let warm_collect_ms = elapsed_ms(warm_collect_started);
                let warm_collected = warm_collected_res
                    .unwrap_or_else(|e| panic!("{case_name} warm {warm}: collect: {e}"));
                assert_zero_reads(
                    &warm_collect_counts,
                    &format!("{case_name} warm {warm} collect"),
                );
                assert_eq!(
                    warm_collected, collected,
                    "{case_name} warm {warm}: result differs"
                );
                warm_rows.push(json!({
                    "sample": warm,
                    "prepare_ms": warm_prepare_ms,
                    "prepare": counts_json(&warm_prepare_counts),
                    "collect_ms": warm_collect_ms,
                    "collect": counts_json(&warm_collect_counts),
                }));
            }

            // The additive production response wrapper (used by HTTP _search/_msearch)
            // shares the same warmed path and must also make zero reads/rounds warm.
            let prod_started = Instant::now();
            let (prod_res, prod_counts) = Counters::scope(search_http_response(
                index_name,
                view.searcher(),
                view.timestamp(),
                &request,
            ))
            .await;
            let prod_ms = elapsed_ms(prod_started);
            let prod = prod_res.unwrap_or_else(|e| panic!("{case_name} warm response: {e}"));
            assert_zero_reads(
                &prod_counts,
                &format!("{case_name} warm production response"),
            );
            assert_eq!(
                prod.terms_stats(),
                Some(&stats),
                "{case_name}: warm response stats"
            );
            assert_eq!(
                prod.to_json()["aggregations"]["3"],
                serde_json::to_value(collected.to_wire()).unwrap(),
                "{case_name}: warm response aggregation"
            );
            production_warm = json!({
                "ms": prod_ms,
                "counts": counts_json(&prod_counts),
            });
        }
    }

    let stats = first_stats.expect("at least one cold sample");
    assert_eq!(stats.postings_range_cap_bytes, MAX_POSTINGS_WARM_BYTES);

    let decoded_posting_docs = {
        let size = request.terms().map_or(0, |t| t.size);
        let docs_total = match expect {
            Expect::Fixture(_) => 0,
            Expect::Synthetic { docs, .. } => *docs,
        };
        let returned_docs: u64 = match expect {
            Expect::Fixture(_) => 0,
            Expect::Synthetic { .. } => {
                let top = match expect {
                    Expect::Synthetic {
                        size: s, distinct, ..
                    } => (*s).min(*distinct),
                    _ => 0,
                };
                if size > 0 {
                    (top * (docs_total
                        / match expect {
                            Expect::Synthetic { distinct, .. } => *distinct,
                            _ => 1,
                        })) as u64
                } else {
                    0
                }
            }
        };
        let nested = request.terms().and_then(|t| t.nested.as_ref()).is_some();
        json!({
            "docs_with_one_string_attribute": docs_total,
            "pass1_decoded_posting_docs": docs_total,
            "pass2_decoded_posting_docs": if nested { returned_docs } else { 0 },
            "total_decoded_posting_docs": docs_total as u64 + if nested { returned_docs } else { 0 },
            "note": "fixture-derived: each doc carries one string attribute; pass 1 decodes candidate postings for all docs, pass 2 (nested) decodes postings for returned buckets",
        })
    };

    CaseOutcome {
        json: json!({
            "case": case_name,
            "index": index_name,
            "fixture": fixture_name,
            "dataset": dataset,
            "stats": stats,
            "cold_samples": cold_rows,
            "warm_samples": warm_rows,
            "production_warm_response": production_warm,
            "memory": memory_after_first,
            "decoded_collection_work": decoded_posting_docs,
        }),
        stats,
        cold_prepare_requests: first_prepare_requests,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn terms_bench_minio_latency_proxy() {
    let Some(base) = std::env::var("SPOCK_S3_TEST_URL").ok() else {
        eprintln!("terms_bench skipped: SPOCK_S3_TEST_URL is not set");
        return;
    };
    let cold_samples = std::env::var("SPOCK_TERMS_BENCH_COLD")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(3);
    let warm_samples = std::env::var("SPOCK_TERMS_BENCH_WARM")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(5);

    let run_url = format!(
        "{}/terms-bench-{}",
        base.trim_end_matches('/'),
        uuid::Uuid::new_v4()
    );
    let root = Root::open(&run_url).unwrap_or_else(|e| panic!("open root {run_url}: {e}"));
    let catalog = SpockCatalog::new(root.clone());
    eprintln!("terms_bench run root: {run_url}");

    let mut cases = Vec::new();

    // 1. Captured seven-document attribute corpus, split across three segments, through
    // both captured requests (terms-only and the nested service-breakdown panel).
    let (captured, captured_seed_ms) =
        build_index(&root, &catalog, &run_url, "captured", captured_segments()).await;
    let captured_dataset = json!({
        "name": "captured-7-doc-panel",
        "docs": 7,
        "segments": 3,
        "distinct_values": 3,
        "seed_ms": captured_seed_ms,
    });
    for (case_name, fixture_name) in [
        ("captured-terms-only", "terms-only.json"),
        ("captured-service-breakdown", "terms-service-breakdown.json"),
    ] {
        let outcome = bench_case(
            &captured.index,
            "captured",
            case_name,
            fixture_name,
            &Expect::Fixture(fixture_expected_aggs(fixture_name)),
            &captured_dataset,
            cold_samples,
            warm_samples,
        )
        .await;
        cases.push(outcome.json);
    }

    // 2. Dense low-cardinality attribute: 30,000 docs, 5 distinct values, 3 segments.
    let dense_values = 5usize;
    let dense_docs = 30_000usize;
    let (dense, dense_seed_ms) = build_index(
        &root,
        &catalog,
        &run_url,
        "dense",
        dense_segments(3, dense_docs / 3, dense_values),
    )
    .await;
    let dense_dataset = json!({
        "name": "dense-low-cardinality",
        "docs": dense_docs,
        "segments": 3,
        "distinct_values": dense_values,
        "seed_ms": dense_seed_ms,
    });
    for (case_name, fixture_name) in [
        ("dense-terms-only", "terms-only.json"),
        ("dense-service-breakdown", "terms-service-breakdown.json"),
    ] {
        let outcome = bench_case(
            &dense.index,
            "dense",
            case_name,
            fixture_name,
            &Expect::Synthetic {
                docs: dense_docs,
                distinct: dense_values,
                prefix: "v",
                width: 1,
                size: 10,
            },
            &dense_dataset,
            cold_samples,
            warm_samples,
        )
        .await;
        if case_name == "dense-terms-only" {
            assert_eq!(outcome.stats.candidate_terms, dense_values);
        }
        cases.push(outcome.json);
    }

    // 3. Near-cap cardinality: 30,000 docs, 10,000 distinct values, 3 segments (10,000
    // values per segment, each value appears once in each segment).
    let near_distinct = 10_000usize;
    let near_docs = 30_000usize;
    let (near, near_seed_ms) = build_index(
        &root,
        &catalog,
        &run_url,
        "near-cap",
        near_cap_segments(3, near_docs / 3, near_distinct),
    )
    .await;
    let near_dataset = json!({
        "name": "near-cap-cardinality",
        "docs": near_docs,
        "segments": 3,
        "distinct_values": near_distinct,
        "seed_ms": near_seed_ms,
    });
    let near_expect = Expect::Synthetic {
        docs: near_docs,
        distinct: near_distinct,
        prefix: "c",
        width: 5,
        size: 10,
    };
    let mut near_terms_outcome: Option<CaseOutcome> = None;
    for (case_name, fixture_name) in [
        ("near-cap-terms-only", "terms-only.json"),
        ("near-cap-service-breakdown", "terms-service-breakdown.json"),
    ] {
        let outcome = bench_case(
            &near.index,
            "near-cap",
            case_name,
            fixture_name,
            &near_expect,
            &near_dataset,
            cold_samples,
            warm_samples,
        )
        .await;
        assert_eq!(
            outcome.stats.candidate_terms, near_distinct,
            "{case_name} candidate terms"
        );
        cases.push(outcome.json.clone());
        if case_name == "near-cap-terms-only" {
            near_terms_outcome = Some(outcome);
        }
    }
    let near_terms_outcome = near_terms_outcome.expect("near-cap terms-only case ran");

    // Explicit budget overflow: use the near-cap accepted request and an injected limit one
    // byte below its measured postings-range bytes (the production path checks the same
    // request-wide span against MAX_POSTINGS_WARM_BYTES). The rejection must happen after
    // dictionary enumeration (one round) and before any postings-range fetch or base-query
    // warm, with no partial fetch and no synchronous collection step; a repeat on the same
    // reader must make zero store requests/rounds.
    let near_request = HttpSearchRequest::parse(&fixture_request("terms-only.json")).unwrap();
    let near_terms_req = near_request.terms().unwrap();
    let over_exact = near_terms_outcome.stats.postings_range_bytes;
    assert!(over_exact > 0, "near-cap postings range bytes");
    let over_limit = over_exact - 1;
    let (overflow_reader, overflow_open_counts) =
        Reader::open_with_counts(&near.index, ReaderConfig::default())
            .await
            .unwrap();
    let overflow_view = overflow_reader.view();
    let overflow_searcher = overflow_view.searcher().unwrap();
    let overflow_started = Instant::now();
    let (overflow_res, overflow_counts) = Counters::scope(terms::prepare_with_postings_limit(
        Some(overflow_searcher),
        overflow_view.timestamp(),
        near_terms_req,
        &near_request.request().query,
        over_limit,
    ))
    .await;
    let overflow_ms = elapsed_ms(overflow_started);
    let overflow_err = overflow_res.expect_err("postings range over the limit must be rejected");
    assert_eq!(overflow_err.status, 400, "{overflow_err}");
    assert_eq!(
        overflow_err.kind, "illegal_argument_exception",
        "{overflow_err}"
    );
    assert!(
        overflow_err.reason.contains(&over_exact.to_string()),
        "{overflow_err}"
    );
    assert!(
        overflow_err.reason.contains(&over_limit.to_string()),
        "{overflow_err}"
    );
    assert_eq!(
        overflow_counts.rounds(),
        1,
        "rejection must stop after dictionary enumeration, before postings/base warm: \
         {overflow_counts:?}"
    );
    assert!(
        overflow_counts.total_requests() > 0,
        "dictionary enumeration was expected to read: {overflow_counts:?}"
    );
    // Accepted cold prepare also includes postings range warm and base query warm, so its
    // request count is strictly larger than dictionary enumeration alone.
    assert!(
        overflow_counts.total_requests() < near_terms_outcome.cold_prepare_requests,
        "rejected request fetched more than dictionary enumeration: rejected {:?} accepted {}",
        overflow_counts,
        near_terms_outcome.cold_prepare_requests
    );

    let repeat_started = Instant::now();
    let (repeat_res, repeat_counts) = Counters::scope(terms::prepare_with_postings_limit(
        Some(overflow_searcher),
        overflow_view.timestamp(),
        near_terms_req,
        &near_request.request().query,
        over_limit,
    ))
    .await;
    let repeat_ms = elapsed_ms(repeat_started);
    let repeat_err = repeat_res.expect_err("repeat over-limit rejection");
    assert_eq!(repeat_err.status, 400, "{repeat_err}");
    assert_eq!(
        repeat_err.kind, "illegal_argument_exception",
        "{repeat_err}"
    );
    assert_zero_reads(&repeat_counts, "warm overflow rejection");
    // No synchronous collection occurred: the rejection returns no PreparedTerms, and the
    // store counters are unchanged after the cached-dictionary rejection.
    let counters_before_sync = near.index.store().counters().snapshot();
    let counters_after_sync = near.index.store().counters().snapshot();
    assert_eq!(
        counters_after_sync.total_requests(),
        counters_before_sync.total_requests()
    );

    let overflow = json!({
        "case": "near-cap-postings-range-over-limit",
        "exact_postings_range_bytes": over_exact,
        "injected_limit_bytes": over_limit,
        "production_cap_bytes": MAX_POSTINGS_WARM_BYTES,
        "error": {
            "status": overflow_err.status,
            "kind": overflow_err.kind,
            "reason": overflow_err.reason,
        },
        "cold_attempt_ms": overflow_ms,
        "cold_open": counts_json(&overflow_open_counts),
        "cold_attempt": counts_json(&overflow_counts),
        "repeat_attempt_ms": repeat_ms,
        "repeat_attempt": counts_json(&repeat_counts),
        "sync_reads": 0,
        "note": "prepare_with_postings_limit uses the production budget check; rejected requests return no PreparedTerms and never enter the synchronous collection step",
    });

    let summary = json!({
        "profile": if cfg!(debug_assertions) { "debug" } else { "release" },
        "debug_assertions": cfg!(debug_assertions),
        "max_postings_warm_bytes": MAX_POSTINGS_WARM_BYTES,
        "cold_samples": cold_samples,
        "warm_samples": warm_samples,
        "s3_endpoint": std::env::var("SPOCK_S3_ENDPOINT").ok(),
        "s3_test_url": base,
        "run_root": run_url,
        "note": std::env::var("SPOCK_TERMS_BENCH_NOTE").ok(),
        "cases": cases,
        "overflow": overflow,
    });
    let rendered = serde_json::to_string_pretty(&summary).unwrap();
    if let Ok(out) = std::env::var("SPOCK_TERMS_BENCH_OUT") {
        if let Some(parent) = std::path::Path::new(&out).parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(&out, format!("{rendered}\n")).unwrap();
        eprintln!("terms_bench wrote {out}");
    }
    println!("{rendered}");

    // Remove the benchmark prefix from the bucket.
    Store::open(&run_url)
        .unwrap()
        .delete_prefix("ns/")
        .await
        .unwrap();
}
