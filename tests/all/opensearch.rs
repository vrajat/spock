//! P2.2: the OpenSearch query DSL: every clause, bool combinations, filter scoring, paging,
//! exact totals, the `_source` round trip, the error shape and `query --dsl`.

use super::common;

use std::collections::BTreeMap;
use std::io::Write as _;
use std::ops::Bound;

use common::cli::{Cli, exit_code, fixture, stderr};
use common::{
    Fixture, QUERIES, Reference, TS_BASE_MS, TS_FIELD, TsFixture, assert_same_ranking, batch,
    new_index_ts, prose_docs, scored as native_scored, stem_config, write_segment,
};
use serde_json::{Value, json};
use spock::format::schema::{Attr, Doc, SpockSchema};
use spock::query::opensearch::{
    Clause, CountResponse, DateHistogramBounds, DateHistogramRequest, HttpSearchRequest, OsError,
    RangeBound, RangeField, Request, Response, SearchResponse, TermsOrder, search_http_response,
};
use spock::query::search::{MAX_BUCKETS, SearchRequest};
use spock::query::terms::{
    self, MAX_CANDIDATE_TERMS, MAX_NESTED_BUCKETS, MAX_OUTER_BUCKETS, MAX_POSTINGS_WARM_BYTES,
};
use spock::query::wildcard::{
    MAX_WILDCARD_PREFIX_BYTES, MAX_WILDCARD_PREFIX_TERMS, validate_prefix,
};
use spock::reader::{Reader, ReaderConfig};
use spock::storage::{Counters, Counts, Kind};
use spock::table::snapshot::SnapshotBuilder;
use tantivy::query::{
    BooleanQuery, BoostQuery, DisjunctionMaxQuery, Occur, PhraseQuery, Query, RangeQuery,
    TermQuery, TermSetQuery,
};
use tantivy::schema::{IndexRecordOption, Term};
use tempfile::TempDir;

fn req(v: Value) -> Request {
    Request::parse(&v).unwrap()
}

async fn open(f: &Fixture) -> Reader {
    Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap()
}

async fn run(r: &Reader, v: Value) -> Response {
    r.search_dsl(&req(v)).await.unwrap()
}

fn ids(r: &Response) -> Vec<String> {
    r.hits.hits.iter().map(|h| h.id.clone()).collect()
}

fn scored(r: &Response) -> Vec<(String, f32)> {
    r.hits
        .hits
        .iter()
        .map(|h| (h.id.clone(), h.score.expect("unsorted score")))
        .collect()
}

fn score_map(r: &Response) -> BTreeMap<String, f32> {
    scored(r).into_iter().collect()
}

/// Every id that matches `v`, in rank order.
async fn all_ids(r: &Reader, query: Value) -> Vec<String> {
    ids(&run(r, json!({"query": query, "size": 1000})).await)
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

fn parse_err(v: Value) -> OsError {
    Request::parse(&v).unwrap_err()
}

// ---------------------------------------------------------------------------------------
// Parity with the query parser

/// A DSL `match` or `match_phrase` ranks like the same query through `QueryParser`.
#[tokio::test(flavor = "multi_thread")]
async fn match_and_phrase_equal_the_query_parser() {
    let f = Fixture::build(&[400, 300, 250], None).await;
    let reference = Reference::new(&f.all_docs(), &Default::default());
    let r = open(&f).await;
    let cases = [
        (
            json!({"match": {"body": "w3 w7"}}),
            "body:(w3 w7)".to_string(),
        ),
        (
            json!({"match": {"body": {"query": "w3 w7 w11", "operator": "or"}}}),
            "body:(w3 w7 w11)".to_string(),
        ),
        (
            json!({"match": {"body": {"query": "w3 w7", "operator": "and"}}}),
            "body:(+w3 +w7)".to_string(),
        ),
        (json!({"match": {"title": "w4"}}), "title:w4".to_string()),
        (
            json!({"match": {"title": "W2 w5"}}),
            "title:(w2 w5)".to_string(),
        ),
        (
            json!({"match": {"body": "w7 w7 w7"}}),
            "body:(w7 w7 w7)".to_string(),
        ),
        (
            json!({"match_phrase": {"body": "w1 w2"}}),
            "body:\"w1 w2\"".to_string(),
        ),
        (
            json!({"match_phrase": {"title": "w3 w4 w5"}}),
            "title:\"w3 w4 w5\"".to_string(),
        ),
        (
            json!({"match": {"body": "nothingmatchesthis"}}),
            "body:nothingmatchesthis".to_string(),
        ),
    ];
    for (dsl, q) in cases {
        let got = run(&r, json!({"query": dsl, "size": 10})).await;
        let (full, total) = reference.search(&q, 1000);
        assert_eq!(got.hits.total.value as usize, total, "{q}: total");
        assert_same_ranking(&scored(&got), &full, 10, &q);
    }
    // The parser's own corpus of queries over both fields, as a bool of two matches.
    assert!(QUERIES.len() > 5);
    let both = run(
        &r,
        json!({"query": {"bool": {"should": [
            {"match": {"title": "w4"}}, {"match": {"body": "w4"}}]}}}),
    )
    .await;
    let (full, total) = reference.search("w4", 1000);
    assert_eq!(both.hits.total.value as usize, total);
    assert_same_ranking(&scored(&both), &full, 10, "title or body");
}

// ---------------------------------------------------------------------------------------
// Clauses

#[tokio::test(flavor = "multi_thread")]
async fn match_all_term_and_id() {
    let f = Fixture::build(&[40, 30], None).await;
    let r = open(&f).await;

    let all = run(&r, json!({"query": {"match_all": {}}, "size": 5})).await;
    assert_eq!(all.hits.total.value, 70);
    assert_eq!(all.hits.total.relation, "eq");
    assert!(all.hits.hits.iter().all(|h| h.score == Some(1.0)));
    // No query is match_all.
    assert_eq!(run(&r, json!({})).await.hits.total.value, 70);

    // group = g{i % 5}: 8 per five-way split of 40 and 6 of 30 -> 14.
    let group = all_ids(&r, json!({"term": {"attrs.group": "g1"}})).await;
    assert_eq!(group.len(), 14);
    let long = all_ids(&r, json!({"term": {"attrs.group": {"value": "g1"}}})).await;
    assert_eq!(sorted(long), sorted(group));
    // Numbers, floats and bools are matched as the attrs field stores them.
    assert_eq!(
        sorted(all_ids(&r, json!({"term": {"attrs.n": 5}})).await),
        ["s0-5", "s1-5"]
    );
    assert_eq!(
        sorted(all_ids(&r, json!({"term": {"attrs.price": 5.5}})).await),
        ["s0-5", "s1-5"]
    );
    assert_eq!(
        all_ids(&r, json!({"term": {"attrs.flag": true}}))
            .await
            .len(),
        35
    );
    assert_eq!(
        all_ids(&r, json!({"term": {"attrs.flag": false}}))
            .await
            .len(),
        35
    );
    assert_eq!(
        sorted(
            all_ids(
                &r,
                json!({"term": {"attrs.url": "https://example.org/s1/3"}})
            )
            .await
        ),
        ["s1-3"]
    );
    assert!(
        all_ids(&r, json!({"term": {"attrs.group": "nope"}}))
            .await
            .is_empty()
    );
    assert!(
        all_ids(&r, json!({"term": {"attrs.missing": 1}}))
            .await
            .is_empty()
    );
    // A string "5" is not the number 5.
    assert!(
        all_ids(&r, json!({"term": {"attrs.n": "5"}}))
            .await
            .is_empty()
    );

    assert_eq!(
        all_ids(&r, json!({"term": {"_id": "s1-7"}})).await,
        ["s1-7"]
    );
    assert_eq!(
        all_ids(&r, json!({"term": {"_id": {"value": "s0-0"}}})).await,
        ["s0-0"]
    );
    assert!(
        all_ids(&r, json!({"term": {"_id": "s9-9"}}))
            .await
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn bool_combinations() {
    let f = Fixture::build(&[200, 100], None).await;
    let r = open(&f).await;
    let w3 = sorted(all_ids(&r, json!({"match": {"body": "w3"}})).await);
    let w7 = sorted(all_ids(&r, json!({"match": {"body": "w7"}})).await);
    let g1 = sorted(all_ids(&r, json!({"term": {"attrs.group": "g1"}})).await);
    assert!(!w3.is_empty() && !w7.is_empty() && !g1.is_empty());
    let inter = |a: &[String], b: &[String]| -> Vec<String> {
        a.iter().filter(|x| b.contains(x)).cloned().collect()
    };
    let minus = |a: &[String], b: &[String]| -> Vec<String> {
        a.iter().filter(|x| !b.contains(x)).cloned().collect()
    };
    let union = |a: &[String], b: &[String]| -> Vec<String> {
        sorted(
            a.iter()
                .chain(b)
                .cloned()
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect(),
        )
    };
    let m3 = json!({"match": {"body": "w3"}});
    let m7 = json!({"match": {"body": "w7"}});
    let g = json!({"term": {"attrs.group": "g1"}});

    let must = all_ids(&r, json!({"bool": {"must": [m3, m7]}})).await;
    assert_eq!(sorted(must), inter(&w3, &w7));
    // A single object, not an array.
    let one = all_ids(&r, json!({"bool": {"must": m3}})).await;
    assert_eq!(sorted(one), w3);
    let should = all_ids(&r, json!({"bool": {"should": [m3, m7]}})).await;
    assert_eq!(sorted(should), union(&w3, &w7));
    // A `should` next to only a `must_not` keeps the default minimum of 1: `must_not`
    // does not make `should` clauses optional, as in OpenSearch.
    let should_not = all_ids(&r, json!({"bool": {"should": [m3, m7], "must_not": g}})).await;
    let u = union(&w3, &w7);
    assert_eq!(sorted(should_not), minus(&u, &g1));
    let not = all_ids(&r, json!({"bool": {"must": m3, "must_not": m7}})).await;
    assert_eq!(sorted(not), minus(&w3, &w7));
    let filtered = all_ids(&r, json!({"bool": {"must": m3, "filter": g}})).await;
    assert_eq!(sorted(filtered), inter(&w3, &g1));
    // `should` is optional next to `must`: it only changes scores.
    let opt = all_ids(&r, json!({"bool": {"must": m3, "should": m7}})).await;
    assert_eq!(sorted(opt), w3);
    // Only `must_not` matches everything else; an empty bool matches all.
    let rest = all_ids(&r, json!({"bool": {"must_not": g}})).await;
    assert_eq!(rest.len(), 300 - g1.len());
    // ... with score 0, as OpenSearch scores it.
    let rest_resp = run(
        &r,
        json!({"query": {"bool": {"must_not": g}}, "size": 1000}),
    )
    .await;
    assert!(rest_resp.hits.hits.iter().all(|h| h.score == Some(0.0)));
    assert_eq!(rest_resp.hits.max_score, Some(0.0));
    // size 0 gives a null max_score.
    let none = run(&r, json!({"query": {"match_all": {}}, "size": 0})).await;
    assert_eq!(none.hits.max_score, None);
    assert_eq!(none.hits.total.value, 300);
    assert_eq!(all_ids(&r, json!({"bool": {}})).await.len(), 300);
    // Nesting, and an _id term as a clause.
    let nested = all_ids(
        &r,
        json!({"bool": {
            "must": [{"bool": {"should": [m3, m7]}}],
            "filter": [g, {"bool": {"must_not": {"term": {"attrs.flag": true}}}}],
        }}),
    )
    .await;
    let flagged = sorted(all_ids(&r, json!({"term": {"attrs.flag": true}})).await);
    let want = minus(&inter(&union(&w3, &w7), &g1), &flagged);
    assert_eq!(sorted(nested), want);
    let by_id = all_ids(
        &r,
        json!({"bool": {"should": [{"term": {"_id": "s0-1"}}, {"term": {"_id": "s1-2"}}]}}),
    )
    .await;
    assert_eq!(sorted(by_id), ["s0-1", "s1-2"]);
    // A phrase inside a bool.
    let phrase = all_ids(
        &r,
        json!({"bool": {"must": {"match_phrase": {"body": "w1 w2"}}}}),
    )
    .await;
    assert_eq!(
        sorted(phrase),
        sorted(all_ids(&r, json!({"match_phrase": {"body": "w1 w2"}})).await)
    );
    // minimum_should_match at its default is accepted.
    let msm = all_ids(
        &r,
        json!({"bool": {"should": [m3, m7], "minimum_should_match": 1}}),
    )
    .await;
    assert_eq!(sorted(msm), union(&w3, &w7));
}

/// A `filter` clause narrows the matches and never changes a score.
#[tokio::test(flavor = "multi_thread")]
async fn filter_does_not_change_scores() {
    let f = Fixture::build(&[300, 200], None).await;
    let r = open(&f).await;
    let plain = run(
        &r,
        json!({"query": {"match": {"body": "w3 w7"}}, "size": 1000}),
    )
    .await;
    let filtered = run(
        &r,
        json!({"query": {"bool": {
            "must": {"match": {"body": "w3 w7"}},
            "filter": [{"term": {"attrs.group": "g2"}}, {"term": {"attrs.flag": true}}],
        }}, "size": 1000}),
    )
    .await;
    let base = score_map(&plain);
    assert!(!filtered.hits.hits.is_empty());
    assert!(filtered.hits.total.value < plain.hits.total.value);
    for (id, score) in scored(&filtered) {
        let want = base[&id];
        assert!(
            (score - want).abs() <= 1e-5 * want.max(1.0),
            "{id}: {score} vs {want}"
        );
    }
    // Filters alone score 0.
    let only = run(
        &r,
        json!({"query": {"bool": {"filter": {"term": {"attrs.group": "g2"}}}}, "size": 3}),
    )
    .await;
    assert_eq!(only.hits.total.value, 100);
    assert!(only.hits.hits.iter().all(|h| h.score == Some(0.0)));
    assert_eq!(only.hits.max_score, Some(0.0));
    // A filter that matches nothing leaves nothing.
    let none = run(
        &r,
        json!({"query": {"bool": {"must": {"match_all": {}},
            "filter": {"term": {"attrs.group": "none"}}}}}),
    )
    .await;
    assert_eq!(none.hits.total.value, 0);
    assert_eq!(none.hits.max_score, None);
    assert!(none.hits.hits.is_empty());
}

// ---------------------------------------------------------------------------------------
// Paging and totals

#[tokio::test(flavor = "multi_thread")]
async fn from_and_size_page_through_the_ranking() {
    let f = Fixture::build(&[300, 200], None).await;
    let r = open(&f).await;
    let q = json!({"match": {"body": "w3 w7 w11"}});
    let full = run(&r, json!({"query": q, "size": 1000})).await;
    let total = full.hits.total.value as usize;
    assert!(total > 60, "{total}");
    assert_eq!(full.hits.hits.len(), total);
    assert_eq!(full.hits.max_score, full.hits.hits[0].score);

    // Default size 10; pages are windows of the full ranking, and the total never changes.
    let first = run(&r, json!({"query": q})).await;
    assert_eq!(first.hits.hits.len(), 10);
    for (from, size) in [(0, 10), (10, 10), (20, 7), (55, 20), (total - 3, 10)] {
        let page = run(&r, json!({"query": q, "from": from, "size": size})).await;
        assert_eq!(page.hits.total.value as usize, total, "from {from}");
        // max_score is the best score of the whole ranking, not of the page.
        assert_eq!(page.hits.max_score, full.hits.max_score);
        let want = &full.hits.hits[from..(from + size).min(total)];
        assert_eq!(page.hits.hits.len(), want.len(), "from {from} size {size}");
        for (got, want) in page.hits.hits.iter().zip(want) {
            assert_eq!(got.score, want.score);
        }
    }
    // Past the end: no hits, same total.
    let past = run(&r, json!({"query": q, "from": 900, "size": 10})).await;
    assert!(past.hits.hits.is_empty());
    assert_eq!(past.hits.total.value as usize, total);
    // size 0 only counts; the total is exact whatever the page.
    let count = run(&r, json!({"query": q, "size": 0})).await;
    assert!(count.hits.hits.is_empty());
    assert_eq!(count.hits.total.value as usize, total);
    assert_eq!(count.hits.total.relation, "eq");
    let c: CountResponse = count.to_count();
    assert_eq!(c.count as usize, total);
    assert_eq!(
        serde_json::to_value(&c).unwrap(),
        json!({"count": total, "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0}})
    );
}

/// The count is exact when the top `from + size` is full and when it is not, and with deletes.
#[tokio::test(flavor = "multi_thread")]
async fn totals_are_exact_with_deletes() {
    let f = Fixture::build(&[300, 200], Some(3)).await;
    let r = open(&f).await;
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    for (word, size) in [("w3", 5), ("w3", 1000), ("w19", 1), ("w250", 10)] {
        let got = run(
            &r,
            json!({"query": {"match": {"body": word}}, "size": size}),
        )
        .await;
        let (_, total) = reference.search(&format!("body:{word}"), 1);
        assert_eq!(got.hits.total.value as usize, total, "{word} size {size}");
    }
    let live = run(&r, json!({"size": 0})).await;
    assert_eq!(live.hits.total.value as usize, f.live_docs().len());
}

// ---------------------------------------------------------------------------------------
// Response shape and `_source`

#[tokio::test(flavor = "multi_thread")]
async fn response_has_the_opensearch_shape() {
    let f = Fixture::build(&[20], None).await;
    let r = open(&f).await;
    let resp = run(
        &r,
        json!({"query": {"term": {"_id": "s0-3"}}, "_source": true}),
    )
    .await;
    let v = serde_json::to_value(&resp).unwrap();
    assert!(v["took"].is_u64());
    assert_eq!(v["timed_out"], false);
    assert_eq!(
        v["_shards"],
        json!({"total": 1, "successful": 1, "skipped": 0, "failed": 0})
    );
    assert_eq!(v["hits"]["total"], json!({"value": 1, "relation": "eq"}));
    let hit = &v["hits"]["hits"][0];
    assert_eq!(hit["_index"], "idx");
    assert_eq!(hit["_id"], "s0-3");
    assert!(hit["_score"].is_number());
    assert_eq!(hit["_source"]["url"], "https://example.org/s0/3");
    assert_eq!(hit["_source"]["group"], "g3");
    assert_eq!(hit["_source"]["n"], 3);
    assert_eq!(hit["_source"]["flag"], false);
    assert!(hit["_source"].get("id").is_none() && hit["_source"].get("fields").is_none());
    assert_eq!(v["hits"]["max_score"], hit["_score"]);
    // It reads back.
    assert_eq!(serde_json::from_value::<Response>(v).unwrap(), resp);

    // `_source: false` leaves it out; an empty result has a null max_score.
    let lean = run(
        &r,
        json!({"query": {"term": {"_id": "s0-3"}}, "_source": false}),
    )
    .await;
    assert!(
        serde_json::to_value(&lean).unwrap()["hits"]["hits"][0]
            .get("_source")
            .is_none()
    );
    let empty =
        serde_json::to_value(run(&r, json!({"query": {"term": {"_id": "x"}}})).await).unwrap();
    assert_eq!(empty["hits"]["max_score"], Value::Null);
    assert_eq!(empty["hits"]["hits"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_index_answers_with_no_hits() {
    let f = Fixture::build(&[], None).await;
    let r = open(&f).await;
    let resp = run(&r, json!({"query": {"match": {"body": "x"}}})).await;
    assert_eq!(resp.hits.total.value, 0);
    assert!(resp.hits.hits.is_empty());
}

/// A search's `_source` is `_bulk` input: loading the hits into another index gives the same
/// documents.
#[tokio::test(flavor = "multi_thread")]
async fn source_round_trips_through_bulk() {
    use spock::catalog::Root;
    use spock::writer::{Writer, WriterConfig};
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let ns = root.namespace("ns").unwrap();
    let config = || WriterConfig {
        heap_mib: 46,
        ..WriterConfig::default()
    };
    let docs = ns.index("docs").unwrap();
    Writer::create_index(&docs).await.unwrap();
    Writer::new(&docs, config())
        .load(&fixture("load.bulk.ndjson"), 1)
        .await
        .unwrap();
    let a = Reader::open(&docs, ReaderConfig::default()).await.unwrap();
    let resp = a
        .search_dsl(&req(json!({"query": {"match_all": {}}, "size": 100})))
        .await
        .unwrap();
    assert_eq!(resp.hits.total.value, 5);
    let d1 = resp.hits.hits.iter().find(|h| h.id == "d1").unwrap();
    assert_eq!(d1.index, "docs");
    assert_eq!(
        d1.source.as_ref().unwrap(),
        &json!({"title": "Apache Iceberg",
            "body": "Iceberg is a table format for large analytic datasets.",
            "url": "https://example.org/iceberg", "lang": "en", "year": 2017, "stub": false})
    );

    let mut bulk = String::new();
    for h in &resp.hits.hits {
        bulk += &json!({"index": {"_id": h.id}}).to_string();
        bulk += "\n";
        bulk += &h.source.as_ref().unwrap().to_string();
        bulk += "\n";
    }
    let copy = ns.index("copy").unwrap();
    Writer::create_index(&copy).await.unwrap();
    Writer::new(&copy, config())
        .load_reader(std::io::Cursor::new(bulk.into_bytes()), 1)
        .await
        .unwrap();
    let b = Reader::open(&copy, ReaderConfig::default()).await.unwrap();
    let again = b
        .search_dsl(&req(json!({"query": {"match_all": {}}, "size": 100})))
        .await
        .unwrap();
    let sources = |r: &Response| -> BTreeMap<String, Value> {
        r.hits
            .hits
            .iter()
            .map(|h| (h.id.clone(), h.source.clone().unwrap()))
            .collect()
    };
    assert_eq!(sources(&again), sources(&resp));
    assert_eq!(again.hits.hits[0].index, "copy");
}

// ---------------------------------------------------------------------------------------
// Errors

#[test]
fn every_parsing_exception_path() {
    let bad: Vec<(&str, Value)> = vec![
        (
            "unknown clause",
            json!({"query": {"range": {"body": {"gte": 1}}}}),
        ),
        (
            "unknown clause 2",
            json!({"query": {"nonsense": {"title": "x"}}}),
        ),
        (
            "unknown top-level key",
            json!({"query": {"match_all": {}}, "profile": true}),
        ),
        ("aggs", json!({"aggs": {}})),
        ("track_total_hits", json!({"track_total_hits": true})),
        ("body not an object", json!([1])),
        ("query not an object", json!({"query": "title:x"})),
        ("empty clause", json!({"query": {}})),
        (
            "two clauses",
            json!({"query": {"match_all": {}, "term": {"_id": "a"}}}),
        ),
        (
            "match_all with args",
            json!({"query": {"match_all": {"boost": 2}}}),
        ),
        (
            "match unsupported field",
            json!({"query": {"match": {"url": "x"}}}),
        ),
        (
            "match attrs field",
            json!({"query": {"match": {"attrs.group": "x"}}}),
        ),
        (
            "match_phrase unsupported field",
            json!({"query": {"match_phrase": {"_id": "x"}}}),
        ),
        (
            "match two fields",
            json!({"query": {"match": {"title": "a", "body": "b"}}}),
        ),
        ("match number", json!({"query": {"match": {"title": 5}}})),
        (
            "match no query",
            json!({"query": {"match": {"title": {"operator": "or"}}}}),
        ),
        (
            "match query not string",
            json!({"query": {"match": {"title": {"query": 5}}}}),
        ),
        (
            "match bad operator",
            json!({"query": {"match": {"title": {"query": "a", "operator": "xor"}}}}),
        ),
        (
            "match_phrase operator",
            json!({"query": {"match_phrase": {"title": {"query": "a b", "operator": "and"}}}}),
        ),
        (
            "match bad zero_terms_query",
            json!({"query": {"match": {"title": {"query": "a", "zero_terms_query": "some"}}}}),
        ),
        ("term on title", json!({"query": {"term": {"title": "x"}}})),
        (
            "term without attrs prefix",
            json!({"query": {"term": {"group": "g1"}}}),
        ),
        (
            "term empty attr",
            json!({"query": {"term": {"attrs.": "x"}}}),
        ),
        (
            "term dotted attr",
            json!({"query": {"term": {"attrs.a.b": "x"}}}),
        ),
        ("term null", json!({"query": {"term": {"attrs.a": null}}})),
        ("term array", json!({"query": {"term": {"attrs.a": [1]}}})),
        (
            "term object value",
            json!({"query": {"term": {"attrs.a": {"value": {"x": 1}}}}}),
        ),
        (
            "term extra key",
            json!({"query": {"term": {"attrs.a": {"value": 1, "size": 2}}}}),
        ),
        ("term _id number", json!({"query": {"term": {"_id": 5}}})),
        (
            "term two fields",
            json!({"query": {"term": {"attrs.a": 1, "attrs.b": 2}}}),
        ),
        (
            "bool unknown key",
            json!({"query": {"bool": {"must": [], "simple": 1}}}),
        ),
        ("bool not an object", json!({"query": {"bool": []}})),
        ("bool must scalar", json!({"query": {"bool": {"must": 5}}})),
        (
            "bool inner unknown",
            json!({"query": {"bool": {"filter": [{"exists": {"field": "a"}}]}}}),
        ),
        (
            "msm conditional",
            json!({"query": {"bool": {"should": [{"match_all": {}}], "minimum_should_match": "2<75%"}}}),
        ),
        (
            "msm float",
            json!({"query": {"bool": {"should": [{"match_all": {}}], "minimum_should_match": 1.5}}}),
        ),
        (
            "msm bad percent",
            json!({"query": {"bool": {"should": [{"match_all": {}}], "minimum_should_match": "%"}}}),
        ),
        ("from string", json!({"from": "1"})),
        ("size float", json!({"size": 1.5})),
        ("size null", json!({"size": null})),
        ("_source list", json!({"_source": ["title"]})),
        ("_source string", json!({"_source": "title"})),
    ];
    for (what, body) in bad {
        let e = parse_err(body);
        assert_eq!(e.kind, "parsing_exception", "{what}: {e}");
        assert_eq!(e.status, 400, "{what}");
        assert!(!e.reason.is_empty(), "{what}");
    }
    // Not JSON.
    let e = Request::from_slice(b"{\"query\": ").unwrap_err();
    assert_eq!(e.kind, "parsing_exception");
}

#[test]
fn bad_values_are_illegal_arguments() {
    for body in [
        json!({"size": -1}),
        json!({"from": -5}),
        json!({"from": 995, "size": 10}),
        json!({"size": 1001}),
        json!({"from": u64::MAX, "size": 10}),
    ] {
        let e = parse_err(body.clone());
        assert_eq!(e.kind, "illegal_argument_exception", "{body}");
        assert_eq!(e.status, 400);
    }
    // The limit itself is fine.
    Request::parse(&json!({"from": 990, "size": 10})).unwrap();
}

#[test]
fn errors_have_the_opensearch_shape() {
    let e = parse_err(json!({"query": {"range": {}}}));
    let v = serde_json::to_value(&e).unwrap();
    assert_eq!(v["status"], 400);
    assert_eq!(v["error"]["type"], "parsing_exception");
    assert_eq!(v["error"]["reason"], e.reason);
    assert_eq!(
        v["error"]["root_cause"],
        json!([{"type": "parsing_exception", "reason": e.reason}])
    );
    assert_eq!(v, e.to_json());
    assert!(e.to_string().starts_with("parsing_exception: "));

    use spock::Error;
    let mapped = |e: Error| OsError::from(e);
    assert_eq!(mapped(Error::Invalid("x".into())).status, 400);
    assert_eq!(mapped(Error::NotFound("x".into())).status, 404);
    assert_eq!(mapped(Error::Conflict).status, 409);
    assert_eq!(mapped(Error::Unsupported("x".into())).status, 501);
    let io = mapped(Error::Io(std::io::Error::other("x")));
    assert_eq!((io.status, io.kind.as_str()), (500, "exception"));
}

#[test]
fn count_bodies() {
    use spock::query::opensearch::Clause;
    assert_eq!(Request::parse_count(&json!({})).unwrap(), Clause::MatchAll);
    assert!(matches!(
        Request::parse_count(&json!({"query": {"term": {"_id": "a"}}})).unwrap(),
        Clause::TermId { .. }
    ));
    assert_eq!(
        Request::parse_count(&json!({"query": {"match_all": {}}, "size": 1}))
            .unwrap_err()
            .kind,
        "parsing_exception"
    );
}

// ---------------------------------------------------------------------------------------
// Rounds

/// Docs with all different words, so term lookups read blocks the hotcache does not cover.
fn wide_docs(n: usize) -> Vec<Doc> {
    (0..n)
        .map(|i| {
            let words: Vec<_> = (0..20).map(|j| format!("u{}", 20 * i + j)).collect();
            Doc {
                id: format!("x-{i}"),
                title: words[..3].join(" "),
                body: words.join(" "),
                url: None,
                fields: [(
                    "g".to_string(),
                    spock::format::schema::Attr::Str(format!("g{}", i % 3)),
                )]
                .into(),
                timestamp: None,
            }
        })
        .collect()
}

fn counts(f: &Fixture) -> Counts {
    f.index.store().counters().snapshot()
}

/// A DSL query, phrase included, warms every term and position in two rounds, so the sync step
/// makes no request, and the page's docs take one more round.
#[tokio::test(flavor = "multi_thread")]
async fn a_dsl_query_reads_nothing_in_the_sync_step() {
    let mut f = Fixture::build(&[], None).await;
    for n in 0..2 {
        let seg = write_segment(&f.index, wide_docs(4_000)).await;
        SnapshotBuilder::new(&f.catalog, &f.index)
            .await
            .unwrap()
            .append(vec![seg.file.clone()], &batch(n + 1))
            .await
            .unwrap();
        f.segs.push(seg);
    }
    let r = open(&f).await;
    let view = r.view();
    let s = view.searcher().unwrap();
    let request = req(json!({"query": {"bool": {
        "must": [
            {"match_phrase": {"body": "u79980 u79981 u79982"}},
            {"match": {"title": {"query": "u79980 u100", "operator": "or"}}},
        ],
        "should": {"match": {"body": "u50000"}},
        "must_not": {"term": {"_id": "nope"}},
        "filter": {"term": {"attrs.g": "g0"}},
    }}, "size": 5}));

    let before = counts(&f);
    let warmed = s
        .warm(request.query.translate(s).unwrap(), 5)
        .await
        .unwrap();
    let warm = counts(&f).since(&before);
    assert_eq!(warm.rounds(), 2, "{warm:?}");
    assert!(warm.requests(Kind::RangeGet) > 0);

    let before_sync = counts(&f);
    let collected = warmed.collect().await.unwrap();
    let sync = counts(&f).since(&before_sync);
    assert_eq!(sync.total_requests(), 0, "the sync step read: {sync:?}");
    assert_eq!(sync.rounds(), 0);
    let result = warmed.hits_page(collected, 0, 5).await.unwrap();
    assert!(result.total >= 1, "{result:?}");

    // End to end on a cold reader: at most three rounds, and a repeat reads nothing.
    let cold = open(&f).await;
    let (resp, c) = cold.search_dsl_with_counts(&request).await.unwrap();
    assert!(!resp.hits.hits.is_empty());
    assert!((2..=3).contains(&c.rounds()), "{c:?}");
    let (again, c) = cold.search_dsl_with_counts(&request).await.unwrap();
    assert_eq!(again.hits, resp.hits);
    assert_eq!(c.total_requests(), 0, "{c:?}");
}

// ---------------------------------------------------------------------------------------
// CLI

fn dsl_file(dir: &TempDir, name: &str, body: &str) -> String {
    let path = dir.path().join(name);
    std::fs::File::create(&path)
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    path.to_str().unwrap().to_string()
}

#[test]
fn query_dsl_on_the_cli() {
    let cli = Cli::new();
    cli.ok("docs", &["create"]);
    cli.load("docs", &fixture("load.bulk.ndjson"), 1);
    let tmp = TempDir::new().unwrap();

    let file = dsl_file(
        &tmp,
        "q.json",
        r#"{"query": {"bool": {"must": {"match": {"body": "search"}},
            "filter": {"term": {"attrs.lang": "en"}}}}, "size": 5}"#,
    );
    let out = cli.ok("docs", &["query", "--dsl", &file]);
    let resp: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(resp["hits"]["total"], json!({"value": 1, "relation": "eq"}));
    assert_eq!(resp["hits"]["hits"][0]["_id"], "d2");
    assert_eq!(resp["hits"]["hits"][0]["_index"], "docs");
    assert_eq!(resp["hits"]["hits"][0]["_source"]["title"], "Tantivy");
    assert_eq!(resp["hits"]["hits"][0]["_source"]["year"], 2016);
    assert_eq!(resp["_shards"]["total"], 1);
    // The same with --json, and on a snapshot.
    let json_out = cli.json("docs", &["query", "--dsl", &file]);
    assert_eq!(json_out["hits"]["hits"][0]["_id"], "d2");
    let snap = cli.json("docs", &["info"])["current_snapshot"].to_string();
    let at = cli.ok("docs", &["query", "--dsl", &file, "--snapshot", &snap]);
    assert_eq!(
        serde_json::from_str::<Value>(&at).unwrap()["hits"]["total"]["value"],
        1
    );

    // Same documents as the query syntax finds.
    let all = dsl_file(
        &tmp,
        "all.json",
        r#"{"query": {"match": {"body": "iceberg"}}}"#,
    );
    let resp: Value = serde_json::from_str(&cli.ok("docs", &["query", "--dsl", &all])).unwrap();
    assert_eq!(
        resp["hits"]["hits"][0]["_id"],
        cli.hits("docs", &["iceberg"])[0]
    );

    // Stdin.
    let mut child = std::process::Command::new(common::cli::BIN)
        .args([
            "--root",
            &cli.root_url(),
            "--namespace",
            "ns",
            "--index",
            "docs",
        ])
        .args(["query", "--dsl", "-"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(br#"{"query": {"term": {"_id": "d5"}}, "_source": false}"#)
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    let resp: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(resp["hits"]["hits"][0]["_id"], "d5");
    assert!(resp["hits"]["hits"][0].get("_source").is_none());
}

#[test]
fn query_dsl_exit_codes() {
    let cli = Cli::new();
    cli.ok("docs", &["create"]);
    let tmp = TempDir::new().unwrap();
    let unknown = dsl_file(&tmp, "u.json", r#"{"query": {"nonsense": {}}}"#);
    let out = cli.output("docs", &["query", "--dsl", &unknown]);
    assert_eq!(exit_code(&out), 2);
    assert!(
        stderr(&out).contains("parsing_exception"),
        "{}",
        stderr(&out)
    );
    let not_json = dsl_file(&tmp, "n.json", "{");
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "--dsl", &not_json])),
        2
    );
    let big = dsl_file(&tmp, "b.json", r#"{"size": 5000}"#);
    assert_eq!(exit_code(&cli.output("docs", &["query", "--dsl", &big])), 2);

    // Exclusive with the positional query, --filter and --k; one of them is required.
    let ok = dsl_file(&tmp, "ok.json", "{}");
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "x", "--dsl", &ok])),
        2
    );
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "--dsl", &ok, "--filter", "a=1"])),
        2
    );
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "--dsl", &ok, "--k", "3"])),
        2
    );
    assert_eq!(exit_code(&cli.output("docs", &["query"])), 2);
    // A missing file is an ordinary error.
    let missing = tmp.path().join("missing.json");
    assert_eq!(
        exit_code(&cli.output("docs", &["query", "--dsl", missing.to_str().unwrap()])),
        1
    );
    // An empty index answers.
    let resp: Value = serde_json::from_str(&cli.ok("docs", &["query", "--dsl", &ok])).unwrap();
    assert_eq!(resp["hits"]["total"]["value"], 0);
}

// ---------------------------------------------------------------------------------------
// Extended mappings: analysis parity, cold warming, scores, bool minimums and errors

fn describe_counts(c: &Counts) -> String {
    let bytes: u64 = Kind::ALL.iter().map(|k| c.bytes(*k)).sum();
    format!(
        "{} rounds, {} requests ({} range GET), {bytes} bytes",
        c.rounds(),
        c.total_requests(),
        c.requests(Kind::RangeGet)
    )
}

fn assert_same_scores(got: &[(String, f32)], want: &[(String, f32)], what: &str) {
    assert_eq!(got.len(), want.len(), "{what}: hit count");
    let map: BTreeMap<_, _> = want.iter().cloned().collect();
    for (id, score) in got {
        let w = map
            .get(id)
            .unwrap_or_else(|| panic!("{what}: {id} is not in the reference"));
        assert!(
            (score - w).abs() <= 1e-5 * w.abs().max(1.0),
            "{what}: {id} scores {score}, reference {w}"
        );
    }
}

/// Runs a DSL query on a fresh cold reader: warms its query, asserts the sync collect step
/// makes no store request, checks `_search` and `_count` agree, and compares count, hits and
/// scores with the in-memory reference (a native query string when given, or a query built
/// against the reference schema) and, when a native query string is given, with the same
/// request run through the native parser on the same reader.
#[allow(clippy::too_many_arguments)]
async fn check_cold_dsl(
    f: &Fixture,
    reference: &Reference,
    dsl: &Value,
    native: Option<&str>,
    reference_query: Option<&dyn Query>,
    k: usize,
    what: &str,
) -> Response {
    let request = Request::parse(&json!({"query": dsl.clone(), "size": k}))
        .unwrap_or_else(|e| panic!("{what}: parse: {e}"));
    let reader = open(f).await;
    let view = reader.view();
    let s = view.searcher().unwrap();
    let query = request
        .query
        .translate(s)
        .unwrap_or_else(|e| panic!("{what}: translate: {e}"));
    let before_warm = counts(f);
    let warmed = s
        .warm(query, k.max(1))
        .await
        .unwrap_or_else(|e| panic!("{what}: warm: {e}"));
    let _warm = counts(f).since(&before_warm);
    let before_sync = counts(f);
    let collected = warmed
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{what}: collect: {e}"));
    let sync = counts(f).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "{what}: the sync step read: {}",
        describe_counts(&sync)
    );
    assert_eq!(sync.rounds(), 0, "{what}: sync rounds");
    let result = warmed
        .hits_page(collected, 0, k)
        .await
        .unwrap_or_else(|e| panic!("{what}: hits: {e}"));

    let expected = match (reference_query, native) {
        (Some(q), _) => Some(reference.search_query(q, 1_000)),
        (None, Some(nq)) => Some(reference.search(nq, 1_000)),
        (None, None) => None,
    };
    if let Some((_full, total)) = &expected {
        assert_eq!(result.total as usize, *total, "{what}: total vs reference");
    }

    let resp = view
        .search_dsl(&request)
        .await
        .unwrap_or_else(|e| panic!("{what}: search_dsl: {e}"));
    if let Some((full, total)) = &expected {
        assert_eq!(
            resp.hits.total.value as usize, *total,
            "{what}: _search total vs reference"
        );
        assert_same_ranking(&scored(&resp), full, k, &format!("{what}: reference"));
    }
    if let Some(nq) = native {
        let native_result = reader
            .search(&SearchRequest::new(nq, k))
            .await
            .unwrap_or_else(|e| panic!("{what}: native {nq}: {e}"));
        assert_eq!(
            native_result.total, resp.hits.total.value,
            "{what}: native total vs DSL"
        );
        assert_same_scores(
            &scored(&resp),
            &native_scored(&native_result),
            &format!("{what}: native {nq}"),
        );
    }
    // `_count` runs the same translation over the same view.
    let count_clause = Request::parse_count(&json!({"query": dsl.clone()}))
        .unwrap_or_else(|e| panic!("{what}: parse count: {e}"));
    let count_resp = view
        .search_dsl(&Request::count(count_clause))
        .await
        .unwrap_or_else(|e| panic!("{what}: _count: {e}"));
    assert_eq!(
        count_resp.hits.total.value, resp.hits.total.value,
        "{what}: _count vs _search"
    );
    assert_eq!(
        count_resp.to_count().count,
        resp.hits.total.value,
        "{what}: to_count"
    );
    resp
}

/// A compact query for the reference schema: a BooleanQuery of term queries on `body`.
fn bool_terms(
    schema: &SpockSchema,
    terms: &[&str],
    min: usize,
    must: Option<&str>,
) -> Box<dyn Query> {
    let mut clauses: Vec<(Occur, Box<dyn Query>)> = vec![];
    if let Some(m) = must {
        clauses.push((
            Occur::Must,
            Box::new(TermQuery::new(
                Term::from_field_text(schema.body, m),
                IndexRecordOption::WithFreqs,
            )),
        ));
    }
    for t in terms {
        clauses.push((
            Occur::Should,
            Box::new(TermQuery::new(
                Term::from_field_text(schema.body, t),
                IndexRecordOption::WithFreqs,
            )),
        ));
    }
    Box::new(BooleanQuery::with_minimum_required_clauses(clauses, min))
}

/// A fixture with many distinct terms across two segments, so term-dictionary ranges and
/// phrase-prefix expansions span blocks and warm in both segments.
async fn expansion_fixture() -> Fixture {
    fn exp_doc(id: &str, title: &str, body: &str, group: &str) -> Doc {
        Doc {
            id: id.to_string(),
            title: title.to_string(),
            body: body.to_string(),
            url: None,
            fields: BTreeMap::from([(
                "group".to_string(),
                spock::format::schema::Attr::Str(group.to_string()),
            )]),
            timestamp: None,
        }
    }
    let mut f = Fixture::build(&[], None).await;
    let mix = |mut x: u64| {
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    };
    let filler = |i: usize| -> String {
        (0..5)
            .map(|k| {
                let seed = (i * 5 + k) as u64;
                let tag = if k < 2 { 'k' } else { 'z' };
                format!("{tag}{:012x}{seed:04x}", mix(seed) & 0xffff_ffff_ffff)
            })
            .collect::<Vec<_>>()
            .join(" ")
    };
    let mut seg_a = vec![
        exp_doc("a-0", "alpha beta", "running shoes are light", "g1"),
        exp_doc("a-1", "alpha gamma", "running shuttle bus", "g1"),
        exp_doc("a-2", "alpha delta", "running slowly home", "g2"),
        exp_doc("a-3", "beta gamma", "walking shoes fast", "g2"),
        exp_doc("a-4", "beta delta", "running", "g1"),
    ];
    let mut seg_b = vec![
        exp_doc("b-0", "alpha beta", "running shadow puppet", "g1"),
        exp_doc("b-1", "alpha gamma", "running shell beach", "g1"),
        exp_doc("b-2", "alpha delta", "running short race", "g2"),
        exp_doc("b-3", "beta gamma", "walking shoes fast", "g2"),
        exp_doc("b-4", "beta delta", "running", "g1"),
    ];
    for i in 0..500 {
        seg_a.push(exp_doc(
            &format!("a-z{i}"),
            &format!("title {i}"),
            &filler(i),
            "g3",
        ));
        seg_b.push(exp_doc(
            &format!("b-z{i}"),
            &format!("title {i}"),
            &filler(i),
            "g3",
        ));
    }
    let mut segs = vec![];
    for (n, docs) in [seg_a, seg_b].into_iter().enumerate() {
        let seg = write_segment(&f.index, docs).await;
        SnapshotBuilder::new(&f.catalog, &f.index)
            .await
            .unwrap()
            .append(vec![seg.file.clone()], &batch(n as u64 + 1))
            .await
            .unwrap();
        segs.push(seg);
    }
    f.segs = segs;
    f
}

#[tokio::test(flavor = "multi_thread")]
async fn configured_analysis_matches_native_and_reference() {
    let make = |prefix: &str, n: usize| {
        let mut docs = prose_docs(prefix, n);
        if docs.len() > 5 {
            docs[1].body = "Running-shoes are light".to_string();
            docs[2].body = "running the shoes have a gap".to_string();
            docs[3].body = "quick brown fox jumps".to_string();
            docs[4].body = "café naïve QUICK, fox!".to_string();
        }
        docs
    };
    let analyzers = stem_config();
    let f = Fixture::build_with(&[80, 60], Some(11), &analyzers, make).await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &analyzers);
    let r = open(&f).await;

    // Matching `run` on the English-stemmed body finds the stored `Running-shoes` doc.
    let find = f
        .live_docs()
        .into_iter()
        .find(|d| d.body == "Running-shoes are light")
        .expect("fixture doc");
    let stemmed = run(
        &r,
        json!({"query": {"match": {"body": "run"}}, "size": 1000}),
    )
    .await;
    assert!(
        scored(&stemmed).iter().any(|(id, _)| id == &find.id),
        "match body run did not find {}: {:?}",
        find.id,
        ids(&stemmed)
    );

    let cases: Vec<(&str, Value, &str)> = vec![
        ("stemming", json!({"match": {"body": "run"}}), "body:run"),
        (
            "stemmed multi-term",
            json!({"match": {"body": "RUNNING shoes"}}),
            "body:(running shoes)",
        ),
        (
            "punctuation and case",
            json!({"match": {"body": "QUICK, fox!"}}),
            "body:(quick fox)",
        ),
        (
            "hyphenated literal",
            json!({"match": {"body": "Running-shoes"}}),
            "body:(running shoes)",
        ),
        (
            "repeated terms",
            json!({"match": {"body": "run run run"}}),
            "body:(run run run)",
        ),
        (
            "phrase adjacent",
            json!({"match_phrase": {"body": "running shoes"}}),
            "body:\"running shoes\"",
        ),
        (
            "phrase gap is not adjacent",
            json!({"match_phrase": {"body": "running the shoes"}}),
            "body:\"running the shoes\"",
        ),
        (
            "phrase slop one",
            json!({"match_phrase": {"body": {"query": "quick fox", "slop": 1}}}),
            "body:\"quick fox\"~1",
        ),
        (
            "phrase slop zero",
            json!({"match_phrase": {"body": {"query": "quick fox", "slop": 0}}}),
            "body:\"quick fox\"",
        ),
        (
            "phrase prefix",
            json!({"match_phrase_prefix": {"body": "run sh"}}),
            "body:\"run sh\"*",
        ),
        (
            "term set",
            json!({"terms": {"body": ["run", "shoes"]}}),
            "body:IN [run shoes]",
        ),
        (
            "range",
            json!({"range": {"body": {"gte": "run", "lt": "shoe"}}}),
            "body:[run TO shoe}",
        ),
        (
            "multi_match most_fields",
            json!({"multi_match": {"query": "run", "fields": ["title", "body"], "type": "most_fields"}}),
            "title:run OR body:run",
        ),
    ];
    for (what, dsl, native) in cases {
        check_cold_dsl(&f, &reference, &dsl, Some(native), None, 1000, what).await;
    }

    // A phrase with an internal stop word keeps its position gaps: the gap doc does not
    // match the adjacent phrase, but matches the phrase with the stop word and slop 1.
    let adjacent = run(
        &r,
        json!({"query": {"match_phrase": {"body": "running shoes"}}, "size": 1000}),
    )
    .await;
    let gap_id = &f
        .live_docs()
        .into_iter()
        .find(|d| d.body == "running the shoes have a gap")
        .expect("gap doc")
        .id;
    assert!(
        !scored(&adjacent).iter().any(|(id, _)| id == gap_id),
        "phrase matched across a stop-word position gap"
    );
    let gap_phrase = run(
        &r,
        json!({"query": {"match_phrase": {"body": "running the shoes"}}, "size": 1000}),
    )
    .await;
    assert!(
        scored(&gap_phrase).iter().any(|(id, _)| id == gap_id),
        "phrase with the stop word did not match the gap doc"
    );
    let slop_one = run(
        &r,
        json!({"query": {"match_phrase": {"body": {"query": "running shoes", "slop": 1}}}, "size": 1000}),
    )
    .await;
    assert!(
        scored(&slop_one).iter().any(|(id, _)| id == gap_id),
        "slop 1 did not match the gap doc"
    );

    // Stop-word-only input: zero analyzed tokens matches nothing by default (native
    // QueryParser rejects an all-empty clause with AllButQueryForbidden; the DSL's
    // documented zero-token behavior is match nothing).
    let none = run(
        &r,
        json!({"query": {"match": {"body": {"query": "the and of"}}}, "size": 1000}),
    )
    .await;
    assert_eq!(none.hits.total.value, 0);
    // zero_terms_query: all matches every document with score 1.
    let all = run(
        &r,
        json!({"query": {"match": {"body": {"query": "the and of", "zero_terms_query": "all"}}}, "size": 1000}),
    )
    .await;
    assert_eq!(all.hits.total.value as usize, f.live_docs().len());
    let (full, total) = reference.search("*", 1000);
    assert_eq!(total, all.hits.total.value as usize);
    assert_same_ranking(&scored(&all), &full, 1000, "zero_terms_query all");
    // multi_match reaches the zero-token path only when every requested field yields
    // nothing: a single 41-byte token is dropped by the legacy length boundary on title
    // and by the english pipeline's identical length filter on body.
    let long_token = "a".repeat(41);
    let mm_none = run(
        &r,
        json!({"query": {"multi_match": {"query": long_token, "fields": ["title", "body"]}}, "size": 1000}),
    )
    .await;
    assert_eq!(mm_none.hits.total.value, 0);
    let mm_all = run(
        &r,
        json!({"query": {"multi_match": {"query": long_token, "fields": ["title", "body"], "zero_terms_query": "all"}}, "size": 1000}),
    )
    .await;
    assert_eq!(mm_all.hits.total.value as usize, f.live_docs().len());
    assert_same_ranking(
        &scored(&mm_all),
        &full,
        1000,
        "multi_match zero_terms_query all",
    );
    for dsl in [
        json!({"prefix": {"body": "the"}}),
        json!({"match_phrase_prefix": {"body": "the"}}),
    ] {
        let empty = run(&r, json!({"query": dsl, "size": 10})).await;
        assert_eq!(empty.hits.total.value, 0, "{dsl}");
    }

    // multi_match best_fields takes the best field score plus tie_breaker, like
    // DisjunctionMaxQuery on the two field term queries.
    let schema = reference.schema();
    let best_ref = DisjunctionMaxQuery::with_tie_breaker(
        vec![
            Box::new(TermQuery::new(
                Term::from_field_text(schema.title, "run"),
                IndexRecordOption::WithFreqs,
            )) as Box<dyn Query>,
            Box::new(TermQuery::new(
                Term::from_field_text(schema.body, "run"),
                IndexRecordOption::WithFreqs,
            )) as Box<dyn Query>,
        ],
        0.5,
    );
    let best = json!({"multi_match": {
        "query": "run", "fields": ["title", "body"],
        "type": "best_fields", "tie_breaker": 0.5}});
    check_cold_dsl(
        &f,
        &reference,
        &best,
        None,
        Some(&best_ref),
        1000,
        "multi_match best_fields",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn new_mappings_warm_before_sync_and_match_native_scores() {
    let f = Fixture::build(&[250, 200, 150], Some(17)).await;
    let reference = Reference::new(&f.all_docs(), &f.deleted);

    let cases: Vec<(&str, Value, Option<&str>)> = vec![
        (
            "match boost",
            json!({"match": {"body": {"query": "w3", "boost": 2.0}}}),
            Some("body:w3^2"),
        ),
        (
            "match phrase slop",
            json!({"match_phrase": {"body": {"query": "w1 w2", "slop": 1}}}),
            Some("body:\"w1 w2\"~1"),
        ),
        (
            "match phrase prefix",
            json!({"match_phrase_prefix": {"body": "w1 w"}}),
            Some("body:\"w1 w\"*"),
        ),
        (
            "match phrase prefix one term",
            json!({"match_phrase_prefix": {"body": "w12"}}),
            Some("body:[w12 TO w13}"),
        ),
        (
            "range all unbounded",
            json!({"range": {"title": {"gte": "*", "lte": "*"}}}),
            Some("title:[* TO *]"),
        ),
        (
            "prefix body",
            json!({"prefix": {"body": "w1"}}),
            Some("body:[w1 TO w2}"),
        ),
        (
            "prefix analyzed case",
            json!({"prefix": {"body": "W1"}}),
            Some("body:[w1 TO w2}"),
        ),
        (
            "prefix title",
            json!({"prefix": {"title": "w"}}),
            Some("title:[w TO x}"),
        ),
        (
            "prefix id",
            json!({"prefix": {"_id": "s0-1"}}),
            Some("_id:[s0-1 TO s0-2}"),
        ),
        (
            "terms body",
            json!({"terms": {"body": ["w1", "w2"]}}),
            Some("body:IN [w1 w2]"),
        ),
        (
            "terms attrs",
            json!({"terms": {"attrs.group": ["g1", "g2"]}}),
            Some("attrs.group:IN [g1 g2]"),
        ),
        (
            "terms id",
            json!({"terms": {"_id": ["s0-1", "s1-2"]}}),
            Some("_id:IN [s0-1 s1-2]"),
        ),
        (
            "range title closed open",
            json!({"range": {"title": {"gte": "w1", "lt": "w5"}}}),
            Some("title:[w1 TO w5}"),
        ),
        (
            "range body open closed",
            json!({"range": {"body": {"gt": "w2", "lte": "w8"}}}),
            Some("body:{w2 TO w8]"),
        ),
        (
            "range lower only",
            json!({"range": {"title": {"gte": "w3"}}}),
            Some("title:[w3 TO *]"),
        ),
        (
            "range upper only",
            json!({"range": {"title": {"lt": "w4"}}}),
            Some("title:[* TO w4}"),
        ),
        (
            "range id",
            json!({"range": {"_id": {"gte": "s0-10", "lte": "s0-19"}}}),
            Some("_id:[s0-10 TO s0-19]"),
        ),
    ];
    for (what, dsl, native) in cases {
        check_cold_dsl(&f, &reference, &dsl, native, None, 10, what).await;
    }

    // Boosted mappings compare against the same boosted Tantivy primitives in the reference.
    let schema = reference.schema();
    let term = |field, name| Term::from_field_text(field, name);
    let body = schema.body;
    let title = schema.title;
    let boosted_phrase = BoostQuery::new(
        Box::new(PhraseQuery::new_with_offset(vec![
            (0, term(body, "w1")),
            (1, term(body, "w2")),
        ])),
        2.0,
    );
    let boosted_prefix = BoostQuery::new(
        Box::new(RangeQuery::new(
            Bound::Included(term(body, "w1")),
            Bound::Excluded(term(body, "w2")),
        )),
        2.0,
    );
    let boosted_range = BoostQuery::new(
        Box::new(RangeQuery::new(
            Bound::Included(term(title, "w1")),
            Bound::Excluded(term(title, "w5")),
        )),
        2.0,
    );
    let boosted_terms = BoostQuery::new(
        Box::new(TermSetQuery::new(vec![term(body, "w1"), term(body, "w2")])),
        2.0,
    );
    let boosted_bool = BoostQuery::new(
        Box::new(BooleanQuery::new(vec![
            (
                Occur::Should,
                Box::new(TermQuery::new(
                    term(body, "w3"),
                    IndexRecordOption::WithFreqs,
                )) as Box<dyn Query>,
            ),
            (
                Occur::Should,
                Box::new(TermQuery::new(
                    term(body, "w7"),
                    IndexRecordOption::WithFreqs,
                )) as Box<dyn Query>,
            ),
        ])),
        2.0,
    );
    let custom_cases: Vec<(&str, Value, Box<dyn Query>)> = vec![
        (
            "match phrase boost",
            json!({"match_phrase": {"body": {"query": "w1 w2", "boost": 2.0}}}),
            Box::new(boosted_phrase),
        ),
        (
            "prefix boost",
            json!({"prefix": {"body": {"value": "w1", "boost": 2.0}}}),
            Box::new(boosted_prefix),
        ),
        (
            "terms boost",
            json!({"terms": {"body": ["w1", "w2"], "boost": 2.0}}),
            Box::new(boosted_terms),
        ),
        (
            "range boost",
            json!({"range": {"title": {"gte": "w1", "lt": "w5"}, "boost": 2.0}}),
            Box::new(boosted_range),
        ),
        (
            "bool boost",
            json!({"bool": {"should": [
                {"match": {"body": "w3"}}, {"match": {"body": "w7"}}], "boost": 2.0}}),
            Box::new(boosted_bool),
        ),
    ];
    for (what, dsl, reference_query) in custom_cases {
        check_cold_dsl(
            &f,
            &reference,
            &dsl,
            None,
            Some(reference_query.as_ref()),
            10,
            what,
        )
        .await;
    }

    // bool minimum_should_match: integer, percentage, negative, zero and above the clause
    // count, with and without must clauses.
    let w3 = json!({"match": {"body": "w3"}});
    let w7 = json!({"match": {"body": "w7"}});
    let w11 = json!({"match": {"body": "w11"}});
    let msm = |value: Value, must: Option<Value>, should: Vec<Value>| -> Value {
        let mut b = serde_json::Map::new();
        if let Some(m) = must {
            b.insert("must".to_string(), m);
        }
        b.insert("should".to_string(), Value::Array(should));
        b.insert("minimum_should_match".to_string(), value);
        json!({"bool": b})
    };
    let msm_cases: Vec<(&str, Value, Box<dyn Query>)> = vec![
        (
            "msm 1 union",
            msm(json!(1), None, vec![w3.clone(), w7.clone(), w11.clone()]),
            bool_terms(schema, &["w3", "w7", "w11"], 1, None),
        ),
        (
            "msm 2 of 3",
            msm(json!(2), None, vec![w3.clone(), w7.clone(), w11.clone()]),
            bool_terms(schema, &["w3", "w7", "w11"], 2, None),
        ),
        (
            "msm 0 same as default",
            msm(json!(0), None, vec![w3.clone(), w7.clone(), w11.clone()]),
            bool_terms(schema, &["w3", "w7", "w11"], 1, None),
        ),
        (
            "msm 4 of 3 matches none",
            msm(json!(4), None, vec![w3.clone(), w7.clone(), w11.clone()]),
            bool_terms(schema, &["w3", "w7", "w11"], 4, None),
        ),
        (
            "msm 67 percent",
            msm(
                json!("67%"),
                None,
                vec![w3.clone(), w7.clone(), w11.clone()],
            ),
            bool_terms(schema, &["w3", "w7", "w11"], 2, None),
        ),
        (
            "msm -33 percent",
            msm(
                json!("-33%"),
                None,
                vec![w3.clone(), w7.clone(), w11.clone()],
            ),
            bool_terms(schema, &["w3", "w7", "w11"], 3, None),
        ),
        (
            "msm -1 of 3",
            msm(json!(-1), None, vec![w3.clone(), w7.clone(), w11.clone()]),
            bool_terms(schema, &["w3", "w7", "w11"], 2, None),
        ),
        (
            "msm -34 percent",
            msm(
                json!("-34%"),
                None,
                vec![w3.clone(), w7.clone(), w11.clone()],
            ),
            bool_terms(schema, &["w3", "w7", "w11"], 2, None),
        ),
        (
            "msm 2 with must",
            msm(json!(2), Some(w3.clone()), vec![w7.clone(), w11.clone()]),
            bool_terms(schema, &["w7", "w11"], 2, Some("w3")),
        ),
        (
            "msm percentage with must",
            msm(
                json!("50%"),
                Some(w3.clone()),
                vec![w7.clone(), w11.clone()],
            ),
            bool_terms(schema, &["w7", "w11"], 1, Some("w3")),
        ),
        (
            "msm above should with must matches nothing",
            msm(json!(3), Some(w3.clone()), vec![w7.clone(), w11.clone()]),
            bool_terms(schema, &["w7", "w11"], 3, Some("w3")),
        ),
    ];
    for (what, dsl, ref_query) in msm_cases {
        let resp = check_cold_dsl(
            &f,
            &reference,
            &dsl,
            None,
            Some(ref_query.as_ref()),
            1000,
            what,
        )
        .await;
        if what == "msm 4 of 3 matches none" {
            assert_eq!(resp.hits.total.value, 0);
            assert_eq!(resp.hits.max_score, None);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn range_prefix_and_phrase_prefix_expand_across_segments() {
    let f = expansion_fixture().await;
    assert_eq!(f.segs.len(), 2);
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    let cases: Vec<(&str, Value, Option<&str>)> = vec![
        (
            "prefix body",
            json!({"prefix": {"body": "run"}}),
            Some("body:[run TO ruo}"),
        ),
        (
            "prefix body sh",
            json!({"prefix": {"body": "sh"}}),
            Some("body:[sh TO si}"),
        ),
        (
            "phrase prefix",
            json!({"match_phrase_prefix": {"body": "running sh"}}),
            Some("body:\"running sh\"*"),
        ),
        (
            "phrase prefix title",
            json!({"match_phrase_prefix": {"title": "alpha be"}}),
            Some("title:\"alpha be\"*"),
        ),
        (
            "range body",
            json!({"range": {"body": {"gt": "running", "lt": "walking"}}}),
            Some("body:{running TO walking}"),
        ),
        (
            "range body open",
            json!({"range": {"body": {"gte": "shadow"}}}),
            Some("body:[shadow TO *]"),
        ),
        (
            "terms body",
            json!({"terms": {"body": ["running", "walking", "shoes"]}}),
            Some("body:IN [running walking shoes]"),
        ),
        (
            "prefix id",
            json!({"prefix": {"_id": "a-0"}}),
            Some("_id:[a-0 TO a-1}"),
        ),
        (
            "range id",
            json!({"range": {"_id": {"gte": "b-1", "lte": "b-3"}}}),
            Some("_id:[b-1 TO b-3]"),
        ),
    ];
    for (what, dsl, native) in cases {
        let resp = check_cold_dsl(&f, &reference, &dsl, native, None, 10, what).await;
        assert!(!resp.hits.hits.is_empty(), "{what} matched nothing");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn phrase_prefix_max_expansions_bounds_the_expansion() {
    let make = |_prefix: &str, n: usize| -> Vec<Doc> {
        (0..n)
            .map(|i| Doc {
                id: format!("p-{i}"),
                title: "start".to_string(),
                body: format!("start br{i}"),
                url: None,
                fields: Default::default(),
                timestamp: None,
            })
            .collect()
    };
    let f = Fixture::build_with(
        &[10],
        None,
        &spock::format::analysis::AnalyzerConfig::legacy(),
        make,
    )
    .await;
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    let dsl = json!({"match_phrase_prefix": {
        "body": {"query": "start br", "max_expansions": 2}}});
    let resp = check_cold_dsl(
        &f,
        &reference,
        &dsl,
        None,
        None,
        100,
        "phrase prefix max_expansions",
    )
    .await;
    assert_eq!(sorted(ids(&resp)), ["p-0", "p-1"]);
    // The default 50-term cap finds all ten terms and matches the native phrase prefix.
    check_cold_dsl(
        &f,
        &reference,
        &json!({"match_phrase_prefix": {"body": "start br"}}),
        Some("body:\"start br\"*"),
        None,
        100,
        "phrase prefix default cap",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unsupported_forms_fail_before_any_store_read() {
    let f = Fixture::build(&[40, 30], None).await;
    let r = open(&f).await;
    let bad = [
        (json!({"query": {"exists": {"field": "title"}}}), "exists"),
        (
            json!({"query": {"exists": {"field": "attrs.group"}}}),
            "exists",
        ),
        (
            json!({"query": {"match": {"body": {"query": "w1", "fuzziness": "AUTO"}}}}),
            "fuzzy",
        ),
        (
            json!({"query": {"multi_match": {"query": "w1", "fields": ["title"], "fuzziness": "AUTO"}}}),
            "fuzzy",
        ),
        (json!({"query": {"regexp": {"title": "w.*"}}}), "regexp"),
        (json!({"query": {"wildcard": {"body": "w*"}}}), "wildcard"),
        (
            json!({"query": {"range": {"attrs.n": {"gte": 1}}}}),
            "range",
        ),
        (json!({"query": {"prefix": {"attrs.group": "g"}}}), "prefix"),
    ];
    let before = counts(&f);
    for (body, needle) in bad {
        let parsed = req(body.clone());
        // `_search` and `_count` both fail in translation, before warm.
        let err = r.search_dsl(&parsed).await.unwrap_err();
        assert_eq!(err.status, 501, "{body}: {err}");
        assert_eq!(err.kind, "unsupported_operation_exception", "{body}");
        assert!(err.reason.contains(needle), "{body}: {err}");
        let count = Request::count(Request::parse_count(&body).unwrap());
        let err = r.search_dsl(&count).await.unwrap_err();
        assert_eq!(err.status, 501, "{body} count: {err}");
    }
    let after = counts(&f).since(&before);
    assert_eq!(
        after.total_requests(),
        0,
        "unsupported forms read from storage: {}",
        describe_counts(&after)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn new_mapping_validation_errors() {
    // Parse-time validation of the new options.
    let parse_bad = [
        json!({"match": {"body": {"query": "x", "zero_terms_query": "maybe"}}}),
        json!({"match_phrase": {"body": {"query": "x y", "slop": 1.5}}}),
        json!({"prefix": {"body": {"value": "x", "extra": 1}}}),
        json!({"prefix": {"url": "x"}}),
        json!({"prefix": {"attrs.": "x"}}),
        json!({"terms": {"body": "x"}}),
        json!({"terms": {"body": ["x"], "extra": 1}}),
        json!({"terms": {"attrs.a": [{"x": 1}]}}),
        json!({"terms": {"body": [1]}}),
        json!({"range": {"body": {"gte": 1}}}),
        json!({"range": {"body": {"gt": "a", "gte": "b"}}}),
        json!({"range": {"body": {"gt": "a", "lt": "b", "lte": "c"}}}),
        json!({"range": {"body": {"boost": 2}}}),
        json!({"range": {"body": {"gt": "a", "boost": 1}, "boost": 2}}),
        json!({"range": {"url": {"gte": "a"}}}),
        json!({"multi_match": {"query": "x"}}),
        json!({"multi_match": {"query": "x", "fields": []}}),
        json!({"multi_match": {"query": "x", "fields": ["body^bad"]}}),
        json!({"multi_match": {"query": "x", "fields": ["body", "body"]}}),
        json!({"multi_match": {"query": "x", "fields": ["attrs.group"]}}),
        json!({"multi_match": {"query": "x", "fields": ["body"], "type": "phrase"}}),
        json!({"multi_match": {"query": "x", "fields": ["body"], "analyzer": "en_stem"}}),
        json!({"match": {"body": {"query": "x", "analyzer": "en_stem"}}}),
        json!({"bool": {"should": [{"match_all": {}}], "minimum_should_match": true}}),
        json!({"exists": {"field": "nope"}}),
        json!({"exists": {}}),
        json!({"fuzzy": {"title": {"fuzziness": "AUTO"}}}),
        json!({"fuzzy": {"body": "w1"}}),
        json!({"regexp": {"title": {"value": 5}}}),
        json!({"wildcard": {"title": {"nope": "x"}}}),
    ];
    for body in parse_bad {
        let e = parse_err(json!({"query": body}));
        assert_eq!(e.kind, "parsing_exception", "{body}: {e}");
        assert_eq!(e.status, 400, "{body}");
    }
    // Values that parse as JSON but are outside the accepted range are illegal arguments.
    let illegal = [
        json!({"match": {"body": {"query": "x", "boost": -1}}}),
        json!({"match_phrase": {"body": {"query": "x y", "slop": -1}}}),
        json!({"match_phrase_prefix": {"body": {"query": "x", "max_expansions": 0}}}),
        json!({"prefix": {"body": ""}}),
        json!({"multi_match": {"query": "x", "fields": ["body"], "tie_breaker": 2}}),
        json!({"bool": {"should": [{"match_all": {}}], "boost": -1}}),
    ];
    for body in illegal {
        let e = parse_err(json!({"query": body}));
        assert_eq!(e.kind, "illegal_argument_exception", "{body}: {e}");
        assert_eq!(e.status, 400, "{body}");
    }
    // Values whose analysis yields the wrong token count fail in translation as 400.
    let f = Fixture::build(&[10], None).await;
    let r = open(&f).await;
    for dsl in [
        json!({"prefix": {"body": "Running-shoes"}}),
        json!({"terms": {"body": ["x y"]}}),
        json!({"range": {"title": {"gte": "x y"}}}),
    ] {
        let e = r.search_dsl(&req(json!({"query": dsl}))).await.unwrap_err();
        assert_eq!(e.kind, "illegal_argument_exception", "{dsl}: {e}");
    }
}

// ---------------------------------------------------------------------------------------
// Query-time synonyms: the DSL clauses use the same rules as native queries

/// `match`, `match_phrase` and `multi_match` expand query-time synonyms on a cold reader,
/// match the native queries and the explicitly constructed Tantivy queries, and keep the sync
/// collect step free of store reads; exact `prefix`/`terms` remain unexpanded.
#[tokio::test(flavor = "multi_thread")]
async fn synonym_rules_match_native_and_reference_on_cold_storage() {
    use spock::format::analysis::AnalyzerConfig;
    use spock::format::synonyms::SynonymConfig;
    use spock::writer::{Writer, WriterConfig};

    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    fn syn_doc(id: &str, body: &str) -> Doc {
        Doc {
            id: id.to_string(),
            title: String::new(),
            body: body.to_string(),
            url: None,
            fields: BTreeMap::new(),
            timestamp: None,
        }
    }
    let f = Fixture::build_with(&[2, 2], None, &cfg, |prefix, _| {
        if prefix == "s0" {
            vec![
                syn_doc("s0-rs", "Running-shoes are light"),
                syn_doc("s0-red", "red running shoes"),
            ]
        } else {
            vec![
                syn_doc("s1-redbig", "red running big shoes"),
                syn_doc("s1-sn", "sneakers"),
            ]
        }
    })
    .await;
    let synonyms = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    Writer::new(&f.index, WriterConfig::default())
        .set_synonyms(&synonyms)
        .await
        .unwrap();
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let s = reference.schema();

    let body_sneakers: Box<dyn Query> = Box::new(DisjunctionMaxQuery::new(vec![
        Box::new(TermQuery::new(
            Term::from_field_text(s.body, "sneaker"),
            IndexRecordOption::WithFreqs,
        )),
        Box::new(PhraseQuery::new_with_offset(vec![
            (0, Term::from_field_text(s.body, "run")),
            (1, Term::from_field_text(s.body, "shoe")),
        ])),
    ]));
    let resp = check_cold_dsl(
        &f,
        &reference,
        &json!({"match": {"body": "sneakers"}}),
        Some("body:sneakers"),
        Some(body_sneakers.as_ref()),
        10,
        "synonym match",
    )
    .await;
    assert_eq!(sorted(ids(&resp)), ["s0-red", "s0-rs", "s1-sn"]);

    let body_phrase: Box<dyn Query> = Box::new(DisjunctionMaxQuery::new(vec![
        Box::new(PhraseQuery::new_with_offset(vec![
            (0, Term::from_field_text(s.body, "red")),
            (1, Term::from_field_text(s.body, "sneaker")),
        ])),
        Box::new(PhraseQuery::new_with_offset(vec![
            (0, Term::from_field_text(s.body, "red")),
            (1, Term::from_field_text(s.body, "run")),
            (2, Term::from_field_text(s.body, "shoe")),
        ])),
    ]));
    let resp = check_cold_dsl(
        &f,
        &reference,
        &json!({"match_phrase": {"body": "red sneakers"}}),
        Some("body:\"red sneakers\""),
        Some(body_phrase.as_ref()),
        10,
        "synonym match_phrase",
    )
    .await;
    assert_eq!(sorted(ids(&resp)), ["s0-red"]);

    // multi_match uses the same per-field match expansion (body only here).
    let resp = check_cold_dsl(
        &f,
        &reference,
        &json!({"multi_match": {"query": "sneakers", "fields": ["body"]}}),
        Some("body:sneakers"),
        Some(body_sneakers.as_ref()),
        10,
        "synonym multi_match",
    )
    .await;
    assert_eq!(sorted(ids(&resp)), ["s0-red", "s0-rs", "s1-sn"]);

    // Exact clauses are not synonym-expanded.
    let r = open(&f).await;
    let prefix = all_ids(&r, json!({"prefix": {"body": "sneak"}})).await;
    assert_eq!(sorted(prefix), ["s1-sn"]);
    let terms = all_ids(&r, json!({"terms": {"body": ["sneakers"]}})).await;
    assert_eq!(sorted(terms), ["s1-sn"]);
}

// ---------------------------------------------------------------------------------------
// Timestamp contract: Grafana request surface (issue #24 task B)

fn checkout_doc(id: &str, ts: i64, title: &str, body: &str) -> Doc {
    Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::from([("id".to_string(), Attr::Str(id.to_string()))]),
        timestamp: Some(ts),
    }
}

/// The seven-event checkout corpus from the fixture capture (plus a deleted matching decoy).
fn checkout_docs() -> Vec<Doc> {
    vec![
        checkout_doc(
            "before-window",
            TS_BASE_MS - 1_000,
            "checkout",
            "timeout before the window",
        ),
        checkout_doc(
            "at-start",
            TS_BASE_MS,
            "checkout",
            "timeout contacting inventory",
        ),
        checkout_doc(
            "retry",
            TS_BASE_MS + 42_000,
            "checkout",
            "timeout retrying inventory",
        ),
        checkout_doc(
            "other-service",
            TS_BASE_MS + 65_000,
            "payments",
            "timeout contacting the processor",
        ),
        checkout_doc(
            "success",
            TS_BASE_MS + 105_000,
            "checkout",
            "order completed",
        ),
        checkout_doc(
            "at-end",
            TS_BASE_MS + 179_999,
            "checkout",
            "timeout writing confirmation",
        ),
        checkout_doc(
            "after-window",
            TS_BASE_MS + 180_000,
            "checkout",
            "timeout after the window",
        ),
        checkout_doc(
            "deleted-match",
            TS_BASE_MS + 5_000,
            "checkout",
            "timeout deleted by the overwrite",
        ),
    ]
}

/// Three segments of the corpus with one matching decoy deleted, so every query path sees
/// deleted docs across segments.
async fn checkout_fixture() -> TsFixture {
    let docs = checkout_docs();
    let mut it = docs.into_iter();
    let segs = vec![
        it.by_ref().take(3).collect(),
        it.by_ref().take(3).collect(),
        it.collect(),
    ];
    TsFixture::build_segments(segs, &["deleted-match".to_string()]).await
}

/// The checkout corpus with enough filler docs in each segment to force a cold query to
/// read blocks the open's suffix read did not cover. Fillers never match the Grafana query.
async fn grafana_fixture() -> TsFixture {
    let docs = checkout_docs();
    let mut it = docs.into_iter();
    let mut segs = vec![
        it.by_ref().take(3).collect::<Vec<_>>(),
        it.by_ref().take(3).collect::<Vec<_>>(),
        it.collect::<Vec<_>>(),
    ];
    for (n, seg) in segs.iter_mut().enumerate() {
        for i in 0..200 {
            let id = format!("filler-{n}-{i}");
            let body = (0..20)
                .map(|j| format!("u{}", (n * 200 + i) * 20 + j))
                .collect::<Vec<_>>()
                .join(" ");
            seg.push(Doc {
                id: id.clone(),
                title: "filler".to_string(),
                body,
                url: None,
                fields: BTreeMap::from([("id".to_string(), Attr::Str(id))]),
                timestamp: Some(TS_BASE_MS + (i as i64) * 50 + n as i64),
            });
        }
    }
    TsFixture::build_segments(
        segs,
        &[
            "deleted-match".to_string(),
            "filler-0-3".to_string(),
            "filler-1-7".to_string(),
        ],
    )
    .await
}

fn grafana_body(file: &str) -> Value {
    let fixture: Value = serde_json::from_str(file).unwrap();
    fixture["exchanges"][0]["request"]["body"]["ndjson"][1].clone()
}

fn grafana_hits(file: &str) -> Value {
    let fixture: Value = serde_json::from_str(file).unwrap();
    fixture["exchanges"][0]["response"]["body"]["responses"][0]["hits"].clone()
}

fn aggs_one(id: &str, spec: Value) -> Value {
    let mut aggs = serde_json::Map::new();
    aggs.insert(id.to_string(), spec);
    json!({"aggs": Value::Object(aggs), "size": 0})
}

fn date_histogram_spec(overrides: &[(&str, Value)]) -> Value {
    let mut dh = serde_json::Map::new();
    dh.insert("field".to_string(), json!("@timestamp"));
    dh.insert("interval".to_string(), json!("60s"));
    dh.insert("min_doc_count".to_string(), json!(0));
    dh.insert(
        "extended_bounds".to_string(),
        json!({"min": TS_BASE_MS, "max": TS_BASE_MS + 179_999}),
    );
    dh.insert("format".to_string(), json!("epoch_millis"));
    for (key, value) in overrides {
        if value.is_null() {
            dh.remove(*key);
        } else {
            dh.insert((*key).to_string(), value.clone());
        }
    }
    let mut spec = serde_json::Map::new();
    spec.insert("date_histogram".to_string(), Value::Object(dh));
    Value::Object(spec)
}

#[allow(clippy::too_many_arguments)]
fn histogram_request(
    id: &str,
    interval: &str,
    min_doc_count: u64,
    extended_bounds: Option<(i64, i64)>,
    range: (i64, i64),
    query: &str,
    size: usize,
) -> Value {
    let mut dh = json!({
        "field": "@timestamp",
        "interval": interval,
        "min_doc_count": min_doc_count,
        "format": "epoch_millis",
    });
    if let Some((min, max)) = extended_bounds {
        dh["extended_bounds"] = json!({"min": min, "max": max});
    }
    let mut aggs = serde_json::Map::new();
    aggs.insert(id.to_string(), json!({"date_histogram": dh}));
    json!({
        "aggs": Value::Object(aggs),
        "query": {"bool": {"filter": [
            {"range": {"@timestamp": {
                "format": "epoch_millis", "gte": range.0, "lte": range.1
            }}},
            {"query_string": {"analyze_wildcard": true, "query": query}}
        ]}},
        "size": size,
    })
}

fn pinned_buckets(id: &str, counts: [u64; 3]) -> Value {
    let buckets = json!([
        {
            "key_as_string": "1797768000000",
            "key": 1_797_768_000_000i64,
            "doc_count": counts[0],
        },
        {
            "key_as_string": "1797768060000",
            "key": 1_797_768_060_000i64,
            "doc_count": counts[1],
        },
        {
            "key_as_string": "1797768120000",
            "key": 1_797_768_120_000i64,
            "doc_count": counts[2],
        },
    ]);
    let mut inner = serde_json::Map::new();
    inner.insert("buckets".to_string(), buckets);
    let mut outer = serde_json::Map::new();
    outer.insert(id.to_string(), Value::Object(inner));
    Value::Object(outer)
}

fn pinned_buckets_201(id: &str) -> Value {
    pinned_buckets(id, [2, 0, 1])
}

fn pinned_buckets_211(id: &str) -> Value {
    pinned_buckets(id, [2, 1, 1])
}

#[tokio::test(flavor = "multi_thread")]
async fn grafana_explore_logs_request_matches_the_fixture_cold_and_warm() {
    let f = grafana_fixture().await;
    let reader = open_ts(&f).await;
    let explore = include_str!("../../fixtures/grafana/explore-logs.json");
    let full = grafana_body(explore);
    let request = Request::parse(&full).unwrap();
    let (resp, cold) = reader.search_dsl_with_counts(&request).await.unwrap();
    assert!((2..=3).contains(&cold.rounds()), "cold rounds: {cold:?}");
    assert!(cold.requests(Kind::RangeGet) > 0 || cold.total_requests() > 0);
    let v = serde_json::to_value(&resp).unwrap();
    let mut expected = grafana_hits(explore);
    for hit in expected["hits"].as_array_mut().unwrap() {
        hit["_index"] = json!("idx");
    }
    assert_eq!(v["hits"], expected);
    // Explore logs returns the pinned hits and the pinned aggregation in one response.
    assert_eq!(v["aggregations"], pinned_buckets_201("1"));
    assert_eq!(ids(&resp), ["at-end", "retry", "at-start"]);
    assert_eq!(resp.hits.max_score, None);
    assert!(resp.hits.hits.iter().all(|h| h.score.is_none()));
    assert_eq!(
        resp.hits.hits[0].fields.as_ref().unwrap()["@timestamp"],
        json!(["2026-12-20T12:02:59.999Z"])
    );
    assert_eq!(
        resp.hits.hits[1].fields.as_ref().unwrap()["@timestamp"],
        json!(["2026-12-20T12:00:42.000Z"])
    );
    assert_eq!(
        resp.hits.hits[2].fields.as_ref().unwrap()["@timestamp"],
        json!(["2026-12-20T12:00:00.000Z"])
    );
    assert_eq!(
        resp.hits.hits[0].sort,
        Some(vec![Some(TS_BASE_MS + 179_999)])
    );
    assert_eq!(
        resp.hits.hits[1].sort,
        Some(vec![Some(TS_BASE_MS + 42_000)])
    );
    assert_eq!(resp.hits.hits[2].sort, Some(vec![Some(TS_BASE_MS)]));

    // Warm repeat reads nothing and returns the same hits and buckets.
    let (again, warm) = reader.search_dsl_with_counts(&request).await.unwrap();
    assert_eq!(again.hits, resp.hits);
    assert_eq!(again.aggregations, resp.aggregations);
    assert_eq!(warm.total_requests(), 0, "warm repeat: {warm:?}");
    assert_eq!(warm.rounds(), 0);

    // Paging and size 0 over the same sorted request.
    let page = run(
        &reader,
        json!({
            "query": full["query"],
            "sort": full["sort"],
            "docvalue_fields": full["docvalue_fields"],
            "fields": full["fields"],
            "from": 1,
            "size": 1,
        }),
    )
    .await;
    assert_eq!(ids(&page), ["retry"]);
    assert_eq!(page.hits.total.value, 3);
    let count_only = run(
        &reader,
        json!({
            "query": full["query"],
            "sort": full["sort"],
            "size": 0,
        }),
    )
    .await;
    assert_eq!(count_only.hits.total.value, 3);
    assert!(count_only.hits.hits.is_empty());
    assert_eq!(count_only.hits.max_score, None);

    // The count-panel fixture returns no hits and the pinned buckets.
    let count_panel = include_str!("../../fixtures/grafana/count-panel.json");
    let cp = run(&reader, grafana_body(count_panel)).await;
    assert_eq!(cp.hits.total.value, 3);
    assert_eq!(cp.hits.max_score, None);
    assert!(cp.hits.hits.is_empty());
    assert_eq!(
        serde_json::to_value(&cp).unwrap()["aggregations"],
        pinned_buckets_201("2")
    );
    assert_eq!(cp.to_count().count, 3);
}

/// Both filter shapes pin the fixture bucket bytes, ids echoed verbatim, `key_as_string` as
/// the epoch-millisecond string, 1m == 60s, and `size: 0` vs hits with aggregations.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_pins_buckets_for_both_filter_shapes() {
    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let bounds = (TS_BASE_MS, TS_BASE_MS + 179_999);
    let range = bounds;

    let body = histogram_request(
        "2",
        "60s",
        0,
        Some(bounds),
        range,
        "title:checkout AND body:timeout",
        0,
    );
    let resp = run(&r, body).await;
    assert_eq!(resp.hits.total.value, 3);
    assert!(resp.hits.hits.is_empty());
    assert_eq!(resp.hits.max_score, None);
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        pinned_buckets_201("2")
    );

    // 1m is the same 60,000 ms as 60s; id "1" is echoed and hits ride with the buckets.
    let body = histogram_request("1", "1m", 0, Some(bounds), range, "body:timeout", 10);
    let with_hits = run(&r, body).await;
    assert_eq!(with_hits.hits.total.value, 4);
    assert_eq!(with_hits.hits.hits.len(), 4);
    assert!(with_hits.hits.max_score.is_some());
    assert_eq!(
        serde_json::to_value(&with_hits).unwrap()["aggregations"],
        pinned_buckets_211("1")
    );
    assert_eq!(
        with_hits.aggregations.as_ref().unwrap()["1"].buckets.len(),
        3
    );
    assert_eq!(
        with_hits.aggregations.as_ref().unwrap()["1"].buckets[0].key_as_string,
        "1797768000000"
    );

    let sixty_s = run(
        &r,
        histogram_request("1", "60s", 0, Some(bounds), range, "body:timeout", 0),
    )
    .await;
    assert_eq!(
        serde_json::to_value(&sixty_s).unwrap()["aggregations"],
        serde_json::to_value(&with_hits).unwrap()["aggregations"]
    );

    // The `aggregations` alias parses and runs identically.
    let mut alias = histogram_request(
        "2",
        "60s",
        0,
        Some(bounds),
        range,
        "title:checkout AND body:timeout",
        0,
    );
    let aggs = alias.as_object_mut().unwrap().remove("aggs").unwrap();
    alias
        .as_object_mut()
        .unwrap()
        .insert("aggregations".to_string(), aggs);
    let alias_resp = run(&r, alias).await;
    assert_eq!(
        serde_json::to_value(&alias_resp).unwrap()["aggregations"],
        pinned_buckets_201("2")
    );
}

/// The fixed `ms|s|m|h|d` interval family parses to milliseconds (`500ms` == 500,
/// `1000ms` == `1s`, `1m` == `60s` == 60,000).
#[test]
fn date_histogram_accepts_the_fixed_interval_family() {
    let range = (TS_BASE_MS, TS_BASE_MS + 1_000);
    for (interval, ms) in [
        ("1ms", 1),
        ("500ms", 500),
        ("1000ms", 1_000),
        ("1500ms", 1_500),
        ("1s", 1_000),
        ("30s", 30_000),
        ("1m", 60_000),
        ("60s", 60_000),
        ("5m", 300_000),
        ("1h", 3_600_000),
        ("2h", 7_200_000),
        ("1d", 86_400_000),
    ] {
        let body = histogram_request(
            "2",
            interval,
            0,
            Some((TS_BASE_MS, TS_BASE_MS + 1_000)),
            range,
            "body:timeout",
            0,
        );
        let parsed = Request::parse(&body).unwrap();
        assert_eq!(
            parsed.aggs.as_ref().unwrap().interval_ms,
            ms,
            "interval {interval}"
        );
    }
}

/// A 500ms interval floors non-aligned bounds across millisecond timestamps, assigns each
/// document to its 500ms bucket, and keeps the 10,000-bucket request cap before any read.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_500ms_aligns_the_grid_and_caps_the_span() {
    let base = TS_BASE_MS;
    assert_eq!(base % 500, 0);
    let docs = vec![
        checkout_doc("a", base + 100, "checkout", "timeout in the first bucket"),
        checkout_doc("b", base + 600, "checkout", "timeout in the second bucket"),
        checkout_doc("c", base + 1_199, "checkout", "timeout in the third bucket"),
    ];
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;

    // Non-aligned bounds floor to base, base+500 and base+1000 (three buckets).
    let body = histogram_request(
        "2",
        "500ms",
        0,
        Some((base + 1, base + 1_199)),
        (base, base + 2_000),
        "body:timeout",
        0,
    );
    let resp = run(&r, body).await;
    assert_eq!(resp.hits.total.value, 3);
    let key = |i: i64| base + i * 500;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        json!({
            "2": {"buckets": [
                {"key_as_string": key(0).to_string(), "key": key(0), "doc_count": 1},
                {"key_as_string": key(1).to_string(), "key": key(1), "doc_count": 1},
                {"key_as_string": key(2).to_string(), "key": key(2), "doc_count": 1},
            ]}
        })
    );

    // The 10,000-bucket cap counts 500ms buckets, rejects 10,001 before any store read.
    let at_limit = (base, base + (MAX_BUCKETS as i64 - 1) * 500);
    let body = histogram_request(
        "2",
        "500ms",
        0,
        Some(at_limit),
        (base, base + 500),
        "body:timeout",
        0,
    );
    let resp = run(&r, body).await;
    assert_eq!(
        resp.aggregations.as_ref().unwrap()["2"].buckets.len(),
        MAX_BUCKETS
    );
    let over_limit = (base, base + MAX_BUCKETS as i64 * 500);
    let body = histogram_request(
        "2",
        "500ms",
        0,
        Some(over_limit),
        (base, base + 500),
        "body:timeout",
        0,
    );
    let before = counts_ts(&f);
    let parsed = Request::parse(&body).unwrap();
    let e = r.search_dsl(&parsed).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("500ms"), "{e}");
    assert!(e.reason.contains(&(MAX_BUCKETS + 1).to_string()), "{e}");
    assert!(e.reason.contains(&MAX_BUCKETS.to_string()), "{e}");
    assert_eq!(
        counts_ts(&f).since(&before).total_requests(),
        0,
        "500ms bucket-bound rejection read storage"
    );
}

/// Without `extended_bounds` the histogram spans the timestamp range filter's bounds;
/// `min_doc_count: 1` omits empty buckets; non-aligned bounds floor to the grid.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_uses_range_bounds_and_min_doc_count() {
    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let bounds = (TS_BASE_MS, TS_BASE_MS + 179_999);

    let body = histogram_request(
        "2",
        "60s",
        0,
        None,
        bounds,
        "title:checkout AND body:timeout",
        0,
    );
    let resp = run(&r, body).await;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        pinned_buckets_201("2")
    );

    let body = histogram_request(
        "2",
        "60s",
        1,
        None,
        bounds,
        "title:checkout AND body:timeout",
        0,
    );
    let resp = run(&r, body).await;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        json!({
            "2": {"buckets": [
                {"key_as_string": "1797768000000", "key": 1_797_768_000_000i64, "doc_count": 2},
                {"key_as_string": "1797768120000", "key": 1_797_768_120_000i64, "doc_count": 1},
            ]}
        })
    );

    // Non-grid-aligned gte/lte: BASE + 1s and BASE + 90s floor to the 60s grid.
    let non_aligned = (TS_BASE_MS + 1_000, TS_BASE_MS + 90_000);
    let body = histogram_request("g", "60s", 0, None, non_aligned, "body:timeout", 0);
    let resp = run(&r, body).await;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        json!({
            "g": {"buckets": [
                {"key_as_string": "1797768000000", "key": 1_797_768_000_000i64, "doc_count": 1},
                {"key_as_string": "1797768060000", "key": 1_797_768_060_000i64, "doc_count": 1},
            ]}
        })
    );
}

/// Documents outside `extended_bounds` are not filtered out: each still counts in its own
/// grid bucket alongside the zero-filled `extended_bounds` span.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_counts_documents_outside_extended_bounds_in_their_own_buckets() {
    let base = TS_BASE_MS;
    let docs = vec![
        checkout_doc("t0-a", base, "checkout", "timeout at t0"),
        checkout_doc("t0-b", base + 30_000, "checkout", "timeout at t0 plus 30s"),
        checkout_doc(
            "late",
            base + 120_000,
            "checkout",
            "timeout at t0 plus 120s",
        ),
    ];
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;
    let middle = (base + 60_000, base + 119_999);
    let body = histogram_request(
        "2",
        "60s",
        0,
        Some(middle),
        (base, base + 180_000),
        "body:timeout",
        0,
    );
    let resp = run(&r, body).await;
    assert_eq!(resp.hits.total.value, 3);
    let low = base;
    let mid = base + 60_000;
    let high = base + 120_000;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        json!({
            "2": {"buckets": [
                {"key_as_string": low.to_string(), "key": low, "doc_count": 2},
                {"key_as_string": mid.to_string(), "key": mid, "doc_count": 0},
                {"key_as_string": high.to_string(), "key": high, "doc_count": 1},
            ]}
        })
    );
}

/// Exclusive timestamp range bounds are narrowed by 1 ms before flooring to the bucket
/// grid: a grid-exact exclusive edge adds no phantom zero bucket, while a non-exact edge
/// keeps the grid bucket its narrowed value falls in.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_narrows_exclusive_bounds_before_grid_alignment() {
    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let base = TS_BASE_MS;
    let exclusive = |lower: i64, upper: i64| {
        json!({
            "aggs": {"e": {"date_histogram": {
                "field": "@timestamp",
                "interval": "60s",
                "min_doc_count": 0,
                "format": "epoch_millis"
            }}},
            "query": {"bool": {"filter": [
                {"range": {"@timestamp": {
                    "format": "epoch_millis", "gt": lower, "lt": upper
                }}},
                {"query_string": {"analyze_wildcard": true, "query": "body:timeout"}}
            ]}},
            "size": 0
        })
    };
    // gt base-1 and lt base+120000 sit just inside adjacent grid buckets; after narrowing
    // they floor to base and base+60000, with no phantom base-60000/base+120000 bucket.
    let body = exclusive(base - 1, base + 120_000);
    let resp = run(&r, body).await;
    assert_eq!(resp.hits.total.value, 3);
    let first = base;
    let second = base + 60_000;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        json!({
            "e": {"buckets": [
                {"key_as_string": first.to_string(), "key": first, "doc_count": 2},
                {"key_as_string": second.to_string(), "key": second, "doc_count": 1},
            ]}
        })
    );
    // Non-exact exclusive edges each fall inside a bucket: gt base-1000 narrows to base-999
    // (floors to base-60000), lt base+70000 narrows to base+69999 (floors to base+60000).
    let body = exclusive(base - 1_000, base + 70_000);
    let resp = run(&r, body).await;
    assert_eq!(resp.hits.total.value, 3);
    let before = base - 60_000;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        json!({
            "e": {"buckets": [
                {"key_as_string": before.to_string(), "key": before, "doc_count": 0},
                {"key_as_string": first.to_string(), "key": first, "doc_count": 2},
                {"key_as_string": second.to_string(), "key": second, "doc_count": 1},
            ]}
        })
    );
}

/// The final grid is contiguous from the requested span through observed matches: one
/// extended bucket at `t0` and a match at `t0+3s` with a 1s interval fills the gaps at
/// `t0+1s` and `t0+2s`.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_fills_gaps_between_extended_bounds_and_observed_matches() {
    let t0 = TS_BASE_MS;
    let docs = vec![
        checkout_doc("at-t0", t0, "checkout", "timeout at t0"),
        checkout_doc("at-3s", t0 + 3_000, "checkout", "timeout at t0+3s"),
    ];
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;
    let body = histogram_request(
        "2",
        "1s",
        0,
        Some((t0, t0)),
        (t0, t0 + 3_000),
        "body:timeout",
        0,
    );
    let resp = run(&r, body).await;
    assert_eq!(resp.hits.total.value, 2);
    let k = |i: i64| t0 + i * 1_000;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        json!({
            "2": {"buckets": [
                {"key_as_string": k(0).to_string(), "key": k(0), "doc_count": 1},
                {"key_as_string": k(1).to_string(), "key": k(1), "doc_count": 0},
                {"key_as_string": k(2).to_string(), "key": k(2), "doc_count": 0},
                {"key_as_string": k(3).to_string(), "key": k(3), "doc_count": 1},
            ]}
        })
    );
}

/// The bucket span is capped at `MAX_BUCKETS`: the limit itself is accepted, one more bucket
/// is rejected before any store read, and a matching document one bucket beyond an at-cap
/// requested span is rejected when the expanded contiguous grid crosses the cap.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_rejects_more_than_max_buckets() {
    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let range = (TS_BASE_MS, TS_BASE_MS + 179_999);

    let at_limit = (TS_BASE_MS, TS_BASE_MS + (MAX_BUCKETS as i64 - 1) * 1_000);
    let body = histogram_request(
        "2",
        "1s",
        1,
        Some(at_limit),
        range,
        "title:checkout AND body:timeout",
        0,
    );
    let resp = run(&r, body).await;
    let buckets = &resp.aggregations.as_ref().unwrap()["2"].buckets;
    assert_eq!(buckets.len(), 3);
    assert_eq!(buckets[0].key, TS_BASE_MS);
    assert_eq!(buckets[1].key, TS_BASE_MS + 42_000);
    assert_eq!(buckets[2].key, TS_BASE_MS + 179_000);
    assert!(buckets.iter().all(|b| b.doc_count == 1));

    let over_limit = (TS_BASE_MS, TS_BASE_MS + MAX_BUCKETS as i64 * 1_000);
    let body = histogram_request("2", "1s", 0, Some(over_limit), range, "body:timeout", 0);
    let before = counts_ts(&f);
    let parsed = Request::parse(&body).unwrap();
    let e = r.search_dsl(&parsed).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("buckets"), "{e}");
    assert!(e.reason.contains(&MAX_BUCKETS.to_string()), "{e}");
    assert_eq!(
        counts_ts(&f).since(&before).total_requests(),
        0,
        "bucket-bound rejection read storage"
    );
}

/// A matching document one bucket beyond an at-cap requested span expands the contiguous grid
/// past `MAX_BUCKETS`: the structured cap error replaces what would be 10,001 buckets.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_rejects_observed_matches_pushing_the_grid_past_max_buckets() {
    let base = TS_BASE_MS;
    let cap_span_end = base + (MAX_BUCKETS as i64 - 1) * 1_000;
    let beyond = base + MAX_BUCKETS as i64 * 1_000;
    let docs = vec![
        checkout_doc("inside", base, "checkout", "timeout inside"),
        checkout_doc("beyond", beyond, "checkout", "timeout beyond"),
    ];
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;
    let body = histogram_request(
        "2",
        "1s",
        0,
        Some((base, cap_span_end)),
        (base, beyond),
        "body:timeout",
        0,
    );
    let parsed = Request::parse(&body).unwrap();
    assert_eq!(parsed.aggs.as_ref().unwrap().interval_ms, 1_000);
    let e = r.search_dsl(&parsed).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("buckets"), "{e}");
    assert!(e.reason.contains(&(MAX_BUCKETS + 1).to_string()), "{e}");
    assert!(e.reason.contains(&MAX_BUCKETS.to_string()), "{e}");
}

/// Matches spread across segments cannot grow the intermediate histogram map past
/// `MAX_BUCKETS`: each segment is below the cap, the merge overflows the cap, and the
/// expanded observed span is reported as the structured cap error.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_merge_bounds_intermediate_keys_and_reports_span_overflow() {
    let base = TS_BASE_MS;
    let make_seg = |offset: i64, n: usize| -> Vec<Doc> {
        (0..n)
            .map(|i| {
                checkout_doc(
                    &format!("d-{offset}-{i}"),
                    base + (offset + i as i64) * 1_000,
                    "checkout",
                    "timeout match",
                )
            })
            .collect()
    };
    // 5,001 distinct buckets per segment: each segment map is below MAX_BUCKETS, while the
    // merged set is 10,002 distinct keys.
    let f = TsFixture::build_segments(vec![make_seg(0, 5_001), make_seg(5_001, 5_001)], &[]).await;
    let r = open_ts(&f).await;
    let end = base + 10_002 * 1_000;
    let body = histogram_request(
        "2",
        "1s",
        0,
        Some((base, base)),
        (base, end),
        "body:timeout",
        0,
    );
    let e = r.search_dsl(&req(body)).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("buckets"), "{e}");
    assert!(e.reason.contains("10002"), "{e}");
    assert!(e.reason.contains(&MAX_BUCKETS.to_string()), "{e}");
}

/// Inferred histogram bounds come only from guaranteed `must`/`filter` timestamp ranges:
/// optional or disjunctive `should` clauses cannot narrow them, and a missing required side
/// needs `extended_bounds`.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_inferred_bounds_ignore_should_clauses() {
    let t0 = TS_BASE_MS;
    let docs = vec![
        checkout_doc("at-t0", t0, "checkout", "timeout at t0"),
        checkout_doc("at-3s", t0 + 3_000, "checkout", "timeout at t0+3s"),
    ];
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;
    let dh = json!({
        "field": "@timestamp",
        "interval": "1s",
        "min_doc_count": 0,
        "format": "epoch_millis"
    });

    // (a) filter range [t0, t0+3s] plus a should at t0+1s: the grid covers the filter range.
    let body = json!({
        "aggs": {"2": {"date_histogram": dh}},
        "query": {"bool": {
            "filter": [
                {"range": {"@timestamp": {
                    "format": "epoch_millis", "gte": t0, "lte": t0 + 3_000
                }}},
                {"query_string": {"analyze_wildcard": true, "query": "body:timeout"}}
            ],
            "should": [
                {"range": {"@timestamp": {
                    "format": "epoch_millis", "gte": t0 + 1_000, "lte": t0 + 1_000
                }}}
            ]
        }},
        "size": 0
    });
    let resp = run(&r, body).await;
    assert_eq!(resp.hits.total.value, 2);
    let k = |i: i64| t0 + i * 1_000;
    assert_eq!(
        serde_json::to_value(&resp).unwrap()["aggregations"],
        json!({
            "2": {"buckets": [
                {"key_as_string": k(0).to_string(), "key": k(0), "doc_count": 1},
                {"key_as_string": k(1).to_string(), "key": k(1), "doc_count": 0},
                {"key_as_string": k(2).to_string(), "key": k(2), "doc_count": 0},
                {"key_as_string": k(3).to_string(), "key": k(3), "doc_count": 1},
            ]}
        })
    );

    // (b) a one-sided filter whose missing side was previously completed by a should is now
    // the explicit 400 asking for extended_bounds.
    let body = json!({
        "aggs": {"2": {"date_histogram": dh}},
        "query": {"bool": {
            "filter": [
                {"range": {"@timestamp": {
                    "format": "epoch_millis", "gte": t0
                }}}
            ],
            "should": [
                {"range": {"@timestamp": {
                    "format": "epoch_millis", "lte": t0 + 3_000
                }}}
            ]
        }},
        "size": 0
    });
    let e = r.search_dsl(&req(body)).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "parsing_exception", "{e}");
    assert!(e.reason.contains("extended_bounds"), "{e}");
    assert!(e.reason.contains("lower and upper"), "{e}");
    assert!(e.reason.contains(TS_FIELD), "{e}");

    // (c) no guaranteed range and no extended_bounds, whether match_all or only a should
    // timestamp range, is the existing explicit 400.
    for body in [
        json!({
            "aggs": {"2": {"date_histogram": dh}},
            "query": {"match_all": {}},
            "size": 0
        }),
        json!({
            "aggs": {"2": {"date_histogram": dh}},
            "query": {"bool": {"should": [
                {"range": {"@timestamp": {
                    "format": "epoch_millis", "gte": t0, "lte": t0 + 3_000
                }}}
            ]}},
            "size": 0
        }),
    ] {
        let e = r.search_dsl(&req(body.clone())).await.unwrap_err();
        assert_eq!(e.status, 400, "{body}: {e}");
        assert_eq!(e.kind, "parsing_exception", "{body}: {e}");
        assert!(e.reason.contains("extended_bounds"), "{body}: {e}");
    }
}

/// A directly constructed `Request` cannot supply a non-positive interval and panic in the
/// grid arithmetic; both loaded and empty contracted indexes return the structured 400.
#[tokio::test(flavor = "multi_thread")]
async fn direct_request_interval_is_validated_before_grid_arithmetic() {
    let make = |interval_ms: i64| Request {
        aggs: Some(DateHistogramRequest {
            name: "2".to_string(),
            field: TS_FIELD.to_string(),
            interval_ms,
            min_doc_count: 0,
            extended_bounds: Some(DateHistogramBounds {
                min: TS_BASE_MS,
                max: TS_BASE_MS + 3_000,
            }),
        }),
        size: 0,
        ..Request::default()
    };
    let loaded_f = checkout_fixture().await;
    let loaded = open_ts(&loaded_f).await;
    let dir = TempDir::new().unwrap();
    let (_, index) = new_index_ts(&dir).await;
    let empty = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(empty.view().snapshot_id(), None);
    for interval_ms in [0i64, -5_000i64] {
        let before = counts_ts(&loaded_f);
        for (label, reader) in [("loaded", &loaded), ("empty", &empty)] {
            let e = reader.search_dsl(&make(interval_ms)).await.unwrap_err();
            assert_eq!(e.status, 400, "{label} {interval_ms}: {e}");
            assert_eq!(
                e.kind, "illegal_argument_exception",
                "{label} {interval_ms}: {e}"
            );
            assert!(e.reason.contains("interval"), "{label} {interval_ms}: {e}");
            assert!(
                e.reason.contains(&format!("{interval_ms}ms")),
                "{label} {interval_ms}: {e}"
            );
            assert!(e.reason.contains("positive"), "{label} {interval_ms}: {e}");
        }
        assert_eq!(
            counts_ts(&loaded_f).since(&before).total_requests(),
            0,
            "direct interval errors read storage"
        );
    }
}

/// Every unsupported aggregation shape is an explicit 400 (with the inventory's error kinds
/// and reason needles) and never reads storage.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_unsupported_shapes_are_explicit_errors() {
    // Parse-time structural and option rejections: (request, reason needle).
    let mut parse_bad: Vec<(Value, &str)> = vec![];
    for kind in [
        "terms",
        "avg",
        "max",
        "min",
        "sum",
        "cardinality",
        "histogram",
        "range",
    ] {
        let mut spec = serde_json::Map::new();
        spec.insert(kind.to_string(), json!({"field": "@timestamp"}));
        parse_bad.push((
            aggs_one("2", Value::Object(spec.clone())),
            "only [date_histogram] is supported",
        ));
        parse_bad.push((aggs_one("2", Value::Object(spec)), kind));
    }
    // Multiple named aggregations.
    let mut two = serde_json::Map::new();
    two.insert("1".to_string(), date_histogram_spec(&[]));
    two.insert("2".to_string(), date_histogram_spec(&[]));
    parse_bad.push((
        json!({"aggs": Value::Object(two)}),
        "exactly one named aggregation",
    ));
    parse_bad.push((json!({"aggs": {}}), "exactly one aggregation"));
    parse_bad.push((json!({"aggregations": {}}), "exactly one aggregation"));
    parse_bad.push((json!({"aggs": []}), "[aggs] must be an object"));
    parse_bad.push((aggs_one("2", json!("date_histogram")), "must be an object"));
    parse_bad.push((aggs_one("2", json!({})), "must not be empty"));
    parse_bad.push((
        aggs_one("2", json!({"date_histogram": []})),
        "must be an object",
    ));
    // Nested or sibling aggregations.
    parse_bad.push((
        aggs_one(
            "2",
            date_histogram_spec(&[("aggs", json!({"sub": {"terms": {"field": "@timestamp"}}}))]),
        ),
        "nested [aggs] aggregations",
    ));
    let mut nested = date_histogram_spec(&[]).as_object().unwrap().clone();
    nested.insert(
        "aggs".to_string(),
        json!({"sub": {"terms": {"field": "@timestamp"}}}),
    );
    parse_bad.push((
        aggs_one("2", Value::Object(nested)),
        "multiple or nested aggregations",
    ));
    // Non-timestamp and missing/malformed field.
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("field", json!(""))])),
        "must not be empty",
    ));
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("field", json!(5))])),
        "needs a string [field]",
    ));
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("field", Value::Null)])),
        "needs a string [field]",
    ));
    // Formats: only epoch_millis.
    parse_bad.push((
        aggs_one(
            "2",
            date_histogram_spec(&[("format", json!("strict_date_optional_time"))]),
        ),
        "strict_date_optional_time",
    ));
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("format", Value::Null)])),
        "[epoch_millis]",
    ));
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("format", json!(5))])),
        "[epoch_millis]",
    ));
    // Calendar keys and calendar interval units.
    parse_bad.push((
        aggs_one(
            "2",
            date_histogram_spec(&[("calendar_interval", json!("1m"))]),
        ),
        "calendar intervals are not supported",
    ));
    parse_bad.push((
        aggs_one(
            "2",
            date_histogram_spec(&[("fixed_interval", json!("60s"))]),
        ),
        "does not support [fixed_interval]",
    ));
    for interval in [
        "1w", "1M", "week", "month", "quarter", "year", "1month", "1quarter", "1year", "2y",
    ] {
        parse_bad.push((
            aggs_one("2", date_histogram_spec(&[("interval", json!(interval))])),
            "calendar",
        ));
    }
    // Sub-millisecond units are rejected by name: timestamps are millisecond precision.
    for interval in [
        "100us",
        "1ns",
        "3micros",
        "4nanos",
        "1microseconds",
        "2nanoseconds",
    ] {
        parse_bad.push((
            aggs_one("2", date_histogram_spec(&[("interval", json!(interval))])),
            "sub-millisecond",
        ));
    }
    // Long-form millisecond spellings are rejected in favor of the `ms` suffix.
    for interval in ["2millis", "3milliseconds"] {
        parse_bad.push((
            aggs_one("2", date_histogram_spec(&[("interval", json!(interval))])),
            "use the [ms] suffix",
        ));
    }
    // Malformed, bare-unit, zero and unsupported-suffix intervals.
    for interval in [
        "ms", "us", "1", "-1s", "-500ms", "1x", "s", "abc", "60 s", "1m2", "1.5s", "1.5ms", "+5s",
        "", "500MS",
    ] {
        parse_bad.push((
            aggs_one("2", date_histogram_spec(&[("interval", json!(interval))])),
            "[date_histogram] interval",
        ));
    }
    for interval in ["0s", "0ms", "000ms"] {
        parse_bad.push((
            aggs_one("2", date_histogram_spec(&[("interval", json!(interval))])),
            "must be positive",
        ));
    }
    // Overflowing millisecond and second intervals are rejected at parse time.
    for interval in [
        "9223372036854775808ms",
        "18446744073709551615ms",
        "999999999999999999999ms",
        "9223372036854775808s",
        "18446744073709551615s",
    ] {
        parse_bad.push((
            aggs_one("2", date_histogram_spec(&[("interval", json!(interval))])),
            "too large",
        ));
    }
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("interval", Value::Null)])),
        "needs a string [interval]",
    ));
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("interval", json!(60))])),
        "needs a string [interval]",
    ));
    // min_doc_count shape.
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("min_doc_count", json!(1.5))])),
        "min_doc_count",
    ));
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("min_doc_count", json!("1"))])),
        "min_doc_count",
    ));
    // extended_bounds shape and storage bound.
    parse_bad.push((
        aggs_one(
            "2",
            date_histogram_spec(&[("extended_bounds", json!({"min": TS_BASE_MS}))]),
        ),
        "needs both integer [min] and [max]",
    ));
    parse_bad.push((
        aggs_one(
            "2",
            date_histogram_spec(&[(
                "extended_bounds",
                json!({"min": "2026-12-20", "max": TS_BASE_MS + 179_999}),
            )]),
        ),
        "must be an integer epoch-millisecond value",
    ));
    parse_bad.push((
        aggs_one(
            "2",
            date_histogram_spec(&[("extended_bounds", json!({"min": 0, "max": 0, "x": 1}))]),
        ),
        "does not support [x]",
    ));
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("extended_bounds", json!([]))])),
        "extended_bounds",
    ));
    // Unknown keys and duplicate aggs/aggregations keys.
    parse_bad.push((
        aggs_one("2", date_histogram_spec(&[("time_zone", json!("UTC"))])),
        "does not support [time_zone]",
    ));
    let mut dup = aggs_one("2", date_histogram_spec(&[]));
    dup["aggregations"] = dup["aggs"].clone();
    parse_bad.push((dup, "duplicates the request's aggregation"));
    for (body, needle) in parse_bad {
        let e = parse_err(body.clone());
        assert_eq!(e.status, 400, "{body}: {e}");
        assert_eq!(e.kind, "parsing_exception", "{body}: {e}");
        assert!(
            e.reason.contains(needle),
            "{body}: expected {needle:?} in {e}"
        );
        assert!(!e.reason.contains("#25"), "{body}: {e}");
    }

    // Parseable but out-of-range values are illegal arguments.
    let illegal = [
        (
            aggs_one("2", date_histogram_spec(&[("min_doc_count", json!(-1))])),
            "min_doc_count",
        ),
        (
            aggs_one(
                "2",
                date_histogram_spec(&[(
                    "extended_bounds",
                    json!({"min": 9_223_372_036_855i64, "max": 9_223_372_036_855i64}),
                )]),
            ),
            "out of range",
        ),
        (
            aggs_one(
                "2",
                date_histogram_spec(&[(
                    "extended_bounds",
                    json!({"min": u64::MAX, "max": u64::MAX}),
                )]),
            ),
            "out of range",
        ),
        (
            aggs_one(
                "2",
                date_histogram_spec(&[(
                    "extended_bounds",
                    json!({"min": TS_BASE_MS + 10, "max": TS_BASE_MS}),
                )]),
            ),
            "must not exceed",
        ),
    ];
    for (body, needle) in illegal {
        let e = parse_err(body.clone());
        assert_eq!(e.status, 400, "{body}: {e}");
        assert_eq!(e.kind, "illegal_argument_exception", "{body}: {e}");
        assert!(
            e.reason.contains(needle),
            "{body}: expected {needle:?} in {e}"
        );
    }

    // Translation/resolution rejections before any store read on a contracted index: a
    // non-timestamp field and a histogram with no finite bounds.
    let ts = checkout_fixture().await;
    let r = open_ts(&ts).await;
    let before = counts_ts(&ts);
    let translation_bad = [
        (
            aggs_one("2", date_histogram_spec(&[("field", json!("other"))])),
            400,
            "parsing_exception",
            "other",
        ),
        (
            aggs_one(
                "2",
                date_histogram_spec(&[("extended_bounds", Value::Null)]),
            ),
            400,
            "parsing_exception",
            "extended_bounds",
        ),
        (
            {
                let mut body = aggs_one(
                    "2",
                    date_histogram_spec(&[("extended_bounds", Value::Null)]),
                );
                body["query"] = json!({"range": {"@timestamp": {"gte": TS_BASE_MS}}});
                body
            },
            400,
            "parsing_exception",
            "lower and upper",
        ),
    ];
    for (body, status, kind, needle) in translation_bad {
        let parsed = req(body.clone());
        let e = r.search_dsl(&parsed).await.unwrap_err();
        assert_eq!(e.status, status, "{body}: {e}");
        assert_eq!(e.kind, kind, "{body}: {e}");
        assert!(
            e.reason.contains(needle),
            "{body}: expected {needle:?} in {e}"
        );
        assert!(
            e.reason.contains(TS_FIELD),
            "{body}: expected {TS_FIELD} in {e}"
        );
    }
    assert_eq!(
        counts_ts(&ts).since(&before).total_requests(),
        0,
        "aggregation errors read storage"
    );

    // An uncontracted index rejects every aggregation by name before any read.
    let plain = Fixture::build(&[20, 10], None).await;
    let pr = open(&plain).await;
    let before = counts(&plain);
    let body = aggs_one("2", date_histogram_spec(&[]));
    let parsed = req(body);
    let e = pr.search_dsl(&parsed).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "parsing_exception", "{e}");
    assert!(e.reason.contains("timestamp contract"), "{e}");
    assert!(e.reason.contains("spock.timestamp-field"), "{e}");
    assert!(e.reason.contains(TS_FIELD), "{e}");
    assert_eq!(
        counts(&plain).since(&before).total_requests(),
        0,
        "uncontracted aggregation errors read storage"
    );
}

async fn open_ts(f: &TsFixture) -> Reader {
    Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap()
}

fn counts_ts(f: &TsFixture) -> Counts {
    f.index.store().counters().snapshot()
}

/// Range bounds on the timestamp contract, including the exact #26 window and its neighbors.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_range_bounds_cover_the_window_and_its_neighbors() {
    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let range = |spec: Value, sort: Option<&str>| {
        let mut body = json!({
            "query": {"range": {"@timestamp": spec}},
            "size": 100,
        });
        if let Some(order) = sort {
            body["sort"] = json!([{"@timestamp": {"order": order}}]);
        }
        body
    };
    // The #26 window: 1797768000000–1797768179999, exact bounds included.
    for spec in [
        json!({"format": "epoch_millis", "gte": TS_BASE_MS, "lte": TS_BASE_MS + 179_999}),
        json!({"gte": TS_BASE_MS, "lte": TS_BASE_MS + 179_999}),
        json!({"format": "epoch_millis", "gt": TS_BASE_MS - 1, "lt": TS_BASE_MS + 180_000}),
    ] {
        let got = run(&r, range(spec.clone(), Some("asc"))).await;
        let got_ids = ids(&got);
        // Timestamp ascending: at-start, retry, other-service, success, at-end.
        let expected = ["at-start", "retry", "other-service", "success", "at-end"];
        assert_eq!(got_ids, expected, "range {spec}");
        let vals: Vec<i64> = got
            .hits
            .hits
            .iter()
            .map(|h| h.sort.clone().unwrap()[0].unwrap())
            .collect();
        assert!(vals.windows(2).all(|w| w[0] <= w[1]), "{vals:?}");
    }
    // Open/closed and neighbor boundaries.
    let one = |spec: Value| {
        let range = range(spec, Some("asc"));
        let r = &r;
        async move { ids(&run(r, range).await) }
    };
    assert_eq!(
        one(json!({"gte": TS_BASE_MS, "lte": TS_BASE_MS})).await,
        ["at-start"]
    );
    assert_eq!(one(json!({"gt": TS_BASE_MS})).await.len(), 5);
    assert!(
        !one(json!({"gt": TS_BASE_MS}))
            .await
            .contains(&"at-start".to_string())
    );
    assert_eq!(
        one(json!({"lte": TS_BASE_MS})).await,
        ["before-window", "at-start"]
    );
    assert_eq!(
        one(json!({"gte": TS_BASE_MS + 179_999})).await,
        ["at-end", "after-window"]
    );
    assert_eq!(
        one(json!({"format": "epoch_millis", "gte": TS_BASE_MS + 180_000})).await,
        ["after-window"]
    );
    assert_eq!(
        one(json!({"format": "epoch_millis", "lte": TS_BASE_MS - 1_000})).await,
        ["before-window"]
    );
    // A boost is accepted on the timestamp range too.
    let boosted = run(
        &r,
        json!({"query": {"range": {"@timestamp": {"gte": TS_BASE_MS, "lte": TS_BASE_MS}, "boost": 2.0}}}),
    )
    .await;
    assert_eq!(ids(&boosted), ["at-start"]);
}

/// Equal timestamps tie deterministically: sort value, then ascending DocAddress (segment
/// ordinal, then segment-local doc id), regardless of asc or desc.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_sort_ties_follow_doc_address_ascending() {
    const T: i64 = TS_BASE_MS + 5_000;
    let mk = |id: &str, ts: i64| checkout_doc(id, ts, "checkout", "timeout tie");
    // Two equal timestamps in each of two segments, plus low/high witnesses.
    let seg0 = vec![
        mk("a-dup1", T),
        mk("a-dup0", T),
        mk("a-low", TS_BASE_MS - 10),
    ];
    let seg1 = vec![
        mk("b-dup1", T),
        mk("b-dup0", T),
        mk("b-high", TS_BASE_MS + 90_000),
    ];
    let f = TsFixture::build_segments(vec![seg0, seg1], &[]).await;
    let r = open_ts(&f).await;

    // Expected tie order in searcher segment order, which the view sorts by segment URL.
    let mut ordered_segs: Vec<&common::Seg> = f.segs.iter().collect();
    ordered_segs.sort_by(|a, b| a.file.file_path().cmp(b.file.file_path()));
    let mut expected_ties = vec![];
    for seg in &ordered_segs {
        let mut docs: Vec<&Doc> = seg.docs.iter().filter(|d| d.timestamp == Some(T)).collect();
        docs.sort_by_key(|d| seg.doc_ids[&d.id]);
        expected_ties.extend(docs.into_iter().map(|d| d.id.clone()));
    }
    assert_eq!(expected_ties.len(), 4);

    for order in ["asc", "desc"] {
        let body = json!({
            "query": {"match_all": {}},
            "sort": [{"@timestamp": {"order": order}}],
            "size": 100,
        });
        let resp = run(&r, body.clone()).await;
        let tie_ids: Vec<String> = resp
            .hits
            .hits
            .iter()
            .filter(|h| h.sort == Some(vec![Some(T)]))
            .map(|h| h.id.clone())
            .collect();
        assert_eq!(tie_ids, expected_ties, "order {order}");
        let values: Vec<i64> = resp
            .hits
            .hits
            .iter()
            .map(|h| h.sort.clone().unwrap()[0].unwrap())
            .collect();
        let expected_values = if order == "asc" {
            vec![TS_BASE_MS - 10, T, T, T, T, TS_BASE_MS + 90_000]
        } else {
            vec![TS_BASE_MS + 90_000, T, T, T, T, TS_BASE_MS - 10]
        };
        assert_eq!(values, expected_values, "order {order}");
        // Deterministic per pinned snapshot on a repeat.
        let again = run(&r, body).await;
        assert_eq!(again.hits, resp.hits, "order {order} repeat");
    }
}

/// `query_string` composes with the rest of the DSL and matches the native parser, including
/// inside a bool filter and with query-time synonyms.
#[tokio::test(flavor = "multi_thread")]
async fn query_string_matches_native_inside_filter_and_with_synonyms() {
    let f = Fixture::build(&[250, 150], Some(19)).await;
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    let cases = [
        (
            "body:checkout AND title:checkout",
            "body:checkout AND title:checkout",
        ),
        ("w3 OR w7", "w3 OR w7"),
        ("-w9 w3", "-w9 w3"),
        (
            "title:(w1 OR w2) AND body:w3",
            "title:(w1 OR w2) AND body:w3",
        ),
        ("body:\"w1 w2\"", "body:\"w1 w2\""),
        ("body:\"w1 w2\"~1", "body:\"w1 w2\"~1"),
        ("body:\"w1 w\"*", "body:\"w1 w\"*"),
        ("body:w3^2", "body:w3^2"),
        ("body:IN [w1 w2]", "body:IN [w1 w2]"),
        ("title:IN [w1 w2*]", "title:IN [w1 w2*]"),
        ("title:[w* TO w9]", "title:[w* TO w9]"),
        ("body:[w1 TO w5]", "body:[w1 TO w5]"),
    ];
    for (q, native) in cases {
        let dsl = json!({"query_string": {"query": q, "analyze_wildcard": true}});
        check_cold_dsl(&f, &reference, &dsl, Some(native), None, 10, q).await;
    }
    // Composed inside bool.filter as Grafana sends it.
    let dsl = json!({"bool": {
        "filter": [
            {"query_string": {"query": "title:checkout AND body:timeout", "analyze_wildcard": true}}
        ]
    }});
    let native = "title:checkout AND body:timeout";
    check_cold_dsl(
        &f,
        &reference,
        &dsl,
        Some(native),
        None,
        10,
        "filter query_string",
    )
    .await;
    // A prefix wildcard without analyze_wildcard: true is rejected explicitly before storage.
    let r = open(&f).await;
    let e = r
        .search_dsl(&req(
            json!({"query": {"query_string": {"query": "body:w1*"}}}),
        ))
        .await
        .unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("analyze_wildcard"), "{e}");

    // Synonyms compose through the same parser: query_string finds the expanded documents
    // and matches the native query exactly.
    use spock::format::analysis::AnalyzerConfig;
    use spock::format::synonyms::SynonymConfig;
    use spock::writer::{Writer, WriterConfig};
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn_fixture = Fixture::build_with(&[2, 2], None, &cfg, |prefix, _| {
        let container = if prefix == "s0" { "api" } else { "worker" };
        let id = |name: &str, body: &str| Doc {
            id: name.to_string(),
            title: String::new(),
            body: body.to_string(),
            url: None,
            fields: BTreeMap::from([("container".to_string(), Attr::Str(container.to_string()))]),
            timestamp: None,
        };
        if prefix == "s0" {
            vec![
                id("s0-rs", "Running-shoes are light"),
                id("s0-red", "red running shoes"),
            ]
        } else {
            vec![
                id("s1-redbig", "red running big shoes"),
                id("s1-sn", "sneakers"),
            ]
        }
    })
    .await;
    let synonyms = SynonymConfig::new().with_rule("sneakers", ["running shoes"]);
    Writer::new(&syn_fixture.index, WriterConfig::default())
        .set_synonyms(&synonyms)
        .await
        .unwrap();
    let syn_reference =
        Reference::with_analyzers(&syn_fixture.all_docs(), &syn_fixture.deleted, &cfg);
    let schema = syn_reference.schema();
    let body_sneakers: Box<dyn Query> = Box::new(DisjunctionMaxQuery::new(vec![
        Box::new(TermQuery::new(
            Term::from_field_text(schema.body, "sneaker"),
            IndexRecordOption::WithFreqs,
        )),
        Box::new(PhraseQuery::new_with_offset(vec![
            (0, Term::from_field_text(schema.body, "run")),
            (1, Term::from_field_text(schema.body, "shoe")),
        ])),
    ]));
    let body_phrase: Box<dyn Query> = Box::new(DisjunctionMaxQuery::new(vec![
        Box::new(PhraseQuery::new_with_offset(vec![
            (0, Term::from_field_text(schema.body, "red")),
            (1, Term::from_field_text(schema.body, "sneaker")),
        ])),
        Box::new(PhraseQuery::new_with_offset(vec![
            (0, Term::from_field_text(schema.body, "red")),
            (1, Term::from_field_text(schema.body, "run")),
            (2, Term::from_field_text(schema.body, "shoe")),
        ])),
    ]));
    check_cold_dsl(
        &syn_fixture,
        &syn_reference,
        &json!({"query_string": {"query": "body:sneakers"}}),
        Some("body:sneakers"),
        Some(body_sneakers.as_ref()),
        10,
        "query_string synonym sneakers",
    )
    .await;
    check_cold_dsl(
        &syn_fixture,
        &syn_reference,
        &json!({"query_string": {"query": "body:\"red sneakers\""}}),
        Some("body:\"red sneakers\""),
        Some(body_phrase.as_ref()),
        10,
        "query_string synonym phrase",
    )
    .await;
    // A conjunction of an expanded term with a plain term matches the native reader.
    let r = open(&syn_fixture).await;
    for q in [
        "body:sneakers AND body:light",
        "body:sneakers OR title:blank",
    ] {
        let got = run(
            &r,
            json!({"query": {"query_string": {"query": q}}, "size": 100}),
        )
        .await;
        let native = r.search(&SearchRequest::new(q, 100)).await.unwrap();
        assert_eq!(got.hits.total.value, native.total, "{q}");
        assert_same_ranking(&scored(&got), &native_scored(&native), 100, q);
    }

    // Bare attribute resolution composes with synonym expansion and bool operators.
    let bare = run(
        &r,
        json!({"query": {"query_string": {
            "analyze_wildcard": true,
            "query": "container:\"api\" AND body:sneakers"
        }}, "size": 100}),
    )
    .await;
    let explicit = run(
        &r,
        json!({"query": {"query_string": {
            "query": "attrs.container:\"api\" AND body:sneakers"
        }}, "size": 100}),
    )
    .await;
    assert_eq!(sorted(ids(&bare)), ["s0-red", "s0-rs"]);
    assert_eq!(sorted(ids(&explicit)), sorted(ids(&bare)));
    assert_eq!(bare.hits.total.value, explicit.hits.total.value);
}

/// Every new unsupported shape is a named 400 (or 501 for a timestamp range without the
/// contract) and makes no store read; the existing unsupported-form test pattern is kept.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_errors_fail_before_any_store_read() {
    // Structural parse errors.
    let parse_bad = [
        json!({"sort": {}}),
        json!({"sort": [{}]}),
        json!({"sort": [{"@timestamp": "desc"}]}),
        json!({"sort": [{"@timestamp": {"order": "sideways"}}]}),
        json!({"sort": [{"@timestamp": {"unmapped_type": 1}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc", "extra": 1}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc"}, "title": {"order": "asc"}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}, {"@timestamp": {"order": "asc", "unmapped_type": "boolean"}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}, {"_doc": {"order": "asc"}}]}),
        json!({"sort": [{"_doc": {"order": "desc"}}, {"_doc": {"order": "desc"}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}, {"_doc": {"order": "desc"}}, {"_doc": {"order": "desc"}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}, {"_doc": {}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc"}}, {"_doc": {"order": "desc"}}]}),
        json!({"sort": [{"@timestamp": {"unmapped_type": "boolean"}}, {"_doc": {"order": "desc"}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc", "unmapped_type": "keyword"}}, {"_doc": {"order": "desc"}}]}),
        json!({"sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}, {"_doc": {"order": "desc", "unmapped_type": "boolean"}}]}),
        json!({"docvalue_fields": "..."}),
        json!({"docvalue_fields": [1]}),
        json!({"fields": {}}),
        json!({"fields": [{"field": "@timestamp"}]}),
        json!({"fields": [{"field": "@timestamp", "format": "epoch_millis"}]}),
        json!({"fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos", "x": 1}]}),
        json!({"query": {"query_string": {"query": "x", "analyze_wildcard": "yes"}}}),
        json!({"query": {"query_string": {"query": "x", "default_field": "title"}}}),
        json!({"query": {"query_string": {"query": "x", "fields": ["title"]}}}),
        json!({"query": {"query_string": {"analyze_wildcard": true}}}),
        json!({"query": {"range": {"@timestamp": {"gte": 1, "format": "date_optional_time"}}}}),
        json!({"query": {"range": {"@timestamp": {"gte": "2026-12-20"}}}}),
        json!({"query": {"range": {"@timestamp": {"gte": "0", "format": "epoch_millis"}}}}),
        json!({"query": {"range": {"title": {"gte": 1}}}}),
    ];
    for body in parse_bad {
        let e = parse_err(body.clone());
        assert_eq!(e.status, 400, "{body}: {e}");
        assert_eq!(e.kind, "parsing_exception", "{body}: {e}");
    }
    for body in [json!({"aggs": {}}), json!({"aggregations": {}})] {
        let e = parse_err(body.clone());
        assert_eq!(e.status, 400, "{body}: {e}");
        assert_eq!(e.kind, "parsing_exception");
        assert!(e.reason.contains("exactly one"), "{e}");
        assert!(!e.reason.contains("#25"), "{e}");
    }

    // Timestamped index: field/contract rejections in translation before reads.
    let ts = checkout_fixture().await;
    let r = open_ts(&ts).await;
    let before = counts_ts(&ts);
    let translation_bad: Vec<(Value, u16, &str, &str)> = vec![
        (
            json!({"sort": [{"title": {"order": "desc"}}]}),
            400,
            "parsing_exception",
            "title",
        ),
        (
            json!({"sort": [{"_doc": {"order": "desc"}}]}),
            400,
            "parsing_exception",
            "_doc",
        ),
        (
            json!({"docvalue_fields": ["title"]}),
            400,
            "parsing_exception",
            "title",
        ),
        (
            json!({"fields": [{"field": "title", "format": "strict_date_optional_time_nanos"}]}),
            400,
            "parsing_exception",
            "title",
        ),
        (
            json!({"query": {"range": {"nope": {"gte": 1}}}}),
            400,
            "parsing_exception",
            "nope",
        ),
        (
            json!({"query": {"query_string": {"query": "title:check*"}}}),
            400,
            "illegal_argument_exception",
            "wildcard",
        ),
        (
            json!({"query": {"bool": {"filter": [{"query_string": {"query": "body:time*"}}]}}}),
            400,
            "illegal_argument_exception",
            "wildcard",
        ),
    ];
    for (body, status, kind, needle) in translation_bad {
        let parsed = req(body.clone());
        let e = r.search_dsl(&parsed).await.unwrap_err();
        assert_eq!(e.status, status, "{body}: {e}");
        assert_eq!(e.kind, kind, "{body}: {e}");
        assert!(e.reason.contains(needle), "{body}: {e}");
        assert!(
            e.reason.contains(TS_FIELD) || needle == "wildcard",
            "{body}: {e}"
        );
    }
    let after = counts_ts(&ts).since(&before);
    assert_eq!(
        after.total_requests(),
        0,
        "timestamp errors read storage: {}",
        describe_counts(&after)
    );

    // Uncontracted index: all three request keys are rejected outright, and a timestamp
    // range keeps the unsupported-range error extended with the contract.
    let plain = Fixture::build(&[20, 10], None).await;
    let pr = open(&plain).await;
    let before = counts(&plain);
    for (body, needle) in [
        (
            json!({"query": {"range": {"@timestamp": {"gte": 1}}}}),
            "timestamp contract",
        ),
        (
            json!({"sort": [{"@timestamp": {"order": "desc"}}]}),
            "timestamp contract",
        ),
        (json!({"sort": []}), "timestamp contract"),
        (
            json!({"docvalue_fields": ["@timestamp"]}),
            "timestamp contract",
        ),
        (
            json!({"fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}]}),
            "timestamp contract",
        ),
        (
            aggs_one("2", date_histogram_spec(&[])),
            "timestamp contract",
        ),
    ] {
        let parsed = req(body.clone());
        let e = pr.search_dsl(&parsed).await.unwrap_err();
        let want_status = if body.to_string().contains("range") {
            501
        } else {
            400
        };
        assert_eq!(e.status, want_status, "{body}: {e}");
        assert!(e.reason.contains(needle), "{body}: {e}");
        assert!(
            e.reason.contains(TS_FIELD) || e.reason.contains("spock.timestamp-field"),
            "{body}: {e}"
        );
    }
    let after = counts(&plain).since(&before);
    assert_eq!(
        after.total_requests(),
        0,
        "uncontracted errors read storage: {}",
        describe_counts(&after)
    );
}

/// A document without a timestamp sorts last in both directions and carries `sort: [null]`.
/// This pins Tantivy's behavior empirically (`Order::Asc` and `Order::Desc` both put `None`
/// after every `Some`, matching OpenSearch's default `missing: _last`).
#[tokio::test(flavor = "multi_thread")]
async fn sort_places_missing_timestamps_last_with_null_sort_value() {
    let mut missing = checkout_doc("no-ts", 0, "checkout", "timeout missing timestamp");
    missing.timestamp = None;
    let f = TsFixture::build_segments(
        vec![vec![
            checkout_doc("early", TS_BASE_MS + 1_000, "checkout", "timeout early"),
            missing,
            checkout_doc("late", TS_BASE_MS + 2_000, "checkout", "timeout late"),
        ]],
        &[],
    )
    .await;
    let r = open_ts(&f).await;
    for (order, expected) in [
        ("asc", ["early", "late", "no-ts"]),
        ("desc", ["late", "early", "no-ts"]),
    ] {
        let resp = run(
            &r,
            json!({
                "query": {"match_all": {}},
                "sort": [{"@timestamp": {"order": order}}],
                "docvalue_fields": ["@timestamp"],
                "size": 10,
            }),
        )
        .await;
        assert_eq!(ids(&resp), expected, "order {order}");
        let missing_hit = resp.hits.hits.last().unwrap();
        assert_eq!(missing_hit.id, "no-ts");
        assert_eq!(missing_hit.sort, Some(vec![None]), "order {order}");
        let v = serde_json::to_value(&resp).unwrap();
        assert_eq!(v["hits"]["hits"][2]["sort"], json!([null]), "order {order}");
        assert!(
            missing_hit
                .source
                .as_ref()
                .unwrap()
                .get("@timestamp")
                .is_none()
        );
        assert_eq!(
            missing_hit.fields.as_ref().unwrap().get("@timestamp"),
            None,
            "order {order}"
        );
    }
}

// ---------------------------------------------------------------------------------------
// OpenSearch query_string bare-field resolution (issue #34)

fn grafana_fixture_file(name: &str) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/grafana")
        .join(name);
    let bytes = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_json::from_slice(&bytes).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn fixture_request_body(name: &str) -> Value {
    grafana_fixture_file(name)["exchanges"][0]["request"]["body"]["ndjson"][1].clone()
}

fn fixture_response(name: &str) -> Value {
    grafana_fixture_file(name)["exchanges"][0]["response"]["body"]["responses"][0].clone()
}

/// The seven-event attribute corpus from `engg/grafana/stack/seed/attribute-seed.ndjson`,
/// with the seed's `id` and `container` keys as attributes and the configured timestamp.
fn attribute_doc(id: &str, ts: i64, title: &str, body: &str, container: &str) -> Doc {
    Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::from([
            ("id".to_string(), Attr::Str(id.to_string())),
            ("container".to_string(), Attr::Str(container.to_string())),
        ]),
        timestamp: Some(ts),
    }
}

fn attribute_docs() -> Vec<Doc> {
    vec![
        attribute_doc(
            "before-window",
            1_797_767_999_000,
            "checkout",
            "attribute row before the window",
            "worker",
        ),
        attribute_doc(
            "at-start",
            1_797_768_000_000,
            "checkout",
            "attribute row starting in the worker",
            "worker",
        ),
        attribute_doc(
            "retry",
            1_797_768_042_000,
            "checkout",
            "attribute row retrying in the worker",
            "worker",
        ),
        attribute_doc(
            "other-service",
            1_797_768_065_000,
            "payments",
            "attribute row from the database container",
            "db",
        ),
        attribute_doc(
            "success",
            1_797_768_105_000,
            "checkout",
            "attribute row order completed in the worker",
            "worker",
        ),
        attribute_doc(
            "at-end",
            1_797_768_179_999,
            "checkout",
            "attribute row written by the api container",
            "api",
        ),
        attribute_doc(
            "after-window",
            1_797_768_180_000,
            "checkout",
            "attribute row after the window",
            "worker",
        ),
    ]
}

async fn attribute_fixture() -> TsFixture {
    let mut it = attribute_docs().into_iter();
    let segs = vec![
        it.by_ref().take(3).collect(),
        it.by_ref().take(2).collect(),
        it.collect(),
    ];
    TsFixture::build_segments(segs, &[]).await
}

fn without_took(mut v: Value) -> Value {
    v.as_object_mut().unwrap().remove("took");
    v
}

fn without_took_and_status(mut v: Value) -> Value {
    let obj = v.as_object_mut().unwrap();
    obj.remove("took");
    obj.remove("status");
    v
}

fn raw_sort_ties_doc(id: &str, ts: i64, body: &str) -> Doc {
    Doc {
        id: id.to_string(),
        title: "checkout".to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::from([("id".to_string(), Attr::Str(id.to_string()))]),
        timestamp: Some(ts),
    }
}

/// The eight-document `raw-sort-ties` corpus from
/// `engg/grafana/stack/seed/raw-sort-ties-seed.ndjson`, in seed order.
fn raw_sort_ties_docs() -> Vec<Doc> {
    vec![
        raw_sort_ties_doc(
            "at-start",
            1_797_768_000_000,
            "sort tie row at the start of the window",
        ),
        raw_sort_ties_doc(
            "tie-first",
            1_797_768_060_000,
            "sort tie row inserted first in the tie group",
        ),
        raw_sort_ties_doc(
            "unique-mid",
            1_797_768_090_000,
            "sort tie row with a unique middle timestamp",
        ),
        raw_sort_ties_doc(
            "tie-second",
            1_797_768_060_000,
            "sort tie row inserted second in the tie group",
        ),
        raw_sort_ties_doc(
            "pair-alpha",
            1_797_768_120_000,
            "sort tie row inserted first in the pair group",
        ),
        raw_sort_ties_doc(
            "tie-third",
            1_797_768_060_000,
            "sort tie row inserted third in the tie group",
        ),
        raw_sort_ties_doc(
            "pair-beta",
            1_797_768_120_000,
            "sort tie row inserted second in the pair group",
        ),
        raw_sort_ties_doc(
            "at-end",
            1_797_768_179_999,
            "sort tie row at the end of the window",
        ),
    ]
}

fn sort_doc_key(
    lhs: &(String, Option<i64>, u64),
    rhs: &(String, Option<i64>, u64),
    asc: bool,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let by_timestamp = match (lhs.1, rhs.1) {
        (Some(a), Some(b)) => {
            if asc {
                a.cmp(&b)
            } else {
                b.cmp(&a)
            }
        }
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    };
    let by_doc = if asc {
        lhs.2.cmp(&rhs.2)
    } else {
        rhs.2.cmp(&lhs.2)
    };
    by_timestamp.then(by_doc)
}

/// Live docs' expected `(id, timestamp, composite _doc ordinal)` in view segment-URL order,
/// with each segment's base the sum of preceding segments' `max_doc` (their indexed doc count,
/// including deleted docs).
fn expected_timestamp_doc_entries(f: &TsFixture, asc: bool) -> Vec<(String, Option<i64>, u64)> {
    let mut ordered: Vec<&common::Seg> = f.segs.iter().collect();
    ordered.sort_by(|a, b| a.file.file_path().cmp(b.file.file_path()));
    let mut entries = vec![];
    let mut base = 0u64;
    for seg in &ordered {
        for doc in &seg.docs {
            let ordinal = base + u64::from(seg.doc_ids[&doc.id]);
            if !f.deleted.contains(&doc.id) {
                entries.push((doc.id.clone(), doc.timestamp, ordinal));
            }
        }
        base += seg.docs.len() as u64;
    }
    entries.sort_by(|a, b| sort_doc_key(a, b, asc));
    entries
}

fn doc_timestamp_doc(id: &str, ts: Option<i64>) -> Doc {
    Doc {
        id: id.to_string(),
        title: "checkout".to_string(),
        body: format!("timestamp-named-doc row {id}"),
        url: None,
        fields: BTreeMap::from([("id".to_string(), Attr::Str(id.to_string()))]),
        timestamp: ts,
    }
}

/// A fixture whose configured timestamp field is named `_doc`, created and persisted through
/// the normal timestamp-contract creation path.
async fn doc_timestamp_fixture(segments: Vec<Vec<Doc>>) -> TsFixture {
    let dir = TempDir::new().unwrap();
    let root = spock::catalog::Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    let analyzers = spock::format::analysis::AnalyzerConfig::legacy();
    let timestamp = spock::format::schema::TimestampConfig::new("_doc");
    spock::writer::Writer::create_index_with_timestamp(
        &index,
        &analyzers,
        &Default::default(),
        &timestamp,
    )
    .await
    .unwrap();
    let catalog = spock::catalog::SpockCatalog::new(root.clone());
    let mut segs = vec![];
    let mut snapshots = vec![];
    for (n, docs) in segments.into_iter().enumerate() {
        let seg = common::write_segment_with_timestamp(&index, docs, &analyzers, &timestamp).await;
        let table = SnapshotBuilder::new(&catalog, &index)
            .await
            .unwrap()
            .append(vec![seg.file.clone()], &batch(n as u64 + 1))
            .await
            .unwrap();
        snapshots.push(table.metadata().current_snapshot().unwrap().snapshot_id());
        segs.push(seg);
    }
    TsFixture {
        dir,
        catalog,
        index,
        segs,
        deleted: Default::default(),
        snapshots,
        analyzers,
        timestamp,
    }
}

/// A timestamp contract may name `_doc`: the single-field sort path then accepts
/// `[{"_doc": ...}]` as the ordinary timestamp sort with `[epoch_ms]` arrays, ascending
/// DocAddress ties and missing timestamps last in both directions.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_field_named_doc_keeps_single_field_sort() {
    const TIE: i64 = TS_BASE_MS + 5_000;
    const EARLY: i64 = TS_BASE_MS - 1_000;
    const LATE: i64 = TS_BASE_MS + 10_000;
    let docs = vec![
        doc_timestamp_doc("tie-b", Some(TIE)),
        doc_timestamp_doc("early", Some(EARLY)),
        doc_timestamp_doc("missing", None),
        doc_timestamp_doc("late", Some(LATE)),
        doc_timestamp_doc("tie-a", Some(TIE)),
    ];
    let f = doc_timestamp_fixture(vec![docs]).await;
    assert_eq!(f.timestamp.field(), Some("_doc"));
    let r = open_ts(&f).await;

    // Single-field ties break by ascending DocAddress regardless of direction.
    let seg = &f.segs[0];
    let mut ties: Vec<(&String, u32)> = seg
        .doc_ids
        .iter()
        .filter(|(id, _)| id.starts_with("tie-"))
        .map(|(id, doc)| (id, *doc))
        .collect();
    ties.sort_by_key(|(_, doc)| *doc);
    let tie_ids: Vec<&str> = ties.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(tie_ids.len(), 2);
    let asc_expected = vec!["early", tie_ids[0], tie_ids[1], "late", "missing"];
    let desc_expected = vec!["late", tie_ids[0], tie_ids[1], "early", "missing"];
    let asc_ms = vec![Some(EARLY), Some(TIE), Some(TIE), Some(LATE), None];
    let desc_ms = vec![Some(LATE), Some(TIE), Some(TIE), Some(EARLY), None];

    for (order, expected, ms) in [
        ("asc", asc_expected, asc_ms),
        ("desc", desc_expected, desc_ms),
    ] {
        let body = json!({
            "query": {"match_all": {}},
            "sort": [{"_doc": {"order": order}}],
            "size": 10,
        });
        let parsed = Request::parse(&body).unwrap();
        let http = HttpSearchRequest::parse(&body).unwrap();
        assert_eq!(parsed.sort.as_ref().unwrap().len(), 1);
        assert_eq!(parsed.sort.as_ref().unwrap()[0].field, "_doc");
        assert_eq!(http.request().sort, parsed.sort);

        let resp = r.search_dsl(&parsed).await.unwrap();
        assert_eq!(ids(&resp), expected, "order {order}");
        let actual_ms: Vec<Option<i64>> = resp
            .hits
            .hits
            .iter()
            .map(|h| h.sort.clone().unwrap()[0])
            .collect();
        assert_eq!(actual_ms, ms, "order {order}");
        assert!(
            resp.hits
                .hits
                .iter()
                .all(|h| h.sort.as_ref().unwrap().len() == 1),
            "order {order}: single-field array shape"
        );
        assert!(
            resp.hits.hits.iter().all(|h| h.score.is_none()),
            "order {order}: sorted hits have no score"
        );
        let wire = serde_json::to_value(&resp).unwrap();
        for (hit, want) in wire["hits"]["hits"].as_array().unwrap().iter().zip(&ms) {
            let want_json = match want {
                Some(v) => json!([v]),
                None => json!([null]),
            };
            assert_eq!(hit["sort"], want_json, "order {order}");
        }

        // The HTTP request route accepts and executes the same single-field sort.
        let view = r.view();
        let (http_resp, _) = Counters::scope(search_http_response(
            "idx",
            view.searcher(),
            view.timestamp(),
            &http,
        ))
        .await;
        let http_resp = http_resp.unwrap();
        assert_eq!(ids(http_resp.response()), expected, "http order {order}");
        assert_eq!(
            http_resp.to_json()["hits"],
            wire["hits"],
            "http order {order}"
        );
    }

    // A duplicate `_doc` two-entry request names the same field twice and stays rejected;
    // it must not silently change the two-entry sort scope on a `_doc`-named timestamp.
    let duplicate = json!({"sort": [
        {"_doc": {"order": "desc", "unmapped_type": "boolean"}},
        {"_doc": {"order": "desc"}},
    ]});
    for err in [
        Request::parse(&duplicate).unwrap_err(),
        HttpSearchRequest::parse(&duplicate).unwrap_err(),
    ] {
        assert_eq!(err.status, 400, "{err}");
        assert_eq!(err.kind, "parsing_exception", "{err}");
    }

    // A directly constructed Request cannot bypass the same guard before any storage read.
    let direct = Request {
        sort: Some(vec![
            spock::query::opensearch::SortSpec {
                field: "_doc".to_string(),
                order: spock::query::search::SortOrder::Desc,
                unmapped_type: Some("boolean".to_string()),
            },
            spock::query::opensearch::SortSpec {
                field: "_doc".to_string(),
                order: spock::query::search::SortOrder::Desc,
                unmapped_type: None,
            },
        ]),
        ..Request::default()
    };
    let before = counts_ts(&f);
    let e = r.search_dsl(&direct).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "parsing_exception", "{e}");
    let after = counts_ts(&f).since(&before);
    assert_eq!(after.total_requests(), 0, "{}", describe_counts(&after));
}

/// On an ordinary `@timestamp` index, single-field `[{"_doc": ...}]` parses but is rejected
/// by the timestamp-field contract validation before any storage read on both routes.
#[tokio::test(flavor = "multi_thread")]
async fn single_field_doc_sort_on_timestamp_index_rejects_before_reads() {
    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let view = r.view();
    let body = json!({"sort": [{"_doc": {"order": "desc"}}]});
    let parsed = Request::parse(&body).unwrap();
    let http = HttpSearchRequest::parse(&body).unwrap();
    assert_eq!(http.request().sort, parsed.sort);

    let before = counts_ts(&f);
    let e = view.search_dsl(&parsed).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "parsing_exception", "{e}");
    assert!(e.reason.contains("_doc"), "{e}");
    assert!(e.reason.contains(TS_FIELD), "{e}");
    assert!(e.reason.contains("timestamp contract"), "{e}");
    let after = counts_ts(&f).since(&before);
    assert_eq!(after.total_requests(), 0, "{}", describe_counts(&after));

    let before = counts_ts(&f);
    let (res, _) = Counters::scope(search_http_response(
        "attribute-logs",
        view.searcher(),
        view.timestamp(),
        &http,
    ))
    .await;
    let e = res.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "parsing_exception", "{e}");
    assert!(e.reason.contains("_doc"), "{e}");
    assert!(e.reason.contains(TS_FIELD), "{e}");
    let after = counts_ts(&f).since(&before);
    assert_eq!(after.total_requests(), 0, "{}", describe_counts(&after));
}

/// The captured `raw-data-sort` request (`@timestamp desc, _doc desc`) replays exactly on the
/// seven-event attribute corpus: pinned hits, flattened `_source`, RFC3339 `fields` and
/// `[timestamp_ms, _doc]` sort arrays, with a warm repeat reading nothing.
#[tokio::test(flavor = "multi_thread")]
async fn captured_raw_data_sort_matches_fixture_cold_and_warm() {
    let f = TsFixture::build_segments(vec![attribute_docs()], &[]).await;
    let body = fixture_request_body("raw-data-sort.json");
    let request = HttpSearchRequest::parse(&body).unwrap();
    let public = Request::parse(&body).unwrap();
    assert_eq!(public.sort.as_ref().unwrap().len(), 2);
    let expected = fixture_response("raw-data-sort.json");
    let reader = open_ts(&f).await;
    let view = reader.view();

    let (resp, _cold) = Counters::scope(search_http_response(
        "attribute-logs",
        view.searcher(),
        view.timestamp(),
        &request,
    ))
    .await;
    let resp = resp.unwrap();
    let value = resp.to_json();
    assert_eq!(
        without_took(value.clone()),
        without_took_and_status(expected.clone()),
        "raw-data-sort captured response"
    );
    assert_eq!(
        value["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>(),
        ["at-end", "success", "other-service", "retry", "at-start"]
    );
    assert_eq!(
        value["hits"]["hits"][0]["sort"],
        json!([1_797_768_179_999i64, 5])
    );
    assert_eq!(
        value["hits"]["hits"][4]["sort"],
        json!([1_797_768_000_000i64, 1])
    );

    let warmed = counts_ts(&f);
    let (again, warm) = Counters::scope(search_http_response(
        "attribute-logs",
        view.searcher(),
        view.timestamp(),
        &request,
    ))
    .await;
    let again = again.unwrap();
    assert_eq!(without_took(again.to_json()), without_took(value));
    assert_eq!(warm.total_requests(), 0, "warm repeat read: {warm:?}");
    assert_eq!(warm.rounds(), 0);
    assert_eq!(counts_ts(&f), warmed);

    // Paging and size 0 keep the two-entry sort and exact total.
    let mut page_body = body.clone();
    page_body["from"] = json!(1);
    page_body["size"] = json!(2);
    let request = HttpSearchRequest::parse(&page_body).unwrap();
    let page = view.search_dsl(request.request()).await.unwrap();
    assert_eq!(ids(&page), ["success", "other-service"]);
    assert_eq!(page.hits.total.value, 5);
    assert_eq!(
        serde_json::to_value(&page).unwrap()["hits"]["hits"][0]["sort"],
        json!([1_797_768_105_000i64, 4])
    );
    let mut zero_body = body;
    zero_body["size"] = json!(0);
    let zero = run(&reader, zero_body).await;
    assert_eq!(zero.hits.total.value, 5);
    assert!(zero.hits.hits.is_empty());
    assert_eq!(zero.hits.max_score, None);
    assert_eq!(zero.to_count().count, 5);
}

/// The captured equal-timestamp tie fixture replays exactly for desc then asc:
/// hit order, `_source`, `fields`, `[timestamp_ms, _doc]` sort arrays and null scores.
#[tokio::test(flavor = "multi_thread")]
async fn captured_raw_data_sort_ties_match_fixture_desc_and_asc() {
    let f = TsFixture::build_segments(vec![raw_sort_ties_docs()], &[]).await;
    let fixture = grafana_fixture_file("raw-data-sort-ties.json");
    let exchanges = fixture["exchanges"].as_array().unwrap();
    assert_eq!(exchanges.len(), 2);
    for (index, exchange) in exchanges.iter().enumerate() {
        let order = if index == 0 { "desc" } else { "asc" };
        let body = exchange["request"]["body"]["ndjson"][1].clone();
        let request = HttpSearchRequest::parse(&body).unwrap();
        assert!(Request::parse(&body).is_ok());
        let expected = exchange["response"]["body"]["responses"][0].clone();
        let reader = open_ts(&f).await;
        let view = reader.view();
        let (resp, _cold) = Counters::scope(search_http_response(
            "raw-sort-ties",
            view.searcher(),
            view.timestamp(),
            &request,
        ))
        .await;
        let resp = resp.unwrap();
        let value = resp.to_json();
        assert_eq!(
            without_took(value.clone()),
            without_took_and_status(expected),
            "raw-data-sort-ties {order}"
        );
        let hits = value["hits"]["hits"].as_array().unwrap();
        assert_eq!(hits.len(), 8);
        for hit in hits {
            assert!(hit["_score"].is_null(), "{order}: {hit}");
            assert_eq!(hit["sort"].as_array().unwrap().len(), 2);
        }
        let warmed = counts_ts(&f);
        let (again, warm) = Counters::scope(search_http_response(
            "raw-sort-ties",
            view.searcher(),
            view.timestamp(),
            &request,
        ))
        .await;
        assert_eq!(
            without_took(again.unwrap().to_json()),
            without_took(value),
            "{order}: warm repeat"
        );
        assert_eq!(warm.total_requests(), 0, "{order}: {warm:?}");
        assert_eq!(warm.rounds(), 0);
        assert_eq!(counts_ts(&f), warmed);
    }
}

/// Multi-segment equal timestamps break by the requested `_doc` direction over the composite
/// view ordinal, with each segment based on `max_doc` in segment URL order; missing timestamps
/// sort last in both directions with `[null, ordinal]` and follow the same tie direction.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_doc_sort_multi_segment_ties_missing_and_max_doc_bases() {
    const T: i64 = TS_BASE_MS + 5_000;
    let mut missing_a = checkout_doc("a-missing", 0, "checkout", "timeout missing a");
    missing_a.timestamp = None;
    let mut missing_b = checkout_doc("b-missing", 0, "checkout", "timeout missing b");
    missing_b.timestamp = None;
    let seg0 = vec![
        checkout_doc("gone", TS_BASE_MS - 5_000, "checkout", "timeout deleted"),
        checkout_doc("a-low", TS_BASE_MS - 10, "checkout", "timeout low"),
        checkout_doc("a-tie-0", T, "checkout", "timeout tie a0"),
        checkout_doc("a-tie-1", T, "checkout", "timeout tie a1"),
        missing_a,
    ];
    let seg1 = vec![
        checkout_doc("b-tie-0", T, "checkout", "timeout tie b0"),
        checkout_doc("b-tie-1", T, "checkout", "timeout tie b1"),
        checkout_doc("b-high", TS_BASE_MS + 90_000, "checkout", "timeout high"),
        missing_b,
    ];
    let f = TsFixture::build_segments(vec![seg0, seg1], &["gone".to_string()]).await;
    let r = open_ts(&f).await;

    for (order, asc) in [("asc", true), ("desc", false)] {
        let expected = expected_timestamp_doc_entries(&f, asc);
        let body = json!({
            "query": {"match_all": {}},
            "sort": [
                {"@timestamp": {"order": order, "unmapped_type": "boolean"}},
                {"_doc": {"order": order}},
            ],
            "size": 100,
        });
        let resp = run(&r, body).await;
        assert_eq!(resp.hits.total.value as usize, expected.len(), "{order}");
        assert_eq!(resp.hits.max_score, None, "{order}");
        assert_eq!(resp.hits.hits.len(), expected.len(), "{order}");
        for (hit, (id, ts, ordinal)) in resp.hits.hits.iter().zip(&expected) {
            assert_eq!(&hit.id, id, "{order}");
            assert_eq!(hit.score, None, "{order}: {hit:?}");
            assert_eq!(
                hit.sort,
                Some(vec![*ts, Some(i64::try_from(*ordinal).unwrap())]),
                "{order}: {id}"
            );
        }
        assert!(
            expected[0].1.is_some() && expected.last().unwrap().1.is_none(),
            "{order}: present timestamps precede missing ones"
        );
        let missing: Vec<_> = expected.iter().filter(|(_, ts, _)| ts.is_none()).collect();
        assert_eq!(missing.len(), 2, "{order}");
        let missing_ordinals: Vec<u64> = missing.iter().map(|(_, _, ord)| *ord).collect();
        if asc {
            assert!(
                missing_ordinals[0] < missing_ordinals[1],
                "{order}: missing timestamp tie order {missing_ordinals:?}"
            );
        } else {
            assert!(
                missing_ordinals[0] > missing_ordinals[1],
                "{order}: missing timestamp tie order {missing_ordinals:?}"
            );
        }
        let value = serde_json::to_value(&resp).unwrap();
        let hits = value["hits"]["hits"].as_array().unwrap();
        for (hit, (_, ts, ordinal)) in hits.iter().zip(&expected) {
            if ts.is_none() {
                assert!(hit["sort"][0].is_null(), "{order}: {hit}");
                assert_eq!(hit["sort"][1].as_u64(), Some(*ordinal), "{order}: {hit}");
            }
        }
    }
}

/// A tie group larger than the `from + size` window still selects the exact prefix at the
/// collector: pages through a nine-document all-equal-timestamp group match the full order.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_doc_sort_top_k_pages_through_a_large_tie_group() {
    const T: i64 = TS_BASE_MS + 7_000;
    let seg0: Vec<Doc> = (0..5)
        .map(|i| checkout_doc(&format!("g{i}"), T, "checkout", "timeout group"))
        .collect();
    let seg1: Vec<Doc> = (5..9)
        .map(|i| checkout_doc(&format!("g{i}"), T, "checkout", "timeout group"))
        .collect();
    let f = TsFixture::build_segments(vec![seg0, seg1], &[]).await;
    let r = open_ts(&f).await;

    for (order, asc) in [("asc", true), ("desc", false)] {
        let expected = expected_timestamp_doc_entries(&f, asc);
        assert_eq!(expected.len(), 9);
        for (from, size) in [(0usize, 2usize), (2, 3), (1, 4), (5, 4), (8, 5)] {
            let body = json!({
                "query": {"match_all": {}},
                "sort": [
                    {"@timestamp": {"order": order, "unmapped_type": "boolean"}},
                    {"_doc": {"order": order}},
                ],
                "from": from,
                "size": size,
            });
            let resp = run(&r, body).await;
            assert_eq!(resp.hits.total.value, 9, "{order} {from}/{size}");
            let got: Vec<(String, Option<Vec<Option<i64>>>)> = resp
                .hits
                .hits
                .iter()
                .map(|h| (h.id.clone(), h.sort.clone()))
                .collect();
            let want: Vec<(String, Option<Vec<Option<i64>>>)> = expected
                .iter()
                .skip(from)
                .take(size)
                .map(|(id, ts, ordinal)| {
                    (
                        id.clone(),
                        Some(vec![*ts, Some(i64::try_from(*ordinal).unwrap())]),
                    )
                })
                .collect();
            assert_eq!(got, want, "{order} from={from} size={size}");
        }
        let zero = run(
            &r,
            json!({
                "query": {"match_all": {}},
                "sort": [
                    {"@timestamp": {"order": order, "unmapped_type": "boolean"}},
                    {"_doc": {"order": order}},
                ],
                "size": 0,
            }),
        )
        .await;
        assert_eq!(zero.hits.total.value, 9);
        assert!(zero.hits.hits.is_empty());
        assert_eq!(zero.hits.max_score, None);
    }
}

/// Unsupported sort shapes are explicit 400 `parsing_exception`s before any store request,
/// whether rejected while parsing or while resolving against the snapshot's timestamp contract.
#[tokio::test(flavor = "multi_thread")]
async fn raw_data_sort_rejects_unsupported_shapes_before_reads() {
    let f = TsFixture::build_segments(vec![raw_sort_ties_docs()], &[]).await;
    let r = open_ts(&f).await;
    let view = r.view();
    let shapes = [
        json!({"sort": []}),
        json!({"sort": [{"_doc": {"order": "desc"}}]}),
        json!({"sort": [{"_doc": {"order": "desc"}}, {"@timestamp": {"order": "desc"}}]}),
        json!({"sort": [{"title": {"order": "desc"}}, {"_doc": {"order": "desc"}}]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"title": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "asc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "extra": true, "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "keyword"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc", "unmapped_type": "boolean"}},
        ]}),
        json!({"sort": [
            {"@timestamp": {"unmapped_type": "boolean"}},
            {"_doc": {"order": "desc"}},
        ]}),
        json!({"sort": [{"@timestamp": {"order": "sideways"}}]}),
        json!({"sort": [{"@timestamp": {"unmapped_type": 7}}]}),
    ];
    for body in shapes {
        let before = counts_ts(&f);
        let error = match HttpSearchRequest::parse(&body) {
            Ok(request) => {
                search_http_response("raw-sort-ties", view.searcher(), view.timestamp(), &request)
                    .await
                    .unwrap_err()
            }
            Err(e) => e,
        };
        assert_eq!(error.status, 400, "{body}: {error}");
        assert_eq!(error.kind, "parsing_exception", "{body}: {error}");
        let after = counts_ts(&f).since(&before);
        assert_eq!(
            after.total_requests(),
            0,
            "{body} read storage: {}",
            describe_counts(&after)
        );
        assert_eq!(after.rounds(), 0, "{body} took rounds");
    }
}

/// The two-entry Raw Data sort composes with the date histogram collector (including size 0)
/// and the terms aggregation response path without changing their buckets or null scores.
#[tokio::test(flavor = "multi_thread")]
async fn raw_data_sort_composes_with_histogram_and_terms() {
    let f = TsFixture::build_segments(vec![raw_sort_ties_docs()], &[]).await;
    let r = open_ts(&f).await;
    let body = json!({
        "query": {"match_all": {}},
        "size": 3,
        "sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc"}},
        ],
        "aggs": {"1": {"date_histogram": {
            "field": "@timestamp",
            "interval": "1m",
            "min_doc_count": 0,
            "extended_bounds": {
                "min": TS_BASE_MS,
                "max": TS_BASE_MS + 179_999,
            },
            "format": "epoch_millis",
        }}},
    });
    let resp = run(&r, body.clone()).await;
    assert_eq!(ids(&resp), ["at-end", "pair-beta", "pair-alpha"]);
    assert_eq!(resp.hits.max_score, None);
    assert!(resp.hits.hits.iter().all(|h| h.score.is_none()));
    assert_eq!(
        resp.hits.hits[0].sort,
        Some(vec![Some(1_797_768_179_999), Some(7)])
    );
    let agg = &resp.aggregations.as_ref().unwrap()["1"];
    let counts: Vec<u64> = agg.buckets.iter().map(|b| b.doc_count).collect();
    assert_eq!(counts, [1, 4, 3]);
    assert_eq!(resp.hits.total.value, 8);

    let mut zero_body = body;
    zero_body["size"] = json!(0);
    let zero = run(&r, zero_body).await;
    assert_eq!(zero.hits.total.value, 8);
    assert!(zero.hits.hits.is_empty());
    assert_eq!(zero.hits.max_score, None);
    assert_eq!(
        zero.aggregations.as_ref().unwrap()["1"]
            .buckets
            .iter()
            .map(|b| b.doc_count)
            .collect::<Vec<_>>(),
        [1, 4, 3]
    );

    let attr = TsFixture::build_segments(vec![attribute_docs()], &[]).await;
    let attr_reader = open_ts(&attr).await;
    let terms_body = json!({
        "query": {"bool": {"filter": [{"range": {
            "@timestamp": {
                "format": "epoch_millis",
                "gte": TS_BASE_MS,
                "lte": TS_BASE_MS + 179_999,
            }
        }}]}},
        "size": 3,
        "sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "desc"}},
        ],
        "aggs": {"3": {"terms": {
            "field": "container",
            "size": 10,
            "order": {"_key": "desc"},
            "min_doc_count": 1,
        }}},
    });
    let terms = terms_search(&attr_reader, &terms_body).await.to_json();
    assert_eq!(terms["hits"]["hits"].as_array().unwrap().len(), 3);
    assert_eq!(
        terms["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_id"].as_str().unwrap().to_string())
            .collect::<Vec<_>>(),
        ["at-end", "success", "other-service"]
    );
    assert_eq!(
        terms["hits"]["hits"][0]["sort"],
        json!([1_797_768_179_999i64, 5])
    );
    assert_eq!(
        terms["aggregations"]["3"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| (b["key"].as_str().unwrap(), b["doc_count"].as_u64().unwrap()))
            .collect::<Vec<_>>(),
        [("worker", 3), ("db", 1), ("api", 1)]
    );
}

/// The captured Filter for value requests (`container:"api"` and built-in
/// `title:"checkout"`) are replayed in full, including the captured 500ms `date_histogram`,
/// and match the attribute corpus with pinned hits, exact 360-bucket aggregations and
/// flattened `_source` on cold and warm views, without adding a read to the sync collect
/// step.
#[tokio::test(flavor = "multi_thread")]
async fn captured_filter_for_value_matches_attribute_corpus() {
    let f = attribute_fixture().await;
    for name in ["filter-for-value.json", "filter-for-value-title.json"] {
        let body = fixture_request_body(name);
        let request = Request::parse(&body).unwrap();
        let agg = request.aggs.as_ref().expect("captured request has aggs");
        assert_eq!(agg.field, TS_FIELD, "{name}: aggregation field");
        assert_eq!(agg.interval_ms, 500, "{name}: captured 500ms interval");
        let expected = fixture_response(name);
        let expected_hits = &expected["hits"];
        let expected_aggs = &expected["aggregations"];

        // Cold path: the full captured request (hits and 500ms histogram) on a fresh reader.
        let reader = open_ts(&f).await;
        let (resp, cold) = reader
            .search_dsl_with_counts(&request)
            .await
            .unwrap_or_else(|e| panic!("{name}: search_dsl: {e}"));
        assert!(cold.rounds() <= 3, "{name}: cold rounds: {cold:?}");
        let value = serde_json::to_value(&resp).unwrap();
        let mut want = expected_hits.clone();
        for hit in want["hits"].as_array_mut().unwrap() {
            hit["_index"] = json!("idx");
        }
        assert_eq!(value["hits"], want, "{name}: {value}");
        assert_eq!(
            &value["aggregations"], expected_aggs,
            "{name}: captured aggregations"
        );

        // The captured three-minute window 1797768000000..1797768179999 at 500ms is
        // exactly 360 floor-aligned buckets whose keys and doc counts match the capture;
        // at-end (1797768179999) floors into the last bucket 1797768179500.
        let (start, end) = (1_797_768_000_000i64, 1_797_768_179_999i64);
        let last_key = 1_797_768_179_500i64;
        assert_eq!(start % 500, 0);
        assert_eq!(end.div_euclid(500) * 500, last_key);
        let buckets = &resp.aggregations.as_ref().unwrap()["1"].buckets;
        assert_eq!(buckets.len(), 360, "{name}: bucket count");
        let mut expected_key = start;
        let expected_counts = if name == "filter-for-value.json" {
            vec![(last_key, 1)]
        } else {
            vec![
                (1_797_768_000_000, 1),
                (1_797_768_042_000, 1),
                (1_797_768_105_000, 1),
                (last_key, 1),
            ]
        };
        let captured = expected_aggs["1"]["buckets"].as_array().unwrap();
        assert_eq!(captured.len(), 360, "{name}: captured bucket count");
        let mut nonzero = vec![];
        for (bucket, captured_bucket) in buckets.iter().zip(captured) {
            assert_eq!(bucket.key, expected_key, "{name}: bucket key");
            assert_eq!(
                bucket.key,
                captured_bucket["key"].as_i64().unwrap(),
                "{name}: captured key"
            );
            assert_eq!(
                bucket.key_as_string,
                captured_bucket["key_as_string"].as_str().unwrap(),
                "{name}: captured key_as_string"
            );
            let count = captured_bucket["doc_count"].as_u64().unwrap();
            assert_eq!(bucket.doc_count, count, "{name}: captured doc_count");
            if count > 0 {
                nonzero.push((bucket.key, count));
            }
            expected_key += 500;
        }
        assert_eq!(expected_key - 500, last_key);
        assert_eq!(
            nonzero, expected_counts,
            "{name}: pinned non-empty captured buckets"
        );
        assert_eq!(
            nonzero.last().unwrap().0,
            last_key,
            "{name}: at-end lands in the last bucket"
        );

        if name == "filter-for-value.json" {
            assert_eq!(ids(&resp), ["at-end"]);
            let source = resp.hits.hits[0].source.as_ref().unwrap();
            assert_eq!(
                source,
                &json!({
                    "id": "at-end",
                    "@timestamp": 1_797_768_179_999i64,
                    "title": "checkout",
                    "body": "attribute row written by the api container",
                    "container": "api",
                }),
                "{name}: flattened _source"
            );
            assert!(
                source.get("fields").is_none(),
                "{name}: nested fields leaked"
            );
        }

        // Warm repeat returns the same hits and buckets, read nothing and uses zero rounds.
        let warmed_before = counts_ts(&f);
        let (again, counts) = reader.search_dsl_with_counts(&request).await.unwrap();
        assert_eq!(again.hits, resp.hits, "{name}: warm repeat hits");
        assert_eq!(
            again.aggregations, resp.aggregations,
            "{name}: warm repeat aggregations"
        );
        assert_eq!(
            counts.total_requests(),
            0,
            "{name}: the warm repeat read: {}",
            describe_counts(&counts)
        );
        assert_eq!(counts.rounds(), 0, "{name}: warm repeat rounds: {counts:?}");
        assert_eq!(counts_ts(&f), warmed_before, "{name}: warm repeat counters");

        // Cold query path: warm, collect and fetch; the sync collect step reads no storage.
        let sync_reader = open_ts(&f).await;
        let view = sync_reader.view();
        let s = view.searcher().unwrap();
        let query = request
            .query
            .translate(s)
            .unwrap_or_else(|e| panic!("{name}: translate: {e}"));
        let before_warm = counts_ts(&f);
        let warmed = s.warm(query, 500).await.unwrap();
        let warm = counts_ts(&f).since(&before_warm);
        let before_sync = counts_ts(&f);
        let collected = warmed.collect().await.unwrap();
        let sync = counts_ts(&f).since(&before_sync);
        assert_eq!(
            sync.total_requests(),
            0,
            "{name}: the sync step read: {} (warm {})",
            describe_counts(&sync),
            describe_counts(&warm)
        );
        assert_eq!(sync.rounds(), 0, "{name}: sync rounds: {sync:?}");
        let result = warmed.hits_page(collected, 0, 500).await.unwrap();
        assert_eq!(
            result.total,
            expected_hits["total"]["value"].as_u64().unwrap()
        );
    }
}

fn typed_attribute_doc(
    id: &str,
    title: &str,
    body: &str,
    container: &str,
    count: i64,
    active: bool,
    ratio: f64,
) -> Doc {
    Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::from([
            ("container".to_string(), Attr::Str(container.to_string())),
            (
                "count".to_string(),
                Attr::Num(serde_json::Number::from(count)),
            ),
            ("active".to_string(), Attr::Bool(active)),
            (
                "ratio".to_string(),
                Attr::Num(serde_json::Number::from_f64(ratio).unwrap()),
            ),
        ]),
        timestamp: None,
    }
}

fn typed_attribute_fixture() -> Vec<Doc> {
    vec![
        typed_attribute_doc("1", "checkout", "api service", "api", 7, true, 1.5),
        typed_attribute_doc("2", "checkout", "worker service", "worker", 8, false, 2.5),
        typed_attribute_doc("3", "payments", "database service", "db", 7, true, 1.5),
    ]
}

/// Bare fields in OpenSearch `query_string` resolve like explicit `attrs.<key>` for strings,
/// numbers, floats and bools, compose with bool operators, and match nothing (no 400) when
/// the attribute is absent. The sync step reads nothing on cold storage.
#[tokio::test(flavor = "multi_thread")]
async fn query_string_bare_attributes_resolve_like_explicit_attrs() {
    let f = Fixture::build_with(
        &[3],
        None,
        &spock::format::analysis::AnalyzerConfig::legacy(),
        |_, _| typed_attribute_fixture(),
    )
    .await;
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    let cases = [
        ("container:\"api\"", "attrs.container:\"api\""),
        ("container:api", "attrs.container:api"),
        ("count:7", "attrs.count:7"),
        ("active:true", "attrs.active:true"),
        ("ratio:1.5", "attrs.ratio:1.5"),
        (
            "container:\"api\" OR container:\"db\"",
            "attrs.container:\"api\" OR attrs.container:\"db\"",
        ),
        ("missing:\"x\"", "attrs.missing:\"x\""),
        (
            "container:\"api\" OR missing:\"x\"",
            "attrs.container:\"api\" OR attrs.missing:\"x\"",
        ),
        ("container:\"worker\"", "attrs.container:\"worker\""),
    ];
    for (q, native) in cases {
        let dsl = json!({"query_string": {"query": q, "analyze_wildcard": true}});
        check_cold_dsl(&f, &reference, &dsl, Some(native), None, 10, q).await;
    }

    let r = open(&f).await;

    // Nested `AND NOT` uses the spock parser's all-negative normalization on both
    // sides, so compare against the native explicit-attrs query rather than Tantivy's
    // bare reference parser.
    for (bare_q, explicit_q) in [
        (
            "container:\"api\" AND NOT title:payments",
            "attrs.container:\"api\" AND NOT title:payments",
        ),
        (
            "container:\"api\" AND NOT missing:\"x\"",
            "attrs.container:\"api\" AND NOT attrs.missing:\"x\"",
        ),
    ] {
        let got = run(
            &r,
            json!({"query": {"query_string": {
                "analyze_wildcard": true,
                "query": bare_q
            }}, "size": 10}),
        )
        .await;
        let want = r.search(&SearchRequest::new(explicit_q, 10)).await.unwrap();
        assert_eq!(got.hits.total.value, want.total, "{bare_q}");
        assert_same_ranking(&scored(&got), &native_scored(&want), 10, bare_q);
    }

    // Pure NOT over a missing attribute composes with the all-negative normalization.
    for q in ["NOT missing:\"x\"", "NOT attrs.missing:\"x\""] {
        let resp = run(
            &r,
            json!({"query": {"query_string": {"query": q}}, "size": 10}),
        )
        .await;
        assert_eq!(sorted(ids(&resp)), ["1", "2", "3"], "{q}");
    }

    // Explicit attrs.<key> and the resolved bare field are the same query.
    let bare = run(
        &r,
        json!({"query": {"query_string": {"query": "container:\"api\"", "analyze_wildcard": true}}, "size": 10}),
    )
    .await;
    let explicit = run(
        &r,
        json!({"query": {"query_string": {"query": "attrs.container:\"api\""}}, "size": 10}),
    )
    .await;
    assert_eq!(ids(&bare), ["1"]);
    assert_eq!(
        serde_json::to_value(&bare).unwrap()["hits"],
        serde_json::to_value(&explicit).unwrap()["hits"]
    );

    // A missing attribute works in bool filter and bool query without error.
    let missing_filter = json!({"bool": {"filter": [
        {"query_string": {"analyze_wildcard": true, "query": "missing:\"x\""}}
    ]}});
    let resp = check_cold_dsl(
        &f,
        &reference,
        &missing_filter,
        None,
        None,
        10,
        "missing filter",
    )
    .await;
    assert_eq!(resp.hits.total.value, 0);
    assert!(resp.hits.hits.is_empty());

    let missing_query = json!({"bool": {"must": [
        {"query_string": {"query": "missing:\"x\""}}
    ]}});
    let resp = check_cold_dsl(
        &f,
        &reference,
        &missing_query,
        None,
        None,
        10,
        "missing query",
    )
    .await;
    assert_eq!(resp.hits.total.value, 0);
    assert!(resp.hits.hits.is_empty());

    let attr_query = json!({"bool": {"should": [
        {"query_string": {"query": "container:\"api\""}},
        {"query_string": {"query": "container:\"db\""}}
    ]}});
    let resp = check_cold_dsl(
        &f,
        &reference,
        &attr_query,
        None,
        None,
        10,
        "attr bool query",
    )
    .await;
    assert_eq!(sorted(ids(&resp)), ["1", "3"]);
    assert!(
        resp.hits
            .hits
            .iter()
            .all(|h| h.score.is_some_and(|s| s > 0.0))
    );

    // Invalid attribute paths and unknown dotted fields stay errors, not nested attributes.
    for (q, needle) in [
        ("attrs.:\"x\"", "non-empty"),
        ("attrs.a.b:\"x\"", "non-empty"),
        ("missing.field:\"x\"", "Field does not exist"),
    ] {
        let e = r
            .search_dsl(&req(json!({"query": {"query_string": {"query": q}}})))
            .await
            .unwrap_err();
        assert_eq!(e.status, 400, "{q}: {e}");
        assert_eq!(e.kind, "illegal_argument_exception", "{q}: {e}");
        assert!(e.reason.contains(needle), "{q}: {e}");
    }

    // Wildcard attribute queries stay rejected; wildcard expansion covers only title/body.
    let e = r
        .search_dsl(&req(json!({
            "query": {"query_string": {"query": "container:api*", "analyze_wildcard": true}}
        })))
        .await
        .unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("wildcard on field [container]"), "{e}");

    let bare_err = r
        .search_dsl(&req(json!({
            "query": {"query_string": {"query": "container:\"api worker\""}}
        })))
        .await
        .unwrap_err();
    let explicit_err = r
        .search_dsl(&req(json!({
            "query": {"query_string": {"query": "attrs.container:\"api worker\""}}
        })))
        .await
        .unwrap_err();
    assert_eq!(
        bare_err.status, explicit_err.status,
        "{bare_err} vs {explicit_err}"
    );
    assert_eq!(
        bare_err.kind, explicit_err.kind,
        "{bare_err} vs {explicit_err}"
    );
    assert_eq!(bare_err.status, 501, "{bare_err}");
    assert!(bare_err.reason.contains("JSON"), "{bare_err}");
}

/// Built-in/schema fields win collisions with attributes: bare `title`, `body`, `_id`,
/// `attrs` and the configured timestamp address the schema field, while explicit
/// `attrs.<key>` addresses the colliding attribute.
#[tokio::test(flavor = "multi_thread")]
async fn bare_fields_collide_with_builtins_and_timestamp() {
    let doc = Doc {
        id: "collide".to_string(),
        title: "builtin-title".to_string(),
        body: "builtin-body".to_string(),
        url: None,
        fields: BTreeMap::from([
            ("title".to_string(), Attr::Str("attr-title".to_string())),
            ("body".to_string(), Attr::Str("attr-body".to_string())),
            ("_id".to_string(), Attr::Str("attr-id".to_string())),
            ("attrs".to_string(), Attr::Str("attr-attrs".to_string())),
        ]),
        timestamp: Some(TS_BASE_MS),
    };
    let f = TsFixture::build_segments(vec![vec![doc]], &[]).await;
    let r = open_ts(&f).await;
    for q in [
        "title:\"builtin-title\"",
        "attrs.title:\"attr-title\"",
        "body:\"builtin-body\"",
        "attrs.body:\"attr-body\"",
        "_id:\"collide\"",
        "attrs._id:\"attr-id\"",
        "attrs.attrs:\"attr-attrs\"",
    ] {
        assert_eq!(query_string_hits(&r, q).await, ["collide"], "{q}");
    }
    for q in [
        "title:\"attr-title\"",
        "attrs.title:\"builtin-title\"",
        "body:\"attr-body\"",
        "attrs.body:\"builtin-body\"",
        "_id:\"attr-id\"",
        "attrs._id:\"collide\"",
        "attrs:\"attr-attrs\"",
    ] {
        assert!(query_string_hits(&r, q).await.is_empty(), "{q}");
    }

    // A document cannot carry an attribute colliding with the configured timestamp on a
    // contracted index: ingest rejects nested attributes named after the timestamp field.
    // The asymmetry still proves precedence: bare `@timestamp` targets the schema timestamp
    // field (not indexed here, so a 400), while explicit `attrs.@timestamp` addresses the
    // attribute and matches nothing.
    let e = r
        .search_dsl(&req(json!({
            "query": {"query_string": {"query": "@timestamp:\"1797768000000\""}}
        })))
        .await
        .unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains(TS_FIELD), "{e}");
    assert!(e.reason.contains("indexed"), "{e}");
    let explicit = r
        .search_dsl(&req(json!({
            "query": {"query_string": {"query": "attrs.@timestamp:\"x\""}}
        })))
        .await
        .unwrap();
    assert_eq!(explicit.hits.total.value, 0);
    assert!(explicit.hits.hits.is_empty());
}

async fn query_string_hits(r: &Reader, q: &str) -> Vec<String> {
    let resp = r
        .search_dsl(&req(json!({
            "query": {"query_string": {"query": q, "analyze_wildcard": true}},
            "size": 10
        })))
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"));
    sorted(ids(&resp))
}

/// A directly constructed `Request` cannot bypass the timestamp bound check in translation.
#[tokio::test(flavor = "multi_thread")]
async fn direct_request_timestamp_bound_is_checked() {
    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let range = |ms: i64| Request {
        query: Clause::Range {
            field: RangeField::Timestamp(TS_FIELD.to_string()),
            lower: Some(RangeBound {
                value: json!(ms),
                inclusive: true,
            }),
            upper: None,
            boost: None,
        },
        ..Request::default()
    };
    for ms in [9_223_372_036_855i64, i64::MAX] {
        let e = r.search_dsl(&range(ms)).await.unwrap_err();
        assert_eq!(e.status, 400, "{ms}: {e}");
        assert_eq!(e.kind, "illegal_argument_exception", "{ms}: {e}");
        assert!(e.reason.contains(TS_FIELD), "{ms}: {e}");
        assert!(e.reason.contains("out of range"), "{ms}: {e}");
    }
    // The greatest representable value is accepted (and matches nothing in the fixture).
    let ok = r.search_dsl(&range(9_223_372_036_854i64)).await.unwrap();
    assert_eq!(ok.hits.total.value, 0);
}

/// The restored public `Request` parser keeps its pre-terms behavior: a
/// `date_histogram` request parses as before, while a `terms` aggregation is rejected with
/// the original error. The HTTP request parser additionally accepts `terms`.
#[test]
fn public_request_parser_retains_pre_terms_behavior() {
    let dh_body = json!({
        "size": 0,
        "aggs": {"2": {"date_histogram": {
            "field": TS_FIELD,
            "interval": "1m",
            "format": "epoch_millis",
            "extended_bounds": {"min": TS_BASE_MS, "max": TS_BASE_MS + 60_000},
        }}},
    });
    let req = Request::parse(&dh_body).unwrap();
    let agg = req.aggs.as_ref().expect("date_histogram accepted");
    assert_eq!(agg.name, "2");
    assert_eq!(agg.field, TS_FIELD);
    assert_eq!(agg.interval_ms, 60_000);
    assert_eq!(
        agg.extended_bounds,
        Some(DateHistogramBounds {
            min: TS_BASE_MS,
            max: TS_BASE_MS + 60_000,
        })
    );

    let terms_body = json!({
        "aggs": {"3": {"terms": {
            "field": "container",
            "order": {"_key": "desc"},
        }}},
    });
    let err = Request::parse(&terms_body).unwrap_err();
    assert_eq!(err.status, 400);
    assert_eq!(err.kind, "parsing_exception");
    assert_eq!(
        err.reason,
        "[aggs] aggregation [3] type [terms] is not supported; only [date_histogram] is \
         supported"
    );

    let http = HttpSearchRequest::parse(&terms_body).unwrap();
    assert_eq!(http.terms().unwrap().name, "3");
    assert!(http.request().aggs.is_none());
}

/// A downstream complete `Request` literal using only the eight pre-change public fields
/// (no `..Default`) compiles and runs a search.
#[tokio::test(flavor = "multi_thread")]
async fn public_request_complete_eight_field_literal_searches() {
    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let request = Request {
        query: Clause::MatchAll,
        from: 0,
        size: 2,
        source: true,
        sort: None,
        docvalue_fields: None,
        fields: None,
        aggs: None,
    };
    let response = r.search_dsl(&request).await.unwrap();
    assert_eq!(response.hits.total.value, 7);
    assert_eq!(response.hits.hits.len(), 2);
}

// ---------------------------------------------------------------------------------------
// Terms-by-attribute aggregation (#41)

fn fixture_msearch_request(name: &str) -> Value {
    let f = grafana_fixture_file(name);
    let exchanges = f["exchanges"].as_array().expect("fixture exchanges");
    let exchange = exchanges
        .iter()
        .find(|e| e["request"]["path"] == "/_msearch")
        .unwrap_or_else(|| panic!("{name}: no _msearch exchange"));
    exchange["request"]["body"]["ndjson"][1].clone()
}

fn fixture_msearch_response(name: &str) -> Value {
    let f = grafana_fixture_file(name);
    let exchanges = f["exchanges"].as_array().expect("fixture exchanges");
    let exchange = exchanges
        .iter()
        .find(|e| e["request"]["path"] == "/_msearch")
        .unwrap_or_else(|| panic!("{name}: no _msearch exchange"));
    exchange["response"]["body"]["responses"][0].clone()
}

async fn terms_response(r: &Reader, body: &Value) -> Result<SearchResponse, OsError> {
    let request = HttpSearchRequest::parse(body)?;
    let view = r.view();
    search_http_response("idx", view.searcher(), view.timestamp(), &request).await
}

async fn terms_search(r: &Reader, body: &Value) -> SearchResponse {
    terms_response(r, body).await.unwrap()
}

fn terms_spec(id: &str, terms: Value) -> Value {
    let mut aggs = serde_json::Map::new();
    aggs.insert(id.to_string(), json!({"terms": terms}));
    json!({"aggs": Value::Object(aggs), "size": 0})
}

fn terms_nested_spec(id: &str, terms: Value, nested_id: &str, histogram: Value) -> Value {
    let mut agg = serde_json::Map::new();
    agg.insert("terms".to_string(), terms);
    let mut sub = serde_json::Map::new();
    sub.insert(nested_id.to_string(), json!({"date_histogram": histogram}));
    agg.insert("aggs".to_string(), Value::Object(sub));
    let mut aggs = serde_json::Map::new();
    aggs.insert(id.to_string(), Value::Object(agg));
    json!({"aggs": Value::Object(aggs), "size": 0})
}

/// One document for a custom attribute corpus, always carrying the configured timestamp.
fn attr_doc(id: &str, ts: i64, title: &str, fields: BTreeMap<String, Attr>) -> Doc {
    Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: "attribute body".to_string(),
        url: None,
        fields,
        timestamp: Some(ts),
    }
}

fn str_attr(key: &str, value: &str) -> BTreeMap<String, Attr> {
    BTreeMap::from([(key.to_string(), Attr::Str(value.to_string()))])
}

/// The captured terms-only and terms-service-breakdown requests match the seven-event
/// attribute corpus exactly through the additive response path: pinned hits and aggregation
/// wire JSON (outer `worker` 3, `db` 1, `api` 1; nested `worker [2,1,0]`, `db [0,1,0]`,
/// `api [0,0,1]`), cold collect with zero store reads, warm repeat with zero reads/rounds.
#[tokio::test(flavor = "multi_thread")]
async fn captured_terms_aggregations_match_the_fixtures_cold_and_warm() {
    let f = attribute_fixture().await;
    for name in ["terms-only.json", "terms-service-breakdown.json"] {
        let body = fixture_msearch_request(name);
        let request = HttpSearchRequest::parse(&body).unwrap();
        let terms_req = request.terms().expect("terms aggregation parsed");
        assert_eq!(terms_req.name, "3", "{name}");
        assert_eq!(terms_req.field, "container", "{name}");
        assert_eq!(terms_req.size, 10, "{name}");
        assert_eq!(terms_req.min_doc_count, 1, "{name}");
        assert_eq!(terms_req.order, TermsOrder::KeyDesc, "{name}");
        if name.contains("breakdown") {
            let nested = terms_req.nested.as_ref().expect("nested histogram parsed");
            assert_eq!(nested.name, "2");
            assert_eq!(nested.field, TS_FIELD);
            assert_eq!(nested.interval_ms, 60_000);
            assert_eq!(nested.min_doc_count, 0);
            assert_eq!(
                nested.extended_bounds,
                Some(DateHistogramBounds {
                    min: TS_BASE_MS,
                    max: TS_BASE_MS + 179_999,
                })
            );
        } else {
            assert!(
                terms_req.nested.is_none(),
                "{name}: terms-only has no nested agg"
            );
        }

        let expected = fixture_msearch_response(name);
        let expected_aggs = &expected["aggregations"];
        assert_eq!(expected_aggs["3"]["doc_count_error_upper_bound"], 0);
        assert_eq!(expected_aggs["3"]["sum_other_doc_count"], 0);
        let collapsed: Vec<(String, u64)> = expected_aggs["3"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| {
                (
                    b["key"].as_str().unwrap().to_string(),
                    b["doc_count"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            collapsed,
            [
                ("worker".to_string(), 3),
                ("db".to_string(), 1),
                ("api".to_string(), 1),
            ],
            "{name}"
        );

        let reader = open_ts(&f).await;
        let view = reader.view();
        let (resp, _cold_counts) = Counters::scope(search_http_response(
            "idx",
            view.searcher(),
            view.timestamp(),
            &request,
        ))
        .await;
        let resp = resp.unwrap_or_else(|e| panic!("{name}: {e}"));
        let value = resp.to_json();
        let stats = resp.terms_stats().expect("terms warm stats exposed");
        assert_eq!(stats.candidate_terms, 3, "{name}");
        assert_eq!(stats.segments, 3, "{name}");
        assert_eq!(stats.postings_terms, 5, "{name}");
        assert!(stats.postings_range_bytes > 0, "{name}: {stats:?}");
        assert!(
            stats.postings_range_bytes <= stats.postings_range_cap_bytes,
            "{name}: {stats:?}"
        );
        assert_eq!(
            stats.postings_range_cap_bytes, MAX_POSTINGS_WARM_BYTES,
            "{name}"
        );
        assert!(stats.prepared_structure_bytes > 0, "{name}: {stats:?}");
        assert_eq!(value["hits"], expected["hits"], "{name}: pinned hits");
        assert_eq!(
            &value["aggregations"], expected_aggs,
            "{name}: pinned aggregation wire shape"
        );
        if name.contains("breakdown") {
            let buckets = value["aggregations"]["3"]["buckets"].as_array().unwrap();
            let series = |key: &str| -> Vec<u64> {
                let bucket = buckets
                    .iter()
                    .find(|b| b["key"] == key)
                    .unwrap_or_else(|| panic!("{name}: missing outer bucket {key}"));
                bucket["2"]["buckets"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|inner| inner["doc_count"].as_u64().unwrap())
                    .collect()
            };
            assert_eq!(series("worker"), [2, 1, 0], "{name}");
            assert_eq!(series("db"), [0, 1, 0], "{name}");
            assert_eq!(series("api"), [0, 0, 1], "{name}");
        } else {
            for bucket in value["aggregations"]["3"]["buckets"].as_array().unwrap() {
                assert!(
                    bucket.get("2").is_none(),
                    "{name}: unexpected nested: {bucket}"
                );
                assert!(bucket.get("key_as_string").is_none(), "{name}: {bucket}");
            }
        }

        // A warm repeat on the same view returns the same result and reads nothing.
        let warmed = counts_ts(&f);
        let (again, warm_counts) = Counters::scope(search_http_response(
            "idx",
            view.searcher(),
            view.timestamp(),
            &request,
        ))
        .await;
        let again = again.unwrap();
        let mut warm_value = again.to_json();
        warm_value.as_object_mut().unwrap().remove("took");
        let mut cold_value = value.clone();
        cold_value.as_object_mut().unwrap().remove("took");
        assert_eq!(warm_value, cold_value, "{name}: warm repeat value");
        assert_eq!(warm_counts.total_requests(), 0, "{name}: warm repeat read");
        assert_eq!(warm_counts.rounds(), 0, "{name}: warm repeat rounds");
        assert_eq!(counts_ts(&f), warmed, "{name}: warm repeat counters");

        // Cold sync collect: preparation warmed dictionary, postings and timestamp column;
        // the blocking intersection step reads no store and uses no rounds.
        let sync_reader = open_ts(&f).await;
        let sync_view = sync_reader.view();
        let searcher = sync_view.searcher().unwrap();
        let (prepared, _prepare_counts) = Counters::scope(terms::prepare(
            Some(searcher),
            sync_view.timestamp(),
            terms_req,
            &request.request().query,
        ))
        .await;
        let prepared = prepared.unwrap();
        assert_eq!(
            prepared.stats().postings_range_bytes,
            stats.postings_range_bytes,
            "{name}: same postings range accounting"
        );
        let before_sync = counts_ts(&f);
        let (collected, sync_counts) = Counters::scope(prepared.collect()).await;
        let collected = collected.unwrap();
        assert_eq!(
            sync_counts.total_requests(),
            0,
            "{name}: sync collect read storage"
        );
        assert_eq!(sync_counts.rounds(), 0, "{name}: sync collect rounds");
        assert_eq!(counts_ts(&f), before_sync, "{name}: sync collect counters");
        assert_eq!(collected.total_matching_docs, 5, "{name}");
        assert_eq!(collected.doc_count_error_upper_bound, 0, "{name}");
        assert_eq!(
            serde_json::to_value(collected.to_wire()).unwrap(),
            expected_aggs["3"],
            "{name}: collect wire equals fixture"
        );
    }
}

/// Exact `min_doc_count`, `size`, `_key: desc` ordering and `sum_other_doc_count`, plus
/// `size: 0` empty hits and non-zero hits/from/sort/fields through the additive path.
#[tokio::test(flavor = "multi_thread")]
async fn terms_counts_min_doc_count_size_order_and_hits_are_exact() {
    let t0 = TS_BASE_MS;
    let mut docs = Vec::new();
    for (i, (container, title)) in [
        ("worker", "match"),
        ("worker", "match"),
        ("worker", "match"),
        ("db", "match"),
        ("db", "match"),
        ("api", "match"),
        ("unmatched", "skip"),
    ]
    .into_iter()
    .enumerate()
    {
        docs.push(attr_doc(
            &format!("d{i}"),
            t0 + (i as i64) * 1_000,
            title,
            str_attr("container", container),
        ));
    }
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;
    let query = json!({"match": {"title": "match"}});

    // min_doc_count 0: every indexed candidate value, including a zero-count one whose doc
    // does not match the query; _key desc and exact sum_other_doc_count over eligible
    // buckets not returned.
    let mut body = terms_spec(
        "3",
        json!({"field": "container", "size": 10, "order": {"_key": "desc"}, "min_doc_count": 0}),
    );
    body["query"] = query.clone();
    let all = terms_search(&r, &body).await.to_json();
    let buckets: Vec<(String, u64)> = all["aggregations"]["3"]["buckets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| {
            (
                b["key"].as_str().unwrap().to_string(),
                b["doc_count"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        buckets,
        [
            ("worker".to_string(), 3),
            ("unmatched".to_string(), 0),
            ("db".to_string(), 2),
            ("api".to_string(), 1),
        ]
    );
    assert_eq!(all["aggregations"]["3"]["doc_count_error_upper_bound"], 0);
    assert_eq!(all["aggregations"]["3"]["sum_other_doc_count"], 0);
    assert_eq!(all["hits"]["total"]["value"], 6);
    assert_eq!(all["hits"]["hits"], json!([]));
    assert!(all["hits"]["max_score"].is_null());

    let mut body = terms_spec(
        "3",
        json!({"field": "container", "size": 2, "order": {"_key": "desc"}, "min_doc_count": 0}),
    );
    body["query"] = query.clone();
    let top2 = terms_search(&r, &body).await.to_json();
    assert_eq!(
        top2["aggregations"]["3"]["buckets"],
        json!([
            {"key": "worker", "doc_count": 3},
            {"key": "unmatched", "doc_count": 0},
        ])
    );
    // Eligible not returned: db(2) + api(1); the zero-count bucket contributes nothing.
    assert_eq!(top2["aggregations"]["3"]["sum_other_doc_count"], 3);

    let mut body = terms_spec(
        "3",
        json!({"field": "container", "size": 2, "order": {"_key": "desc"}, "min_doc_count": 1}),
    );
    body["query"] = query.clone();
    let filtered = terms_search(&r, &body).await.to_json();
    assert_eq!(
        filtered["aggregations"]["3"]["buckets"],
        json!([
            {"key": "worker", "doc_count": 3},
            {"key": "db", "doc_count": 2},
        ])
    );
    assert_eq!(filtered["aggregations"]["3"]["sum_other_doc_count"], 1);

    let mut body = terms_spec(
        "3",
        json!({"field": "container", "size": 10, "order": {"_key": "desc"}, "min_doc_count": 2}),
    );
    body["query"] = query.clone();
    let min2 = terms_search(&r, &body).await.to_json();
    assert_eq!(
        min2["aggregations"]["3"]["buckets"],
        json!([
            {"key": "worker", "doc_count": 3},
            {"key": "db", "doc_count": 2},
        ])
    );
    assert_eq!(min2["aggregations"]["3"]["sum_other_doc_count"], 0);

    let mut size_zero = terms_spec(
        "3",
        json!({"field": "container", "size": 0, "order": {"_key": "desc"}, "min_doc_count": 1}),
    );
    size_zero["query"] = query.clone();
    let zero_buckets = terms_search(&r, &size_zero).await.to_json();
    assert_eq!(zero_buckets["aggregations"]["3"]["buckets"], json!([]));
    assert_eq!(zero_buckets["aggregations"]["3"]["sum_other_doc_count"], 6);

    // `attrs.<key>` addresses the same attribute as the bare name.
    let mut explicit = terms_spec(
        "3",
        json!({"field": "attrs.container", "size": 10, "order": {"_key": "desc"}, "min_doc_count": 1}),
    );
    explicit["query"] = query.clone();
    let explicit = terms_search(&r, &explicit).await.to_json();
    assert_eq!(
        explicit["aggregations"]["3"]["buckets"],
        json!([
            {"key": "worker", "doc_count": 3},
            {"key": "db", "doc_count": 2},
            {"key": "api", "doc_count": 1},
        ])
    );

    // Hits/from/sort/fields behave as for any search while counts stay independent of paging.
    let mut paged = terms_spec(
        "3",
        json!({"field": "container", "size": 10, "order": {"_key": "desc"}, "min_doc_count": 1}),
    );
    paged["query"] = query;
    paged["from"] = json!(1);
    paged["size"] = json!(2);
    paged["sort"] = json!([{"@timestamp": {"order": "desc"}}]);
    paged["fields"] = json!([{"field": "@timestamp", "format": "strict_date_optional_time"}]);
    let paged = terms_search(&r, &paged).await.to_json();
    assert_eq!(paged["hits"]["total"]["value"], 6);
    assert_eq!(paged["hits"]["hits"].as_array().unwrap().len(), 2);
    for hit in paged["hits"]["hits"].as_array().unwrap() {
        assert!(hit["_score"].is_null(), "{hit}");
        assert_eq!(hit["sort"].as_array().unwrap().len(), 1, "{hit}");
        assert_eq!(
            hit["fields"]["@timestamp"].as_array().unwrap().len(),
            1,
            "{hit}"
        );
    }
    let sort0 = paged["hits"]["hits"][0]["sort"][0].as_i64().unwrap();
    let sort1 = paged["hits"]["hits"][1]["sort"][0].as_i64().unwrap();
    assert!(sort0 > sort1, "descending sort: {sort0} {sort1}");
    assert_eq!(
        paged["aggregations"]["3"]["buckets"],
        explicit["aggregations"]["3"]["buckets"]
    );
}

/// A nested `date_histogram` under terms follows the existing 500ms interval, extended-bounds
/// zero-fill, observed-grid expansion and `min_doc_count` rules.
#[tokio::test(flavor = "multi_thread")]
async fn terms_nested_histogram_follows_existing_grid_and_bounds_rules() {
    let t0 = TS_BASE_MS;
    let docs = vec![
        attr_doc("b0", t0, "match", str_attr("container", "b")),
        attr_doc("b1", t0 + 500, "match", str_attr("container", "b")),
        attr_doc("b2", t0 + 500, "match", str_attr("container", "b")),
        attr_doc("a0", t0 + 1_200, "match", str_attr("container", "a")),
    ];
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;
    let histogram = |min: i64, max: i64, min_doc_count: u64| {
        json!({
            "field": "@timestamp",
            "interval": "500ms",
            "min_doc_count": min_doc_count,
            "extended_bounds": {"min": min, "max": max},
            "format": "epoch_millis",
        })
    };

    // Three 500ms buckets from extended_bounds: t0, t0+500, t0+1000.
    let body = terms_nested_spec(
        "3",
        json!({"field": "container", "size": 10, "order": {"_key": "desc"}, "min_doc_count": 1}),
        "2",
        histogram(t0, t0 + 1_499, 0),
    );
    let v = terms_search(&r, &body).await.to_json();
    let outer = v["aggregations"]["3"]["buckets"].as_array().unwrap();
    assert_eq!(outer.len(), 2);
    assert_eq!(outer[0]["key"], "b");
    assert_eq!(outer[0]["doc_count"], 3);
    assert_eq!(outer[1]["key"], "a");
    assert_eq!(outer[1]["doc_count"], 1);
    let counts = |bucket: &Value| -> Vec<(i64, u64)> {
        bucket["2"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| (b["key"].as_i64().unwrap(), b["doc_count"].as_u64().unwrap()))
            .collect()
    };
    assert_eq!(counts(&outer[0]), [(t0, 1), (t0 + 500, 2), (t0 + 1_000, 0)]);
    assert_eq!(counts(&outer[1]), [(t0, 0), (t0 + 500, 0), (t0 + 1_000, 1)]);
    for bucket in outer {
        for inner in bucket["2"]["buckets"].as_array().unwrap() {
            assert_eq!(
                inner["key_as_string"].as_str().unwrap(),
                inner["key"].as_i64().unwrap().to_string()
            );
        }
    }

    // Observed matches outside extended_bounds expand the grid; min_doc_count 0 zero-fills
    // the expanded span, min_doc_count 1 drops zero buckets.
    for (min_doc_count, want_a, want_b) in [
        (
            0u64,
            vec![(t0, 0), (t0 + 500, 0), (t0 + 1_000, 1)],
            vec![(t0, 1), (t0 + 500, 2)],
        ),
        (1, vec![(t0 + 1_000, 1)], vec![(t0, 1), (t0 + 500, 2)]),
    ] {
        let body = terms_nested_spec(
            "3",
            json!({"field": "container", "size": 10, "order": {"_key": "desc"}, "min_doc_count": 1}),
            "2",
            histogram(t0, t0, min_doc_count),
        );
        let v = terms_search(&r, &body).await.to_json();
        let outer = v["aggregations"]["3"]["buckets"].as_array().unwrap();
        assert_eq!(outer[0]["key"], "b");
        assert_eq!(counts(&outer[0]), want_b, "min_doc_count {min_doc_count}");
        assert_eq!(outer[1]["key"], "a");
        assert_eq!(counts(&outer[1]), want_a, "min_doc_count {min_doc_count}");
    }
}

/// The nested GPU: a per-histogram grid over `MAX_BUCKETS` and a total expanded nested
/// bucket count over `MAX_NESTED_BUCKETS` are explicit 400s; the conservative planned check
/// (`size × inner grid`) rejects before any store read.
#[tokio::test(flavor = "multi_thread")]
async fn terms_nested_histogram_bounds_are_enforced() {
    let t0 = TS_BASE_MS;
    let minute = 60_000i64;
    // Two outer terms each spanning 6000 one-minute buckets when observed far outside the
    // single-bucket extended bound; planned size 2 × 1 = 2 passes, the expanded total 12000
    // fails the total nested cap.
    let mut docs = Vec::new();
    for (term, ts, id) in [
        ("b", t0, "b0"),
        ("b", t0 + 5_999 * minute, "b1"),
        ("a", t0, "a0"),
        ("a", t0 + 5_999 * minute, "a1"),
    ] {
        docs.push(attr_doc(id, ts, "match", str_attr("container", term)));
    }
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;
    let body = terms_nested_spec(
        "3",
        json!({"field": "container", "size": 2, "order": {"_key": "desc"}, "min_doc_count": 1}),
        "2",
        json!({
            "field": "@timestamp",
            "interval": "1m",
            "min_doc_count": 0,
            "extended_bounds": {"min": t0, "max": t0},
            "format": "epoch_millis",
        }),
    );
    // Planned 2 × 1 = 2 buckets is under the cap; the expanded grids fail after collection.
    let e = terms_response(&r, &body).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(
        e.reason.contains("expanded nested date_histogram buckets"),
        "{e}"
    );
    assert!(e.reason.contains(&MAX_NESTED_BUCKETS.to_string()), "{e}");

    // Per-histogram expanded span over MAX_BUCKETS (10,001 one-minute buckets).
    let docs = vec![
        attr_doc("f0", t0, "match", str_attr("container", "far")),
        attr_doc(
            "f1",
            t0 + 10_000 * minute,
            "match",
            str_attr("container", "far"),
        ),
    ];
    let f2 = TsFixture::build_segments(vec![docs], &[]).await;
    let r2 = open_ts(&f2).await;
    let body = terms_nested_spec(
        "3",
        json!({"field": "container", "size": 10, "order": {"_key": "desc"}, "min_doc_count": 1}),
        "2",
        json!({
            "field": "@timestamp",
            "interval": "1m",
            "min_doc_count": 0,
            "extended_bounds": {"min": t0, "max": t0},
            "format": "epoch_millis",
        }),
    );
    let e = terms_response(&r2, &body).await.unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(
        e.reason.contains(&format!("maximum of {MAX_BUCKETS}")),
        "{e}"
    );
}

/// Terms aggregation request parsing rejects unsupported shapes, options, aggregation types
/// and orders with explicit 400 errors before any snapshot or store access.
#[test]
fn terms_parse_rejects_unsupported_shapes_options_types_and_orders() {
    let valid = json!({
        "field": "container",
        "size": 10,
        "order": {"_key": "desc"},
        "min_doc_count": 1,
    });
    let cases: Vec<(Value, &str)> = vec![
        (
            json!({"aggs": {"a": {"terms": valid.clone()}, "b": {"terms": valid.clone()}}}),
            "exactly one named aggregation",
        ),
        (
            json!({
                "aggs": {"3": {"terms": valid.clone()}},
                "aggregations": {"3": {"terms": valid.clone()}},
            }),
            "duplicates the request's aggregation",
        ),
        (
            json!({"aggs": {"3": {
                "terms": valid.clone(),
                "date_histogram": {"field": "@timestamp", "interval": "1m"},
            }}}),
            "one aggregation type",
        ),
        (
            json!({"aggs": {"3": {"avg": {"field": "container"}}}}),
            "only [date_histogram] and [terms] are supported",
        ),
        (
            json!({"aggs": {"3": {"terms": {
                "field": "container",
                "order": {"_key": "desc"},
                "unknown": 1,
            }}}}),
            "does not support [unknown]",
        ),
        (
            json!({"aggs": {"3": {"terms": {
                "field": "container",
                "order": {"_count": "desc"},
            }}}}),
            "supports only order {\"_key\": \"desc\"}",
        ),
        (
            json!({"aggs": {"3": {"terms": {
                "field": "container",
                "order": {"_key": "asc"},
            }}}}),
            "supports only order {\"_key\": \"desc\"}",
        ),
        (
            json!({"aggs": {"3": {"terms": {
                "field": "container",
                "order": {"_key": "desc", "_count": "desc"},
            }}}}),
            "supports only order {\"_key\": \"desc\"}",
        ),
        (
            json!({"aggs": {"3": {"terms": {"field": "container"}}}}),
            "requires order {\"_key\": \"desc\"}",
        ),
        (
            json!({"aggs": {"3": {"terms": {"field": "container", "order": "desc"}}}}),
            "must be {\"_key\": \"desc\"}",
        ),
        (
            json!({"aggs": {"3": {"terms": {
                "field": "",
                "order": {"_key": "desc"},
            }}}}),
            "must not be empty",
        ),
        (
            json!({"aggs": {"3": {"terms": {
                "size": 1,
                "order": {"_key": "desc"},
            }}}}),
            "needs a string [field]",
        ),
        (
            json!({"aggs": {"3": {"terms": "container"}}}),
            "must be an object",
        ),
        (
            json!({"aggs": {"3": {"terms": {
                "field": "container",
                "order": {"_key": "desc"},
                "size": -1,
            }}}}),
            "cannot be negative",
        ),
        (
            json!({"aggs": {"3": {"terms": {
                "field": "container",
                "order": {"_key": "desc"},
                "min_doc_count": "1",
            }}}}),
            "non-negative integer",
        ),
        (
            json!({"aggs": {"3": {
                "terms": valid.clone(),
                "aggs": {
                    "2": {"date_histogram": {"field": "@timestamp", "interval": "1m"}},
                    "4": {"terms": valid.clone()},
                },
            }}}),
            "supports one nested aggregation",
        ),
        (
            json!({"aggs": {"3": {"terms": valid.clone(), "aggs": {}}}}),
            "must name exactly one [date_histogram]",
        ),
        (
            json!({"aggs": {"3": {
                "terms": valid.clone(),
                "aggs": {"2": {"terms": valid.clone()}},
            }}}),
            "only one nested [date_histogram] is supported",
        ),
        (
            json!({"aggs": {"3": {
                "terms": valid.clone(),
                "aggs": {"2": {
                    "date_histogram": {"field": "@timestamp", "interval": "1m"},
                    "aggs": {"4": valid.clone()},
                }},
            }}}),
            "supports one",
        ),
        (
            json!({"aggs": {"3": {
                "terms": valid.clone(),
                "aggs": {"2": {"date_histogram": {"field": "@timestamp", "interval": "1us"}}},
            }}}),
            "sub-millisecond",
        ),
        (
            json!({"aggs": {"3": {
                "date_histogram": {"field": "@timestamp", "interval": "1m"},
                "aggs": {"2": {"terms": valid.clone()}},
            }}}),
            "nested aggregations are not supported on [date_histogram]",
        ),
        (
            json!({
                "aggs": {"3": {"terms": {"field": "container", "order": {"_key": "desc"}}}},
                "aggregations": {"3": {"terms": valid.clone()}},
            }),
            "duplicates the request's aggregation",
        ),
        (
            json!({
                "aggs": {
                    "3": {"terms": {"field": "container", "order": {"_key": "desc"}}},
                    "4": {"terms": valid},
                },
            }),
            "exactly one named aggregation",
        ),
    ];
    for (body, needle) in cases {
        let e = HttpSearchRequest::parse(&body).expect_err(&format!("should reject {body}"));
        assert_eq!(e.status, 400, "{body}: {e}");
        assert!(
            matches!(
                e.kind.as_str(),
                "parsing_exception" | "illegal_argument_exception"
            ),
            "{body}: kind={} {e}",
            e.kind
        );
        assert!(e.reason.contains(needle), "{body}: {needle:?} not in {e}");
    }
}

/// Terms field resolution: built-in precedence rejects bare schema fields (title, body, _id,
/// attrs, configured timestamp) before any store read, bare custom names resolve to that
/// attribute, explicit `attrs.<key>` addresses a colliding attribute, and invalid paths are
/// 400 errors. Unsupported numeric/bool attribute values reject explicitly before postings.
#[tokio::test(flavor = "multi_thread")]
async fn terms_field_resolution_collisions_and_rejected_types_are_explicit() {
    let docs = vec![Doc {
        id: "d0".to_string(),
        title: "builtin-title".to_string(),
        body: "builtin-body".to_string(),
        url: None,
        fields: BTreeMap::from([
            ("title".to_string(), Attr::Str("attr-title".to_string())),
            ("custom".to_string(), Attr::Str("custom-value".to_string())),
            ("score".to_string(), Attr::Num(serde_json::Number::from(7))),
            ("active".to_string(), Attr::Bool(true)),
        ]),
        timestamp: Some(TS_BASE_MS),
    }];
    let f = TsFixture::build_segments(vec![docs], &[]).await;
    let r = open_ts(&f).await;
    let view = r.view();

    for (field, needle) in [
        ("title", "built-in field [title]"),
        ("body", "built-in field [body]"),
        ("_id", "built-in field [_id]"),
        ("attrs", "built-in field [attrs]"),
        (TS_FIELD, "built-in field [@timestamp]"),
        ("attrs.", "must be non-empty"),
        ("attrs.a.b", "no '.'"),
        ("a.b", "bare attribute name or attrs.<key>"),
        ("score", "string attributes only"),
        ("score", "numeric"),
        ("active", "string attributes only"),
        ("active", "boolean"),
    ] {
        let body = terms_spec(
            "3",
            json!({"field": field, "size": 10, "order": {"_key": "desc"}, "min_doc_count": 1}),
        );
        let request = HttpSearchRequest::parse(&body).unwrap();
        let (res, counts) = Counters::scope(search_http_response(
            "idx",
            view.searcher(),
            view.timestamp(),
            &request,
        ))
        .await;
        let e = res.expect_err(&format!("field [{field}] should be rejected"));
        assert_eq!(e.status, 400, "{field}: {e}");
        assert_eq!(e.kind, "parsing_exception", "{field}: {e}");
        assert!(e.reason.contains(needle), "{field}: {needle:?} not in {e}");
        assert_eq!(
            counts.total_requests(),
            0,
            "{field}: rejected request read storage: {counts:?}"
        );
        assert_eq!(counts.rounds(), 0, "{field}: rejected request took rounds");
    }

    for field in ["attrs.title", "attrs.custom", "custom"] {
        let expected_key = if field == "attrs.title" {
            "attr-title"
        } else {
            "custom-value"
        };
        let body = terms_spec(
            "3",
            json!({"field": field, "size": 10, "order": {"_key": "desc"}, "min_doc_count": 1}),
        );
        let request = HttpSearchRequest::parse(&body).unwrap();
        let value = search_http_response("idx", view.searcher(), view.timestamp(), &request)
            .await
            .unwrap()
            .to_json();
        let got: Vec<(String, u64)> = value["aggregations"]["3"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| {
                (
                    b["key"].as_str().unwrap().to_string(),
                    b["doc_count"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            got,
            [(expected_key.to_string(), 1)],
            "field {field}: {value}"
        );
        assert_eq!(value["aggregations"]["3"]["sum_other_doc_count"], 0);
        assert_eq!(value["aggregations"]["3"]["doc_count_error_upper_bound"], 0);
        assert_eq!(value["hits"]["total"]["value"], 1);
    }

    // A valid missing attribute returns zero buckets, not an error.
    let body = terms_spec(
        "3",
        json!({"field": "missing", "size": 10, "order": {"_key": "desc"}, "min_doc_count": 1}),
    );
    let request = HttpSearchRequest::parse(&body).unwrap();
    let missing = search_http_response("idx", view.searcher(), view.timestamp(), &request)
        .await
        .unwrap()
        .to_json();
    assert_eq!(missing["aggregations"]["3"]["buckets"], json!([]));
    assert_eq!(missing["aggregations"]["3"]["sum_other_doc_count"], 0);
    assert_eq!(missing["hits"]["total"]["value"], 1);
}

/// Cap boundaries and the request-wide postings byte-range cap are explicit 400s; rejected
/// requests fetch no postings ranges and make zero store requests/rounds. Warm stats expose the
/// exact candidate/postings/range accounting.
#[tokio::test(flavor = "multi_thread")]
async fn terms_caps_and_postings_budget_are_exact_and_pre_read() {
    let f = attribute_fixture().await;
    let r = open_ts(&f).await;
    let view = r.view();

    let with_size = |name: &str, size: u64| -> Value {
        let mut body = fixture_msearch_request(name);
        body["aggs"]["3"]["terms"]["size"] = json!(size);
        body
    };

    // Outer bucket cap: 10,000 accepted, 10,001 rejected before any store read.
    let accepted = terms_response(&r, &with_size("terms-only.json", MAX_OUTER_BUCKETS as u64))
        .await
        .unwrap();
    assert_eq!(
        accepted.to_json()["aggregations"]["3"]["buckets"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let request =
        HttpSearchRequest::parse(&with_size("terms-only.json", MAX_OUTER_BUCKETS as u64 + 1))
            .unwrap();
    let (rejected, counts) = Counters::scope(search_http_response(
        "idx",
        view.searcher(),
        view.timestamp(),
        &request,
    ))
    .await;
    let e = rejected.expect_err("size 10001 exceeds outer cap");
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("10001"), "{e}");
    assert!(e.reason.contains(&MAX_OUTER_BUCKETS.to_string()), "{e}");
    assert_eq!(counts.total_requests(), 0, "{counts:?}");
    assert_eq!(counts.rounds(), 0, "{counts:?}");

    // Nested total bucket cap: planned size × inner grid. 3333 × 3 = 9999 accepted;
    // 3334 × 3 = 10002 rejected before any store read.
    let nested_accepted = terms_response(
        &r,
        &with_size(
            "terms-service-breakdown.json",
            (MAX_NESTED_BUCKETS / 3) as u64,
        ),
    )
    .await
    .unwrap();
    let nested_json = nested_accepted.to_json();
    for bucket in nested_json["aggregations"]["3"]["buckets"]
        .as_array()
        .unwrap()
    {
        assert_eq!(bucket["2"]["buckets"].as_array().unwrap().len(), 3);
    }
    let request = HttpSearchRequest::parse(&with_size(
        "terms-service-breakdown.json",
        (MAX_NESTED_BUCKETS / 3) as u64 + 1,
    ))
    .unwrap();
    let (rejected, counts) = Counters::scope(search_http_response(
        "idx",
        view.searcher(),
        view.timestamp(),
        &request,
    ))
    .await;
    let e = rejected.expect_err("size 3334 × 3 planned buckets exceeds nested cap");
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("10002"), "{e}");
    assert!(e.reason.contains("3334 × inner grid 3"), "{e}");
    assert!(e.reason.contains(&MAX_NESTED_BUCKETS.to_string()), "{e}");
    assert_eq!(counts.total_requests(), 0, "{counts:?}");
    assert_eq!(counts.rounds(), 0, "{counts:?}");

    // Postings range accounting and exact request-wide cap boundary across segments.
    let request = HttpSearchRequest::parse(&fixture_msearch_request("terms-only.json")).unwrap();
    let terms_req = request.terms().unwrap();
    let (prepared, _) = Counters::scope(terms::prepare(
        view.searcher(),
        view.timestamp(),
        terms_req,
        &request.request().query,
    ))
    .await;
    let prepared = prepared.unwrap();
    let stats = prepared.stats().clone();
    assert_eq!(stats.candidate_terms, 3);
    assert_eq!(stats.segments, 3);
    assert_eq!(stats.postings_terms, 5);
    assert_eq!(stats.postings_bytes, 7, "{stats:?}");
    assert_eq!(
        stats.postings_range_bytes, 7,
        "contiguous range accounting: {stats:?}"
    );
    assert!(stats.prepared_structure_bytes > 0, "{stats:?}");
    assert_eq!(stats.postings_range_cap_bytes, MAX_POSTINGS_WARM_BYTES);

    let exact = stats.postings_range_bytes;
    let (ok, _) = Counters::scope(terms::prepare_with_postings_limit(
        view.searcher(),
        view.timestamp(),
        terms_req,
        &request.request().query,
        exact,
    ))
    .await;
    let ok = ok.expect("range bytes exactly at the cap are accepted");
    assert_eq!(ok.stats().postings_range_bytes, exact);

    for limit in [exact.saturating_sub(1), 0] {
        let (rejected, counts) = Counters::scope(terms::prepare_with_postings_limit(
            view.searcher(),
            view.timestamp(),
            terms_req,
            &request.request().query,
            limit,
        ))
        .await;
        let e = rejected.expect_err("range bytes over the cap are rejected");
        assert_eq!(e.status, 400, "limit {limit}: {e}");
        assert_eq!(e.kind, "illegal_argument_exception", "limit {limit}: {e}");
        assert!(e.reason.contains(&exact.to_string()), "limit {limit}: {e}");
        assert!(e.reason.contains(&limit.to_string()), "limit {limit}: {e}");
        assert_eq!(counts.total_requests(), 0, "limit {limit}: {counts:?}");
        assert_eq!(counts.rounds(), 0, "limit {limit}: {counts:?}");
    }
}

fn distinct_container_docs(start: usize, count: usize, total_values: usize) -> Vec<Doc> {
    (0..count)
        .map(|j| {
            let i = start + j;
            let value = format!("c{:05}", i % total_values);
            Doc {
                id: format!("distinct-{i}"),
                title: "checkout".to_string(),
                body: "distinct attribute row".to_string(),
                url: None,
                fields: BTreeMap::from([("container".to_string(), Attr::Str(value))]),
                timestamp: Some(TS_BASE_MS + ((i as i64 * 6) % 180_000)),
            }
        })
        .collect()
}

/// The union of distinct string attribute values across segments is bounded by
/// `MAX_CANDIDATE_TERMS`: exactly 10,000 accepted with exact counts and
/// `sum_other_doc_count`; the 10,001st value is rejected explicitly during dictionary
/// enumeration, before postings warm or the synchronous collection step.
#[tokio::test(flavor = "multi_thread")]
async fn terms_candidate_cap_boundary_rejects_the_10001st_value() {
    let body = fixture_msearch_request("terms-only.json");
    let request = HttpSearchRequest::parse(&body).unwrap();

    // Exactly 10,000 distinct values across three segments: accepted.
    let accepted_fixture = TsFixture::build_segments(
        vec![
            distinct_container_docs(0, 3_334, MAX_CANDIDATE_TERMS),
            distinct_container_docs(3_334, 3_333, MAX_CANDIDATE_TERMS),
            distinct_container_docs(6_667, 3_333, MAX_CANDIDATE_TERMS),
        ],
        &[],
    )
    .await;
    let reader = open_ts(&accepted_fixture).await;
    let view = reader.view();
    let (resp, _counts) = Counters::scope(search_http_response(
        "idx",
        view.searcher(),
        view.timestamp(),
        &request,
    ))
    .await;
    let resp = resp.expect("exactly 10,000 candidate terms is accepted");
    let stats = resp.terms_stats().unwrap();
    assert_eq!(stats.candidate_terms, MAX_CANDIDATE_TERMS);
    assert_eq!(stats.segments, 3);
    assert_eq!(stats.postings_terms, MAX_CANDIDATE_TERMS);
    let value = resp.to_json();
    let buckets = value["aggregations"]["3"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 10);
    assert_eq!(buckets[0]["key"], "c09999");
    assert_eq!(buckets[0]["doc_count"], 1);
    assert_eq!(
        value["aggregations"]["3"]["sum_other_doc_count"],
        (MAX_CANDIDATE_TERMS - 10) as u64
    );
    assert_eq!(value["aggregations"]["3"]["doc_count_error_upper_bound"], 0);
    assert_eq!(value["hits"]["total"]["value"], MAX_CANDIDATE_TERMS as u64);

    // 10,001 distinct values across three segments: rejected while enumerating the
    // dictionary, before the postings range warm and before collection.
    let over_fixture = TsFixture::build_segments(
        vec![
            distinct_container_docs(0, 3_334, MAX_CANDIDATE_TERMS + 1),
            distinct_container_docs(3_334, 3_334, MAX_CANDIDATE_TERMS + 1),
            distinct_container_docs(6_668, 3_333, MAX_CANDIDATE_TERMS + 1),
        ],
        &[],
    )
    .await;
    let reader = open_ts(&over_fixture).await;
    let view = reader.view();
    let (rejected, counts) = Counters::scope(search_http_response(
        "idx",
        view.searcher(),
        view.timestamp(),
        &request,
    ))
    .await;
    let e = rejected.expect_err("10,001 candidate terms exceeds the cap");
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("10001"), "{e}");
    assert!(e.reason.contains(&MAX_CANDIDATE_TERMS.to_string()), "{e}");
    assert!(
        counts.rounds() <= 1,
        "rejection must not warm the postings range or base query: {counts:?}"
    );
}

/// The `aggregations` alias parses a terms aggregation like `aggs`, and existing
/// date-histogram requests keep byte-identical serialization through both the public
/// `Response` path and the additive response path used by HTTP.
#[tokio::test(flavor = "multi_thread")]
async fn terms_aggregations_alias_and_date_histogram_wire_compatibility() {
    let aliased = json!({
        "aggregations": {"3": {"terms": {
            "field": "container",
            "size": 10,
            "order": {"_key": "desc"},
            "min_doc_count": 1,
        }}},
        "size": 0,
    });
    let parsed = HttpSearchRequest::parse(&aliased).unwrap();
    assert_eq!(parsed.terms().unwrap().name, "3");
    assert!(parsed.request().aggs.is_none());

    let f = checkout_fixture().await;
    let r = open_ts(&f).await;
    let view = r.view();
    let body = fixture_msearch_request("count-panel.json");
    let request = HttpSearchRequest::parse(&body).unwrap();
    let public_request = Request::parse(&body).unwrap();
    assert_eq!(request.request(), &public_request);
    let hist = request
        .request()
        .aggs
        .as_ref()
        .expect("count-panel date_histogram");
    assert_eq!(hist.name, "2");
    assert!(request.terms().is_none());

    let public = view.search_dsl(&public_request).await.unwrap();
    assert!(public.aggregations.is_some());
    let additive = search_http_response("idx", view.searcher(), view.timestamp(), &request)
        .await
        .unwrap();
    assert!(additive.terms_stats().is_none());
    let mut public_json = serde_json::to_value(&public).unwrap();
    public_json.as_object_mut().unwrap().remove("took");
    let mut got = additive.to_json();
    got.as_object_mut().unwrap().remove("took");
    assert_eq!(got, public_json);

    let expected = fixture_msearch_response("count-panel.json");
    let mut want = expected;
    want.as_object_mut().unwrap().remove("took");
    want.as_object_mut().unwrap().remove("status");
    assert_eq!(got, want);
}

// ---------------------------------------------------------------------------------------
// Bounded trailing-prefix wildcard query_string (#43)

/// The twelve-document wildcard corpus from `engg/grafana/stack/seed/wildcard-seed.ndjson`:
/// `(id, epoch_ms, title, body, service)`.
const WILDCARD_CORPUS: [(&str, i64, &str, &str, &str); 12] = [
    (
        "http-lower",
        1_797_768_000_000,
        "HttpService",
        "http request handled",
        "edge",
    ),
    (
        "other",
        1_797_768_005_000,
        "Other",
        "database connection timeout",
        "db",
    ),
    (
        "http-camel",
        1_797_768_030_000,
        "Service",
        "HttpClient opened a connection",
        "edge",
    ),
    (
        "http-upper",
        1_797_768_060_000,
        "HTTP",
        "HTTP request retried",
        "edge",
    ),
    (
        "http-standalone",
        1_797_768_090_000,
        "Service",
        "Http response completed",
        "edge",
    ),
    (
        "https-lower",
        1_797_768_120_000,
        "Service",
        "https endpoint exposed",
        "edge",
    ),
    (
        "myhttp-camel",
        1_797_768_150_000,
        "Service",
        "MyHttpClient wrapper in use",
        "edge",
    ),
    (
        "http-split",
        1_797_768_170_000,
        "Service",
        "Http.Client and Http-Server names",
        "edge",
    ),
    (
        "httpclient-lower",
        1_797_768_179_999,
        "Service",
        "httpclient raw token",
        "edge",
    ),
    (
        "http-title-only",
        1_797_768_020_000,
        "HttpOnly",
        "control record starting here",
        "edge",
    ),
    (
        "http-title-lower-only",
        1_797_768_025_000,
        "httpOnly",
        "control record lower title",
        "edge",
    ),
    (
        "http-title-upper-only",
        1_797_768_050_000,
        "HTTP",
        "control record upper title",
        "edge",
    ),
];

fn wildcard_doc(id: &str, ts: i64, title: &str, body: &str, service: &str) -> Doc {
    Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::from([
            ("id".to_string(), Attr::Str(id.to_string())),
            ("service".to_string(), Attr::Str(service.to_string())),
        ]),
        timestamp: Some(ts),
    }
}

/// Fillers per segment keep segment files above one 16 KiB block so cold queries read storage.
const WILDCARD_FILLERS_PER_SEGMENT: usize = 200;

/// Three segments of the wildcard corpus, preserving the seed's timestamps, with non-matching
/// filler documents like `grafana_fixture` so cold queries fetch blocks during warm-up.
async fn wildcard_fixture() -> TsFixture {
    let mut it = WILDCARD_CORPUS
        .into_iter()
        .map(|(id, ts, title, body, service)| wildcard_doc(id, ts, title, body, service));
    let mut segs = vec![
        it.by_ref().take(4).collect::<Vec<_>>(),
        it.by_ref().take(4).collect::<Vec<_>>(),
        it.by_ref().collect::<Vec<_>>(),
    ];
    for (n, seg) in segs.iter_mut().enumerate() {
        for i in 0..WILDCARD_FILLERS_PER_SEGMENT {
            let id = format!("filler-{n}-{i}");
            let body = (0..20)
                .map(|j| format!("u{}x{}x{j}", n, i))
                .collect::<Vec<_>>()
                .join(" ");
            seg.push(Doc {
                id,
                title: "filler".to_string(),
                body,
                url: None,
                fields: BTreeMap::new(),
                timestamp: Some(TS_BASE_MS + (i as i64) * 50 + n as i64),
            });
        }
    }
    TsFixture::build_segments(segs, &[]).await
}

/// Spock's legacy analyzer lowercases both `title` and `body`, so `Http*` matches the
/// title-only controls that stock's keyword `title` excluded (`HttpOnly`, `httpOnly`, `HTTP`).
const WILDCARD_FULL_IDS: [&str; 10] = [
    "httpclient-lower",
    "http-split",
    "https-lower",
    "http-standalone",
    "http-upper",
    "http-title-upper-only",
    "http-camel",
    "http-title-lower-only",
    "http-title-only",
    "http-lower",
];

const WILDCARD_BODY_IDS: [&str; 7] = [
    "httpclient-lower",
    "http-split",
    "https-lower",
    "http-standalone",
    "http-upper",
    "http-camel",
    "http-lower",
];

const WILDCARD_TITLE_IDS: [&str; 5] = [
    "http-upper",
    "http-title-upper-only",
    "http-title-lower-only",
    "http-title-only",
    "http-lower",
];

fn wildcard_request(query: &str) -> Value {
    let mut body = fixture_request_body("wildcard-http-star.json");
    body["query"]["bool"]["filter"][1]["query_string"]["query"] = json!(query);
    body
}

fn wildcard_hits_by_id(fixture: &Value) -> BTreeMap<String, Value> {
    fixture["exchanges"][0]["response"]["body"]["responses"][0]["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| (hit["_id"].as_str().unwrap().to_string(), hit.clone()))
        .collect()
}

/// Replays the captured Grafana `Http*` request on Spock's analyzed `title`/`body` corpus,
/// pins the Spock expected hit IDs, sort/fields/source and 1m buckets, and verifies body/title
/// scopes, camelCase analysis, nested-bool plan collection, zero sync reads and warm repeats.
#[tokio::test(flavor = "multi_thread")]
async fn wildcard_prefix_forms_match_spock_corpus_and_buckets() {
    let f = wildcard_fixture().await;
    let reader = open_ts(&f).await;
    let captured = grafana_fixture_file("wildcard-http-star.json");
    let expected_sources = wildcard_hits_by_id(&captured);
    let request = Request::parse(&fixture_request_body("wildcard-http-star.json")).unwrap();

    let (resp, cold) = reader.search_dsl_with_counts(&request).await.unwrap();
    assert!(
        cold.rounds() >= 2,
        "cold wildcard should have dictionary and postings rounds: {cold:?}"
    );
    assert!(
        cold.total_requests() > 0,
        "cold wildcard should read storage: {cold:?}"
    );
    assert_eq!(
        ids(&resp),
        WILDCARD_FULL_IDS,
        "Spock lowercased title controls match Http*"
    );
    assert_eq!(resp.hits.total.value, 10);
    assert_eq!(resp.hits.max_score, None);
    assert!(resp.hits.hits.iter().all(|h| h.score.is_none()));
    let value = serde_json::to_value(&resp).unwrap();
    assert_eq!(value["aggregations"], pinned_buckets("1", [5, 2, 3]));
    for (i, hit) in resp.hits.hits.iter().enumerate() {
        let id = &WILDCARD_FULL_IDS[i];
        let (_, ts, title, body, service) = WILDCARD_CORPUS
            .iter()
            .find(|(cid, ..)| cid == id)
            .unwrap_or_else(|| panic!("{id} is not in the corpus"));
        assert_eq!(
            hit.source.as_ref().unwrap(),
            &json!({
                "id": id,
                "@timestamp": ts,
                "title": title,
                "service": service,
                "body": body,
            }),
            "{id}: flattened _source"
        );
        assert_eq!(hit.sort, Some(vec![Some(*ts)]), "{id}: sort");
        let fields = serde_json::to_value(&hit.fields).unwrap();
        if let Some(expected) = expected_sources.get(*id) {
            assert_eq!(fields, expected["fields"], "{id}: fields echo");
            assert_eq!(
                serde_json::to_value(&hit.sort).unwrap(),
                expected["sort"],
                "{id}: sort"
            );
        } else {
            let formatted = match *id {
                "http-title-lower-only" => "2026-12-20T12:00:25.000Z",
                "http-title-upper-only" => "2026-12-20T12:00:50.000Z",
                other => panic!("{other}: missing expected fields echo"),
            };
            assert_eq!(
                fields,
                json!({"@timestamp": [formatted]}),
                "{id}: fields echo"
            );
        }
    }

    // Warm repeat: same hits/buckets, zero requests and zero rounds.
    let warmed = counts_ts(&f);
    let (again, repeat) = reader.search_dsl_with_counts(&request).await.unwrap();
    assert_eq!(again.hits, resp.hits);
    assert_eq!(again.aggregations, resp.aggregations);
    assert_eq!(repeat.total_requests(), 0, "warm repeat: {repeat:?}");
    assert_eq!(repeat.rounds(), 0, "warm repeat: {repeat:?}");
    assert_eq!(counts_ts(&f), warmed, "warm repeat counters");

    // Fresh reader: the async warm reads, then the sync collect step reads zero storage.
    let sync_reader = open_ts(&f).await;
    let view = sync_reader.view();
    let s = view.searcher().unwrap();
    let query = request.query.translate(s).unwrap();
    let before_warm = counts_ts(&f);
    let warmed_query = s.warm(query, 500).await.unwrap();
    let warm = counts_ts(&f).since(&before_warm);
    assert!(warm.total_requests() > 0, "cold warm: {warm:?}");
    assert!(warm.rounds() >= 1, "cold warm rounds: {warm:?}");
    let before_sync = counts_ts(&f);
    let collected = warmed_query.collect().await.unwrap();
    let sync = counts_ts(&f).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "the sync step read: {}",
        describe_counts(&sync)
    );
    assert_eq!(sync.rounds(), 0, "sync rounds: {sync:?}");
    let result = warmed_query.hits_page(collected, 0, 500).await.unwrap();
    assert_eq!(result.hits.len(), 10);

    // body:Http* excludes the title-only controls; title:Http* includes all three controls.
    let body_request = Request::parse(&wildcard_request("body:Http*")).unwrap();
    let (body_resp, _) = reader.search_dsl_with_counts(&body_request).await.unwrap();
    assert_eq!(ids(&body_resp), WILDCARD_BODY_IDS);
    assert_eq!(body_resp.hits.total.value, 7);
    assert_eq!(
        serde_json::to_value(&body_resp).unwrap()["aggregations"],
        pinned_buckets("1", [2, 2, 3])
    );
    let title_request = Request::parse(&wildcard_request("title:Http*")).unwrap();
    let (title_resp, _) = reader.search_dsl_with_counts(&title_request).await.unwrap();
    assert_eq!(ids(&title_resp), WILDCARD_TITLE_IDS);
    assert_eq!(title_resp.hits.total.value, 5);
    assert_eq!(
        serde_json::to_value(&title_resp).unwrap()["aggregations"],
        pinned_buckets("1", [4, 1, 0])
    );

    // Case is preserved into each configured analyzer, which lowercases both Spock fields.
    for query in ["HTTP*", "http*", "body:HTTP*", "title:http*"] {
        let req = Request::parse(&wildcard_request(query)).unwrap();
        let (got, _) = reader.search_dsl_with_counts(&req).await.unwrap();
        let want = if query.starts_with("body:") {
            WILDCARD_BODY_IDS.as_slice()
        } else if query.starts_with("title:") {
            WILDCARD_TITLE_IDS.as_slice()
        } else {
            WILDCARD_FULL_IDS.as_slice()
        };
        assert_eq!(ids(&got), want, "{query}");
    }

    // CamelCase is not split: Http* misses MyHttpClient, while MyHttp* finds its token.
    let my_request = Request::parse(&wildcard_request("body:MyHttp*")).unwrap();
    let (my_resp, _) = reader.search_dsl_with_counts(&my_request).await.unwrap();
    assert_eq!(ids(&my_resp), ["myhttp-camel"]);

    // Plans are collected through nested bool/filter clauses (not only top-level downcasts),
    // including multiple wildcard clauses in one bool.
    let nested = run(
        &reader,
        json!({
            "query": {"bool": {"should": [
                {"query_string": {"analyze_wildcard": true, "query": "title:Http*"}},
                {"query_string": {"analyze_wildcard": true, "query": "body:Http*"}}
            ]}},
            "size": 100
        }),
    )
    .await;
    assert_eq!(
        sorted(ids(&nested)),
        sorted(WILDCARD_FULL_IDS.iter().map(|s| s.to_string()).collect())
    );
    assert_eq!(nested.hits.total.value, 10);

    // Existing match-all and quoted phrase-prefix forms stay on the unchanged parser path.
    let all = run(
        &reader,
        json!({"query": {"query_string": {"query": "*"}}, "size": 100}),
    )
    .await;
    assert_eq!(
        all.hits.total.value,
        (12 + 3 * WILDCARD_FILLERS_PER_SEGMENT) as u64
    );
    let phrase = run(
        &reader,
        json!({"query": {"query_string": {"query": "body:\"http request\"*"}}, "size": 100}),
    )
    .await;
    assert_eq!(sorted(ids(&phrase)), ["http-lower", "http-upper"]);
}

/// Ordinary slash-bearing literals (`body:/api/v1`, bare `/api/v1` and boolean/grouped
/// compositions) route unchanged to the existing parser and warm path for either
/// `analyze_wildcard` value, matching the native parser and in-memory reference with zero
/// sync-step reads. They are not regex handling.
#[tokio::test(flavor = "multi_thread")]
async fn slash_bearing_literals_match_native_without_regex_handling() {
    use spock::format::analysis::AnalyzerConfig;

    let analyzers = AnalyzerConfig::new("raw", "raw");
    let f = Fixture::build_with(&[1], None, &analyzers, |_, _| {
        let doc = |id: &str, title: &str, body: &str| Doc {
            id: id.to_string(),
            title: title.to_string(),
            body: body.to_string(),
            url: None,
            fields: BTreeMap::new(),
            timestamp: None,
        };
        vec![
            doc("p1", "alpha", "/api/v1"),
            doc("p2", "alpha", "/api/v2"),
            doc("p3", "beta", "/api/v1"),
            doc("p4", "/api/v1", "other"),
            doc("p5", "alpha", "/api/v1/logs"),
        ]
    })
    .await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &analyzers);
    let r = open(&f).await;
    let cases = [
        ("body:/api/v1", vec!["p1", "p3"]),
        ("/api/v1", vec!["p1", "p3", "p4"]),
        ("body:/api/v1 AND title:alpha", vec!["p1"]),
        (
            "(body:/api/v1 OR body:/api/v2) AND title:alpha",
            vec!["p1", "p2"],
        ),
    ];
    for analyze_wildcard in [true, false] {
        for (q, want) in &cases {
            let dsl = json!({"query_string": {"query": q, "analyze_wildcard": analyze_wildcard}});
            let resp = check_cold_dsl(&f, &reference, &dsl, Some(q), None, 10, q).await;
            let want = sorted(want.iter().map(|s| s.to_string()).collect());
            assert_eq!(
                sorted(ids(&resp)),
                want,
                "{q}: analyze_wildcard={analyze_wildcard}"
            );
            let native = r.search(&SearchRequest::new(q, 10)).await.unwrap();
            assert_eq!(
                sorted(native.hits.iter().map(|h| h.id.clone()).collect()),
                want,
                "{q}: native analyze_wildcard={analyze_wildcard}"
            );
            assert_eq!(native.total, resp.hits.total.value, "{q}: native total");
        }
    }
}

/// Public `query::wildcard::WildcardQueryOutcome` keeps exactly the pre-change exhaustive
/// variants (`Unchanged`, `Prefix`); regex classification reuses `Prefix` instead of adding
/// a public variant, so downstream exhaustive matches keep compiling.
#[test]
fn wildcard_query_outcome_has_only_pre_change_variants_exhaustively() {
    use spock::query::wildcard::{WildcardField, WildcardQueryOutcome, classify_query_string};

    fn kind(outcome: WildcardQueryOutcome) -> (&'static str, Option<Option<&'static str>>) {
        match outcome {
            WildcardQueryOutcome::Unchanged => ("unchanged", None),
            WildcardQueryOutcome::Prefix(parsed) => {
                let field = parsed.field.map(|f| match f {
                    WildcardField::Title => "title",
                    WildcardField::Body => "body",
                });
                ("prefix", Some(field))
            }
        }
    }

    assert_eq!(
        kind(classify_query_string("a OR b", true).unwrap()),
        ("unchanged", None)
    );
    assert_eq!(
        kind(classify_query_string("Http*", true).unwrap()),
        ("prefix", Some(None))
    );
    let regex = classify_query_string("/Http.*/", true).unwrap();
    assert_eq!(kind(regex.clone()), ("prefix", Some(None)));
    match regex {
        WildcardQueryOutcome::Unchanged => panic!("regex should classify as Prefix"),
        WildcardQueryOutcome::Prefix(parsed) => {
            assert_eq!(parsed.field, None);
            assert_eq!(parsed.prefix, "Http");
        }
    }
    assert_eq!(
        kind(classify_query_string("body:/api/v1", true).unwrap()),
        ("unchanged", None)
    );
}

/// Every rejected wildcard/regex shape is an explicit 400 before any store read, including
/// nested bool/filter placements and all field/size/character/composition rejections.
#[tokio::test(flavor = "multi_thread")]
async fn wildcard_rejects_bad_shapes_before_any_store_read() {
    let f = wildcard_fixture().await;
    let reader = open_ts(&f).await;
    let view = reader.view();

    let empty = validate_prefix("").unwrap_err();
    assert_eq!(empty.status, 400);
    assert_eq!(empty.kind, "illegal_argument_exception");
    assert!(empty.reason.contains("empty"), "{empty}");

    let long = format!("{}*", "a".repeat(MAX_WILDCARD_PREFIX_BYTES + 1));
    let multibyte = format!("{}*", "é".repeat(129));
    let cases: Vec<(String, bool, &str)> = vec![
        ("Http*".into(), false, "analyze_wildcard"),
        ("body:Http*".into(), false, "analyze_wildcard"),
        ("title:Http*".into(), false, "analyze_wildcard"),
        ("*Http".into(), true, "wildcard"),
        ("H*ttp".into(), true, "wildcard"),
        ("Http*Service".into(), true, "wildcard"),
        ("Http**".into(), true, "wildcard"),
        ("H?ttp".into(), true, "wildcard"),
        ("Http* Service".into(), true, "wildcard"),
        ("Http* AND error".into(), true, "wildcard"),
        ("error AND body:Http*".into(), true, "wildcard"),
        ("body:\"running sh\"* AND Http*".into(), true, "wildcard"),
        ("_id:Http*".into(), true, "_id"),
        ("attrs.key:Http*".into(), true, "attrs.key"),
        ("attrs:Http*".into(), true, "attrs"),
        ("@timestamp:Http*".into(), true, "@timestamp"),
        ("unknown:Http*".into(), true, "unknown"),
        ("service:Http*".into(), true, "service"),
        ("title:Http* AND body:x".into(), true, "wildcard"),
        ("Http* OR Other*".into(), true, "wildcard"),
        ("Http*^2".into(), true, "wildcard"),
        ("-Http*".into(), true, "wildcard"),
        ("+Http*".into(), true, "wildcard"),
        ("(Http*)".into(), true, "wildcard"),
        ("title:(Http*)".into(), true, "wildcard"),
        ("body:Http* AND title:x".into(), true, "wildcard"),
        ("Http\\*".into(), true, "wildcard"),
        ("body: Http*".into(), true, "whitespace"),
        ("body:Http.Client*".into(), true, "exactly one token"),
        ("body:http-client*".into(), true, "unsupported character"),
        ("body:...*".into(), true, "0 tokens"),
        ("body:Http_Client*".into(), true, "exactly one token"),
        ("title:IN [w1 w2*] AND body:Http*".into(), true, "wildcard"),
        ("Http* AND title:[w* TO w9]".into(), true, "wildcard"),
        (long, true, "more than the maximum"),
        (multibyte, true, "more than the maximum"),
    ];

    for (query, analyze_wildcard, needle) in cases {
        let body = json!({
            "query": {"query_string": {"analyze_wildcard": analyze_wildcard, "query": query}},
            "size": 10
        });
        let request = Request::parse(&body).unwrap();
        let before = counts_ts(&f);
        let (result, counts) = Counters::scope(view.search_dsl(&request)).await;
        let err = result.expect_err(&format!("{query:?} should reject"));
        assert_eq!(err.status, 400, "{query:?}: {err}");
        assert_eq!(err.kind, "illegal_argument_exception", "{query:?}: {err}");
        assert!(
            err.reason.contains(needle),
            "{query:?}: reason {:?} missing {needle:?}",
            err.reason
        );
        assert_eq!(counts.total_requests(), 0, "{query:?}: {counts:?}");
        assert_eq!(counts.rounds(), 0, "{query:?}: {counts:?}");
        assert_eq!(counts_ts(&f), before, "{query:?}: storage counters changed");
    }

    // Nested bool/filter rejections are also pre-read.
    for body in [
        json!({"query": {"bool": {"filter": [
            {"query_string": {"analyze_wildcard": true, "query": "body:Http* AND title:x"}}
        ]}}}),
        json!({"query": {"bool": {"must": [
            {"query_string": {"analyze_wildcard": false, "query": "Http*"}}
        ]}}}),
    ] {
        let request = Request::parse(&body).unwrap();
        let before = counts_ts(&f);
        let (result, counts) = Counters::scope(view.search_dsl(&request)).await;
        let err = result.expect_err("nested bad wildcard should reject");
        assert_eq!(err.status, 400, "{body}: {err}");
        assert_eq!(err.kind, "illegal_argument_exception", "{body}: {err}");
        assert_eq!(counts.total_requests(), 0, "{body}: {counts:?}");
        assert_eq!(counts.rounds(), 0, "{body}: {counts:?}");
        assert_eq!(counts_ts(&f), before, "{body}: storage counters changed");
    }
}

/// The captured Grafana `/Http.*/` request replays on Spock's analyzed `title`/`body` corpus
/// with the same Spock expected IDs and 1m buckets as `Http*`, including title controls,
/// excluding `myhttp-camel`/`other`, with warm-repeat and sync-collect zero reads.
#[tokio::test(flavor = "multi_thread")]
async fn regex_prefix_equivalent_forms_match_spock_corpus_and_buckets() {
    let f = wildcard_fixture().await;
    let reader = open_ts(&f).await;
    let captured = grafana_fixture_file("wildcard-regex-http-dot-star.json");
    let expected_sources = wildcard_hits_by_id(&captured);
    let request =
        Request::parse(&fixture_request_body("wildcard-regex-http-dot-star.json")).unwrap();

    let (resp, cold) = reader.search_dsl_with_counts(&request).await.unwrap();
    assert!(
        cold.rounds() >= 2,
        "cold regex wildcard should have dictionary and postings rounds: {cold:?}"
    );
    assert!(
        cold.total_requests() > 0,
        "cold regex wildcard should read storage: {cold:?}"
    );
    assert_eq!(ids(&resp), WILDCARD_FULL_IDS);
    assert_eq!(resp.hits.total.value, 10);
    assert_eq!(resp.hits.max_score, None);
    assert!(resp.hits.hits.iter().all(|h| h.score.is_none()));
    let value = serde_json::to_value(&resp).unwrap();
    assert_eq!(value["aggregations"], pinned_buckets("1", [5, 2, 3]));
    for (i, hit) in resp.hits.hits.iter().enumerate() {
        let id = &WILDCARD_FULL_IDS[i];
        let (_, ts, title, body, service) = WILDCARD_CORPUS
            .iter()
            .find(|(cid, ..)| cid == id)
            .unwrap_or_else(|| panic!("{id} is not in the corpus"));
        assert_eq!(
            hit.source.as_ref().unwrap(),
            &json!({
                "id": id,
                "@timestamp": ts,
                "title": title,
                "service": service,
                "body": body,
            }),
            "{id}: flattened _source"
        );
        assert_eq!(hit.sort, Some(vec![Some(*ts)]), "{id}: sort");
        let fields = serde_json::to_value(&hit.fields).unwrap();
        if let Some(expected) = expected_sources.get(*id) {
            assert_eq!(fields, expected["fields"], "{id}: fields echo");
            assert_eq!(
                serde_json::to_value(&hit.sort).unwrap(),
                expected["sort"],
                "{id}: sort"
            );
        } else {
            let formatted = match *id {
                "http-title-lower-only" => "2026-12-20T12:00:25.000Z",
                "http-title-upper-only" => "2026-12-20T12:00:50.000Z",
                other => panic!("{other}: missing expected fields echo"),
            };
            assert_eq!(
                fields,
                json!({"@timestamp": [formatted]}),
                "{id}: fields echo"
            );
        }
    }
    for included in [
        "http-title-only",
        "http-title-lower-only",
        "http-title-upper-only",
        "http-camel",
        "https-lower",
    ] {
        assert!(WILDCARD_FULL_IDS.contains(&included), "{included}");
    }
    for excluded in ["other", "myhttp-camel"] {
        assert!(!WILDCARD_FULL_IDS.contains(&excluded), "{excluded}");
    }

    // Warm repeat: same hits/buckets, zero requests and zero rounds.
    let warmed = counts_ts(&f);
    let (again, repeat) = reader.search_dsl_with_counts(&request).await.unwrap();
    assert_eq!(again.hits, resp.hits);
    assert_eq!(again.aggregations, resp.aggregations);
    assert_eq!(repeat.total_requests(), 0, "warm repeat: {repeat:?}");
    assert_eq!(repeat.rounds(), 0, "warm repeat: {repeat:?}");
    assert_eq!(counts_ts(&f), warmed, "warm repeat counters");

    // Fresh reader: async warm reads, then the sync collect step reads zero storage.
    let sync_reader = open_ts(&f).await;
    let view = sync_reader.view();
    let s = view.searcher().unwrap();
    let query = request.query.translate(s).unwrap();
    let before_warm = counts_ts(&f);
    let warmed_query = s.warm(query, 500).await.unwrap();
    let warm = counts_ts(&f).since(&before_warm);
    assert!(warm.total_requests() > 0, "cold warm: {warm:?}");
    assert!(warm.rounds() >= 1, "cold warm rounds: {warm:?}");
    let before_sync = counts_ts(&f);
    let collected = warmed_query.collect().await.unwrap();
    let sync = counts_ts(&f).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "the sync step read: {}",
        describe_counts(&sync)
    );
    assert_eq!(sync.rounds(), 0, "sync rounds: {sync:?}");
    let result = warmed_query.hits_page(collected, 0, 500).await.unwrap();
    assert_eq!(result.hits.len(), 10);

    // body:/Http.*/ excludes title-only controls; title:/Http.*/ includes all three controls.
    let body_request = Request::parse(&wildcard_request("body:/Http.*/")).unwrap();
    let (body_resp, _) = reader.search_dsl_with_counts(&body_request).await.unwrap();
    assert_eq!(ids(&body_resp), WILDCARD_BODY_IDS);
    assert_eq!(body_resp.hits.total.value, 7);
    assert_eq!(
        serde_json::to_value(&body_resp).unwrap()["aggregations"],
        pinned_buckets("1", [2, 2, 3])
    );
    let title_request = Request::parse(&wildcard_request("title:/Http.*/")).unwrap();
    let (title_resp, _) = reader.search_dsl_with_counts(&title_request).await.unwrap();
    assert_eq!(ids(&title_resp), WILDCARD_TITLE_IDS);
    assert_eq!(title_resp.hits.total.value, 5);
    assert_eq!(
        serde_json::to_value(&title_resp).unwrap()["aggregations"],
        pinned_buckets("1", [4, 1, 0])
    );

    // Case is preserved into each configured analyzer, which lowercases both Spock fields.
    for query in [
        "/HTTP.*/",
        "/http.*/",
        "body:/HTTP.*/",
        "title:/http.*/",
        "body:/http.*/",
    ] {
        let req = Request::parse(&wildcard_request(query)).unwrap();
        let (got, _) = reader.search_dsl_with_counts(&req).await.unwrap();
        let want = if query.starts_with("body:") {
            WILDCARD_BODY_IDS.as_slice()
        } else if query.starts_with("title:") {
            WILDCARD_TITLE_IDS.as_slice()
        } else {
            WILDCARD_FULL_IDS.as_slice()
        };
        assert_eq!(ids(&got), want, "{query}");
    }

    // CamelCase is not split: HttpClient matches httpclient, MyHttpClient only via myhttp.
    let my_request = Request::parse(&wildcard_request("body:/MyHttp.*/")).unwrap();
    let (my_resp, _) = reader.search_dsl_with_counts(&my_request).await.unwrap();
    assert_eq!(ids(&my_resp), ["myhttp-camel"]);
    let client_request = Request::parse(&wildcard_request("body:/HttpClient.*/")).unwrap();
    let (client_resp, _) = reader
        .search_dsl_with_counts(&client_request)
        .await
        .unwrap();
    assert_eq!(ids(&client_resp), ["httpclient-lower", "http-camel"]);
}

/// Mixed raw/default analyzers keep regex matching per field: raw title is case-sensitive
/// while default body lowercases, and each field's analyzer decides the matched terms.
#[tokio::test(flavor = "multi_thread")]
async fn regex_prefix_uses_each_field_configured_analyzer() {
    use spock::format::analysis::AnalyzerConfig;

    let doc = |id: &str, title: &str, body: &str| Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::new(),
        timestamp: None,
    };
    let f = Fixture::build_with(
        &[1],
        None,
        &AnalyzerConfig::new("raw", "default-v1"),
        |_, _| {
            vec![
                doc("raw-upper", "HttpService", "other body"),
                doc("raw-lower", "httpService", "other body"),
                doc("body-upper", "Other title", "Http request"),
                doc("body-lower", "Other title", "http request"),
            ]
        },
    )
    .await;
    let r = open(&f).await;
    let query = |q: &str| {
        json!({
            "query": {"query_string": {"analyze_wildcard": true, "query": q}},
            "size": 10
        })
    };
    let full = run(&r, query("/Http.*/")).await;
    assert_eq!(
        sorted(ids(&full)),
        sorted(vec![
            "raw-upper".to_string(),
            "body-upper".to_string(),
            "body-lower".to_string()
        ])
    );
    assert_eq!(full.hits.total.value, 3);
    assert_eq!(
        sorted(ids(&run(&r, query("title:/Http.*/")).await)),
        ["raw-upper"]
    );
    assert_eq!(
        sorted(ids(&run(&r, query("body:/Http.*/")).await)),
        sorted(vec!["body-upper".to_string(), "body-lower".to_string()])
    );
    assert_eq!(
        sorted(ids(&run(&r, query("title:/http.*/")).await)),
        ["raw-lower"]
    );
}

/// Unsupported regex forms, patterns, fields, compositions and disabled `analyze_wildcard`
/// reject as explicit 400 `illegal_argument_exception` before any storage read or round.
#[tokio::test(flavor = "multi_thread")]
async fn regex_rejects_unsupported_forms_before_any_store_read() {
    let f = wildcard_fixture().await;
    let reader = open_ts(&f).await;
    let view = reader.view();

    let long = format!("/{}.*/", "a".repeat(MAX_WILDCARD_PREFIX_BYTES + 1));
    let multibyte = format!("/{}.*/", "é".repeat(129));
    let mut cases: Vec<(String, bool, &str)> = vec![
        ("/Http.*/".into(), false, "analyze_wildcard"),
        ("body:/Http.*/".into(), false, "analyze_wildcard"),
        ("title:/Http.*/".into(), false, "analyze_wildcard"),
        ("/.*/".into(), true, "regex"),
        ("/Http/".into(), true, "regex"),
        ("//".into(), true, "regex"),
        ("/Http.+/".into(), true, "regex"),
        ("/Http[0-9].*/".into(), true, "regex"),
        ("/Http(Client|Server).*/".into(), true, "regex"),
        ("/H.*p.*/".into(), true, "regex"),
        ("/.*Http.*/".into(), true, "regex"),
        ("/^Http.*$/".into(), true, "regex"),
        ("/Http.*/i".into(), true, "regex"),
        ("/(?i)Http.*/".into(), true, "regex"),
        ("/Http\\.*/".into(), true, "regex"),
        ("/Http\\/.*/".into(), true, "regex"),
        ("/Http.Client.*/".into(), true, "regex"),
        ("body:/Http.Client.*/".into(), true, "regex"),
        ("body:/Http|.*/".into(), true, "regex"),
        ("body:/Http+.*/".into(), true, "regex"),
        ("body:/Http?.*/".into(), true, "regex"),
        ("body:/Http{.*/".into(), true, "regex"),
        ("body:/Http$.*/".into(), true, "regex"),
        ("body:/Http*.*/".into(), true, "regex"),
        ("body:/Http Client.*/".into(), true, "regex"),
        ("body:/Http\n.*/".into(), true, "regex"),
        ("body:/Http_Client.*/".into(), true, "exactly one token"),
        ("body:/...*/".into(), true, "regex"),
        ("body:/Http.*/ AND title:x".into(), true, "regex"),
        ("body:/Http.*/ OR body:other".into(), true, "regex"),
        ("(body:/Http.*/)".into(), true, "regex"),
        ("body:/Http.*/^2".into(), true, "regex"),
        ("-body:/Http.*/".into(), true, "regex"),
        ("+body:/Http.*/".into(), true, "regex"),
        ("body:/Http.*/ error".into(), true, "regex"),
        ("/Http.*/ AND error".into(), true, "regex"),
        ("body:/Http.*/ AND title:x".into(), true, "regex"),
        ("body:/Http.*/ AND NOT body:shuttle".into(), true, "regex"),
        ("title:(/Http.*/)".into(), true, "regex"),
        ("body: /Http.*/".into(), true, "regex"),
        ("/Http.*".into(), true, "regex"),
        ("body:/Http.*".into(), true, "regex"),
        ("body:/Http.*/i".into(), true, "regex"),
        ("_id:/Http.*/".into(), true, "_id"),
        ("attrs.key:/Http.*/".into(), true, "attrs.key"),
        ("attrs:/Http.*/".into(), true, "attrs"),
        ("@timestamp:/Http.*/".into(), true, "@timestamp"),
        ("unknown:/Http.*/".into(), true, "unknown"),
        ("service:/Http.*/".into(), true, "service"),
    ];
    cases.push((long, true, "256"));
    cases.push((multibyte, true, "256"));

    for (query, analyze_wildcard, needle) in cases {
        let body = json!({
            "query": {"query_string": {"analyze_wildcard": analyze_wildcard, "query": query}},
            "size": 10
        });
        let request = Request::parse(&body).unwrap();
        let before = counts_ts(&f);
        let (result, counts) = Counters::scope(view.search_dsl(&request)).await;
        let err = result.expect_err(&format!("{query:?} should reject"));
        assert_eq!(err.status, 400, "{query:?}: {err}");
        assert_eq!(err.kind, "illegal_argument_exception", "{query:?}: {err}");
        assert!(
            err.reason.contains("regex"),
            "{query:?}: reason {:?} missing regex",
            err.reason
        );
        assert!(
            err.reason.contains(needle),
            "{query:?}: reason {:?} missing {needle:?}",
            err.reason
        );
        assert_eq!(counts.total_requests(), 0, "{query:?}: {counts:?}");
        assert_eq!(counts.rounds(), 0, "{query:?}: {counts:?}");
        assert_eq!(counts_ts(&f), before, "{query:?}: storage counters changed");
    }

    // Nested bool/filter rejections are also pre-read.
    for body in [
        json!({"query": {"bool": {"filter": [
            {"query_string": {"analyze_wildcard": true, "query": "body:/Http.*/ AND title:x"}}
        ]}}}),
        json!({"query": {"bool": {"must": [
            {"query_string": {"analyze_wildcard": false, "query": "/Http.*/"}}
        ]}}}),
    ] {
        let request = Request::parse(&body).unwrap();
        let before = counts_ts(&f);
        let (result, counts) = Counters::scope(view.search_dsl(&request)).await;
        let err = result.expect_err("nested bad regex should reject");
        assert_eq!(err.status, 400, "{body}: {err}");
        assert_eq!(err.kind, "illegal_argument_exception", "{body}: {err}");
        assert!(err.reason.contains("regex"), "{body}: {err}");
        assert_eq!(counts.total_requests(), 0, "{body}: {counts:?}");
        assert_eq!(counts.rounds(), 0, "{body}: {counts:?}");
        assert_eq!(counts_ts(&f), before, "{body}: storage counters changed");
    }
}

/// Regex prefix expansion shares the exact 1,000 matching dictionary-entry cap summed across
/// fields and segments: exactly 1,000 accepted, 1,001 rejected during dictionary enumeration
/// before postings or range warming with the limit, field and prefix named.
#[tokio::test(flavor = "multi_thread")]
async fn regex_prefix_cap_is_exact_across_fields_and_segments() {
    assert_eq!(MAX_WILDCARD_PREFIX_TERMS, 1_000);
    let accepted_fixture = prefix_cap_fixture(MAX_WILDCARD_PREFIX_TERMS, 600).await;
    let reader = open_ts(&accepted_fixture).await;
    let query_terms = |q: &str| {
        Request::parse(&json!({
            "query": {"query_string": {"analyze_wildcard": true, "query": q}},
            "size": 10
        }))
        .unwrap()
    };
    let (resp, counts) = reader
        .search_dsl_with_counts(&query_terms("/P.*/"))
        .await
        .unwrap();
    assert_eq!(resp.hits.total.value, MAX_WILDCARD_PREFIX_TERMS as u64);
    assert!(counts.total_requests() > 0, "{counts:?}");
    assert!(
        counts.rounds() >= 2,
        "accepted regex warm rounds: {counts:?}"
    );
    let (titles, _) = reader
        .search_dsl_with_counts(&query_terms("title:/P.*/"))
        .await
        .unwrap();
    assert_eq!(titles.hits.total.value, 600);
    let (bodies, _) = reader
        .search_dsl_with_counts(&query_terms("body:/P.*/"))
        .await
        .unwrap();
    assert_eq!(bodies.hits.total.value, 400);

    let over_fixture = prefix_cap_fixture(MAX_WILDCARD_PREFIX_TERMS + 1, 600).await;
    let over_reader = open_ts(&over_fixture).await;
    let view = over_reader.view();
    let (rejected, counts) = Counters::scope(view.search_dsl(&query_terms("/P.*/"))).await;
    let err = rejected.expect_err("1,001 matching dictionary entries exceeds the cap");
    assert_eq!(err.status, 400, "{err}");
    assert_eq!(err.kind, "illegal_argument_exception", "{err}");
    assert!(err.reason.contains("1000"), "{err}");
    assert!(err.reason.contains("\"P\""), "{err}");
    assert!(err.reason.contains("field [body]"), "{err}");
    assert!(
        counts.rounds() <= 1,
        "overflow must stop in the dictionary round before postings/range warm: {counts:?}"
    );

    let (title_ok, title_counts) =
        Counters::scope(view.search_dsl(&query_terms("title:/P.*/"))).await;
    assert_eq!(title_ok.unwrap().hits.total.value, 600);
    assert!(
        title_counts.rounds() >= 2,
        "accepted title regex warms postings: {title_counts:?}"
    );

    let nested = Request::parse(&json!({
        "query": {"bool": {"filter": [
            {"query_string": {"analyze_wildcard": true, "query": "/P.*/"}}
        ]}},
        "size": 10
    }))
    .unwrap();
    let (nested_rejected, nested_counts) = Counters::scope(view.search_dsl(&nested)).await;
    let err = nested_rejected.expect_err("nested overflow rejects");
    assert_eq!(err.status, 400, "{err}");
    assert_eq!(err.kind, "illegal_argument_exception", "{err}");
    assert!(nested_counts.rounds() <= 1, "{nested_counts:?}");

    let http_request = HttpSearchRequest::parse(&json!({
        "query": {"query_string": {"analyze_wildcard": true, "query": "/P.*/"}},
        "size": 0
    }))
    .unwrap();
    let (http_rejected, http_counts) = Counters::scope(search_http_response(
        "idx",
        view.searcher(),
        view.timestamp(),
        &http_request,
    ))
    .await;
    let err = http_rejected.expect_err("HTTP overflow rejects");
    assert_eq!(err.status, 400, "{err}");
    assert_eq!(err.kind, "illegal_argument_exception", "{err}");
    assert!(err.reason.contains("limit 1000"), "{err}");
    assert!(http_counts.rounds() <= 1, "{http_counts:?}");
}

/// Wildcard characters inside existing `IN [...]` sets and `[...]`/`{...}` range bounds
/// stay on the existing parser path (where they tokenize away / exact-match per Tantivy
/// parity), rather than the new prefix wildcard clause; outside-bracket wildcards still reject.
#[tokio::test(flavor = "multi_thread")]
async fn query_string_in_sets_and_ranges_keep_wildcard_chars_on_existing_path() {
    let f = Fixture::build_with(
        &[1],
        None,
        &spock::format::analysis::AnalyzerConfig::legacy(),
        |_, _| {
            let probe = |id: &str, title: &str| Doc {
                id: id.to_string(),
                title: title.to_string(),
                body: "body filler".to_string(),
                url: None,
                fields: BTreeMap::new(),
                timestamp: None,
            };
            vec![
                probe("a", "w1"),
                probe("b", "w2"),
                probe("c", "w5"),
                probe("d", "w9"),
                probe("e", "x"),
            ]
        },
    )
    .await;
    let r = open(&f).await;
    let q = |query: &str, analyze_wildcard: bool| {
        json!({
            "query": {"query_string": {
                "query": query,
                "analyze_wildcard": analyze_wildcard
            }},
            "size": 10
        })
    };

    // `w2*` inside an IN set tokenizes away to exact `w2`.
    for analyze_wildcard in [true, false] {
        let in_set = run(&r, q("title:IN [w1 w2*]", analyze_wildcard)).await;
        assert_eq!(sorted(ids(&in_set)), ["a", "b"]);
        assert_eq!(in_set.hits.total.value, 2);
        // Range bound `w*` tokenizes to `w`, covering w1..w9 inclusive.
        let range = run(&r, q("title:[w* TO w9]", analyze_wildcard)).await;
        assert_eq!(sorted(ids(&range)), ["a", "b", "c", "d"]);
        assert_eq!(range.hits.total.value, 4);
        // Brace range bounds route on the existing parser path too.
        let brace = run(&r, q("title:{w* TO w9}", analyze_wildcard)).await;
        let native = r
            .search(&SearchRequest::new("title:{w* TO w9}", 10))
            .await
            .unwrap();
        assert_eq!(brace.hits.total.value, native.total);
        assert_eq!(sorted(ids(&brace)), sorted(ids_from_search(&native)));
    }

    // Existing parity check against the in-memory Tantivy reference and native parser.
    let f = Fixture::build(&[250, 150], Some(19)).await;
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    for query in ["title:IN [w1 w2*]", "title:[w* TO w9]"] {
        let dsl = json!({"query_string": {"query": query, "analyze_wildcard": true}});
        check_cold_dsl(&f, &reference, &dsl, Some(query), None, 10, query).await;
    }
}

fn ids_from_search(result: &spock::query::search::SearchResult) -> Vec<String> {
    result.hits.iter().map(|hit| hit.id.clone()).collect()
}

fn prefix_cap_docs(total: usize, title_terms: usize) -> Vec<Doc> {
    (0..total)
        .map(|i| {
            let term = format!("p{i:04}");
            let (title, body) = if i < title_terms {
                (term, "filler".to_string())
            } else {
                ("filler".to_string(), term)
            };
            Doc {
                id: format!("cap-{i}"),
                title,
                body,
                url: None,
                fields: Default::default(),
                timestamp: Some(TS_BASE_MS + i as i64),
            }
        })
        .collect()
}

async fn prefix_cap_fixture(total: usize, title_terms: usize) -> TsFixture {
    let mut it = prefix_cap_docs(total, title_terms).into_iter();
    let chunk = total.div_ceil(3);
    let mut segs = vec![
        it.by_ref().take(chunk).collect::<Vec<_>>(),
        it.by_ref().take(chunk).collect::<Vec<_>>(),
        it.by_ref().collect::<Vec<_>>(),
    ];
    for (n, seg) in segs.iter_mut().enumerate() {
        for i in 0..150 {
            let id = format!("cap-filler-{n}-{i}");
            let body = (0..20)
                .map(|j| format!("u{}x{}x{j}", n, i))
                .collect::<Vec<_>>()
                .join(" ");
            seg.push(Doc {
                id,
                title: "filler".to_string(),
                body,
                url: None,
                fields: Default::default(),
                timestamp: Some(TS_BASE_MS + 2_000 + (i as i64) * 10 + n as i64),
            });
        }
    }
    TsFixture::build_segments(segs, &[]).await
}

/// The dictionary-term cap is exact and summed across all searched fields and segments:
/// 1,000 matching entries are accepted and 1,001 are rejected during dictionary enumeration
/// before any postings are warmed, with the field/prefix/limit named in the 400 error.
#[tokio::test(flavor = "multi_thread")]
async fn wildcard_prefix_cap_is_exact_across_fields_and_segments() {
    assert_eq!(MAX_WILDCARD_PREFIX_TERMS, 1_000);

    // Exactly 1,000 entries across 600 title terms + 400 body terms in three segments.
    let accepted_fixture = prefix_cap_fixture(MAX_WILDCARD_PREFIX_TERMS, 600).await;
    let reader = open_ts(&accepted_fixture).await;
    let query_terms = |q: &str| {
        Request::parse(&json!({
            "query": {"query_string": {"analyze_wildcard": true, "query": q}},
            "size": 10
        }))
        .unwrap()
    };
    let (resp, counts) = reader
        .search_dsl_with_counts(&query_terms("P*"))
        .await
        .unwrap();
    assert_eq!(resp.hits.total.value, MAX_WILDCARD_PREFIX_TERMS as u64);
    assert!(counts.total_requests() > 0, "{counts:?}");
    assert!(counts.rounds() >= 2, "accepted warm rounds: {counts:?}");
    let (titles, _) = reader
        .search_dsl_with_counts(&query_terms("title:P*"))
        .await
        .unwrap();
    assert_eq!(titles.hits.total.value, 600);
    let (bodies, _) = reader
        .search_dsl_with_counts(&query_terms("body:P*"))
        .await
        .unwrap();
    assert_eq!(bodies.hits.total.value, 400);

    // 1,001 entries across 600 title + 401 body terms: overflow during body dictionary
    // enumeration, before any postings are warmed.
    let over_fixture = prefix_cap_fixture(MAX_WILDCARD_PREFIX_TERMS + 1, 600).await;
    let over_reader = open_ts(&over_fixture).await;
    let view = over_reader.view();
    let (rejected, counts) = Counters::scope(view.search_dsl(&query_terms("P*"))).await;
    let err = rejected.expect_err("1,001 matching dictionary entries exceeds the cap");
    assert_eq!(err.status, 400, "{err}");
    assert_eq!(err.kind, "illegal_argument_exception", "{err}");
    assert!(err.reason.contains("1000"), "{err}");
    assert!(err.reason.contains("\"P\""), "{err}");
    assert!(err.reason.contains("field [body]"), "{err}");
    assert!(
        counts.rounds() <= 1,
        "overflow must stop in the dictionary round before postings/range warm: {counts:?}"
    );

    // Per-clause cap: title alone has 600 entries, still accepted.
    let (title_ok, title_counts) = Counters::scope(view.search_dsl(&query_terms("title:P*"))).await;
    assert_eq!(title_ok.unwrap().hits.total.value, 600);
    assert!(
        title_counts.rounds() >= 2,
        "accepted title wildcard warms postings: {title_counts:?}"
    );

    // A nested bool/filter overflow rejects before postings as well.
    let nested = Request::parse(&json!({
        "query": {"bool": {"filter": [
            {"query_string": {"analyze_wildcard": true, "query": "P*"}}
        ]}},
        "size": 10
    }))
    .unwrap();
    let (nested_rejected, nested_counts) = Counters::scope(view.search_dsl(&nested)).await;
    let err = nested_rejected.expect_err("nested overflow rejects");
    assert_eq!(err.status, 400, "{err}");
    assert_eq!(err.kind, "illegal_argument_exception", "{err}");
    assert!(nested_counts.rounds() <= 1, "{nested_counts:?}");

    // The HTTP additive response path maps overflow to the same 400 shape.
    let http_request = HttpSearchRequest::parse(&json!({
        "query": {"query_string": {"analyze_wildcard": true, "query": "P*"}},
        "size": 0
    }))
    .unwrap();
    let (http_rejected, http_counts) = Counters::scope(search_http_response(
        "idx",
        view.searcher(),
        view.timestamp(),
        &http_request,
    ))
    .await;
    let err = http_rejected.expect_err("HTTP overflow rejects");
    assert_eq!(err.status, 400, "{err}");
    assert_eq!(err.kind, "illegal_argument_exception", "{err}");
    assert!(err.reason.contains("limit 1000"), "{err}");
    assert!(http_counts.rounds() <= 1, "{http_counts:?}");
}

/// Existing quoted phrase-prefix literals inside boolean/grouped query strings stay on the
/// native parser and warmed phrase-prefix path, for either `analyze_wildcard` value. The
/// native fixture query `body:"running sh"* AND NOT body:shuttle` matches the same docs as
/// the native parser path, with phrase range warming and zero sync reads.
#[tokio::test(flavor = "multi_thread")]
async fn composed_quoted_phrase_prefix_matches_native_and_warms_phrase_ranges() {
    let f = expansion_fixture().await;
    assert_eq!(f.segs.len(), 2);
    // Unlike the native query_parser fixture, `expansion_fixture` has no delete snapshot, so
    // `b-1` ("running shell beach") remains a valid `sh` prefix match alongside `b-0`/`b-2`.
    let expected = ["a-0", "b-0", "b-1", "b-2"];
    let queries = [
        (
            "body:\"running sh\"* AND NOT body:shuttle",
            expected.as_slice(),
        ),
        (
            "(body:\"running sh\"* OR body:\"walking shoes\") AND title:alpha",
            ["a-0", "a-1", "b-0", "b-1", "b-2"].as_slice(),
        ),
    ];
    for analyze_wildcard in [true, false] {
        for (q, want) in queries {
            let dsl = json!({"query_string": {"query": q, "analyze_wildcard": analyze_wildcard}});
            let r = open(&f).await;
            let got = run(&r, json!({"query": dsl.clone(), "size": 10})).await;
            assert_eq!(
                sorted(ids(&got)),
                sorted(want.iter().map(|s| s.to_string()).collect()),
                "{q}: analyze_wildcard={analyze_wildcard}"
            );
            assert_eq!(got.hits.total.value as usize, want.len(), "{q}: total");

            // The native parser on the same fixture uses the same normalized AST path.
            let native = r.search(&SearchRequest::new(q, 10)).await.unwrap();
            assert_eq!(
                sorted(native.hits.iter().map(|h| h.id.clone()).collect()),
                sorted(want.iter().map(|s| s.to_string()).collect()),
                "{q}: native analyze_wildcard={analyze_wildcard}"
            );
            assert_eq!(native.total, got.hits.total.value, "{q}: native total");
        }
    }

    // Fresh reader: the phrase-prefix range and positions warm asynchronously, while the sync
    // collect step reads nothing.
    let r = open(&f).await;
    let view = r.view();
    let s = view.searcher().unwrap();
    let q = "body:\"running sh\"* AND NOT body:shuttle";
    let request = req(json!({
        "query": {"query_string": {"query": q, "analyze_wildcard": true}},
        "size": 10
    }));
    let before = counts(&f);
    let warmed = s
        .warm(request.query.translate(s).unwrap(), 10)
        .await
        .unwrap();
    let warm = counts(&f).since(&before);
    assert!(
        warm.requests(Kind::RangeGet) > 0 && warm.rounds() >= 2,
        "phrase-prefix warm should read range blocks: {warm:?}"
    );
    let before_sync = counts(&f);
    let collected = warmed.collect().await.unwrap();
    let sync = counts(&f).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "the sync step read: {}",
        describe_counts(&sync)
    );
    assert_eq!(sync.rounds(), 0, "sync rounds: {sync:?}");
    let result = warmed.hits_page(collected, 0, 10).await.unwrap();
    assert_eq!(
        sorted(result.hits.iter().map(|h| h.id.clone()).collect()),
        sorted(expected.iter().map(|s| s.to_string()).collect())
    );
}

/// Ordinary quoted phrases containing literal punctuation (`?`, `*`, commas and `!`) route
/// through the existing parser unchanged for both `analyze_wildcard` values, matching the
/// native parser's exact IDs rather than the unquoted wildcard classifier.
#[tokio::test(flavor = "multi_thread")]
async fn quoted_punctuation_phrases_match_native_without_wildcard_handling() {
    use spock::format::analysis::AnalyzerConfig;

    let f = Fixture::build_with(&[1], None, &AnalyzerConfig::legacy(), |_, _| {
        let doc = |id: &str, body: &str| Doc {
            id: id.to_string(),
            title: "title".to_string(),
            body: body.to_string(),
            url: None,
            fields: BTreeMap::new(),
            timestamp: None,
        };
        vec![
            doc("q1", "what?"),
            doc("q2", "what now"),
            doc("s1", "star*token"),
            doc("s2", "star token"),
            doc("p1", "hello, world!"),
            doc("p2", "hello world"),
            doc("h1", "http request"),
            doc("h2", "myhttp only"),
        ]
    })
    .await;
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    let r = open(&f).await;
    let cases = [
        ("body:\"what?\"", vec!["q1", "q2"]),
        ("body:\"star*token\"", vec!["s1", "s2"]),
        ("body:\"hello, world!\"", vec!["p1", "p2"]),
        ("body:\"Http*\"", vec!["h1"]),
    ];
    for analyze_wildcard in [true, false] {
        for (q, want) in &cases {
            let dsl = json!({"query_string": {"query": q, "analyze_wildcard": analyze_wildcard}});
            let resp = check_cold_dsl(&f, &reference, &dsl, Some(q), None, 10, q).await;
            let want = sorted(want.iter().map(|s| s.to_string()).collect());
            assert_eq!(
                sorted(ids(&resp)),
                want,
                "{q}: analyze_wildcard={analyze_wildcard}"
            );
            let native = r.search(&SearchRequest::new(q, 10)).await.unwrap();
            let native_ids = sorted(native.hits.iter().map(|h| h.id.clone()).collect());
            assert_eq!(
                native_ids, want,
                "{q}: native analyze_wildcard={analyze_wildcard}"
            );
            assert_eq!(native.total, resp.hits.total.value, "{q}: native total");
        }

        // A NOT composition with quoted punctuation also stays on the native parser path.
        let q = "body:\"what?\" AND NOT body:\"now\"";
        let resp = run(
            &r,
            json!({"query": {"query_string": {"query": q, "analyze_wildcard": analyze_wildcard}}, "size": 10}),
        )
        .await;
        assert_eq!(
            sorted(ids(&resp)),
            ["q1"],
            "{q}: analyze_wildcard={analyze_wildcard}"
        );
        let native = r.search(&SearchRequest::new(q, 10)).await.unwrap();
        assert_eq!(
            sorted(native.hits.iter().map(|h| h.id.clone()).collect()),
            ["q1"],
            "{q}: native analyze_wildcard={analyze_wildcard}"
        );
    }
}
