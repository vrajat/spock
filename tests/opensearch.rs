//! P2.2: the OpenSearch query DSL: every clause, bool combinations, filter scoring, paging,
//! exact totals, the `_source` round trip, the error shape and `query --dsl`.

mod common;

use std::collections::BTreeMap;
use std::io::Write as _;
use std::ops::Bound;

use common::cli::{Cli, exit_code, fixture, stderr};
use common::{
    Fixture, QUERIES, Reference, TS_BASE_MS, TS_FIELD, TsFixture, assert_same_ranking, batch,
    prose_docs, scored as native_scored, stem_config, write_segment,
};
use serde_json::{Value, json};
use spock::format::schema::{Attr, Doc, SpockSchema};
use spock::query::opensearch::{
    Clause, CountResponse, OsError, RangeBound, RangeField, Request, Response,
};
use spock::query::search::SearchRequest;
use spock::reader::{Reader, ReaderConfig};
use spock::storage::{Counts, Kind};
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

fn without_aggs(mut body: Value) -> Value {
    body.as_object_mut().unwrap().remove("aggs");
    body
}

#[tokio::test(flavor = "multi_thread")]
async fn grafana_explore_logs_request_matches_the_fixture_cold_and_warm() {
    let f = grafana_fixture().await;
    let reader = open_ts(&f).await;
    let explore = include_str!("../fixtures/grafana/explore-logs.json");
    let full = grafana_body(explore);

    // `aggs` is an explicit, named-for-now rejection before any read.
    let before = counts_ts(&f);
    let e = Request::parse(&full).unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "parsing_exception", "{e}");
    assert!(e.reason.contains("aggs"), "{e}");
    assert!(
        e.reason.contains("date histograms arrive with issue #25"),
        "{e}"
    );
    assert_eq!(counts_ts(&f).since(&before).total_requests(), 0);

    let body = without_aggs(full);
    let request = Request::parse(&body).unwrap();
    let (resp, cold) = reader.search_dsl_with_counts(&request).await.unwrap();
    assert!((2..=3).contains(&cold.rounds()), "cold rounds: {cold:?}");
    assert!(cold.requests(Kind::RangeGet) > 0 || cold.total_requests() > 0);
    let v = serde_json::to_value(&resp).unwrap();
    let mut expected = grafana_hits(explore);
    for hit in expected["hits"].as_array_mut().unwrap() {
        hit["_index"] = json!("idx");
    }
    assert_eq!(v["hits"], expected);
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

    // Warm repeat reads nothing and returns the same hits.
    let (again, warm) = reader.search_dsl_with_counts(&request).await.unwrap();
    assert_eq!(again.hits, resp.hits);
    assert_eq!(warm.total_requests(), 0, "warm repeat: {warm:?}");
    assert_eq!(warm.rounds(), 0);

    // Paging and size 0 over the same sorted request.
    let page = run(
        &reader,
        json!({
            "query": body["query"],
            "sort": body["sort"],
            "docvalue_fields": body["docvalue_fields"],
            "fields": body["fields"],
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
            "query": body["query"],
            "sort": body["sort"],
            "size": 0,
        }),
    )
    .await;
    assert_eq!(count_only.hits.total.value, 3);
    assert!(count_only.hits.hits.is_empty());
    assert_eq!(count_only.hits.max_score, None);

    // The count-panel fixture, minus its aggregation, answers with the same total and no hits.
    let count_panel = include_str!("../fixtures/grafana/count-panel.json");
    let cp_full = grafana_body(count_panel);
    let e = Request::parse(&cp_full).unwrap_err();
    assert_eq!(e.kind, "parsing_exception");
    assert!(e.reason.contains("aggs"));
    let cp = run(&reader, without_aggs(cp_full)).await;
    assert_eq!(cp.hits.total.value, 3);
    assert_eq!(cp.hits.max_score, None);
    assert!(cp.hits.hits.is_empty());
    assert_eq!(cp.to_count().count, 3);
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
    // The native parser's wildcard rejection surfaces unchanged.
    let r = open(&f).await;
    let e = r
        .search_dsl(&req(
            json!({"query": {"query_string": {"query": "body:w1*"}}}),
        ))
        .await
        .unwrap_err();
    assert_eq!(e.status, 400, "{e}");
    assert_eq!(e.kind, "illegal_argument_exception", "{e}");
    assert!(e.reason.contains("single-word wildcard literal"), "{e}");

    // Synonyms compose through the same parser: query_string finds the expanded documents
    // and matches the native query exactly.
    use spock::format::analysis::AnalyzerConfig;
    use spock::format::synonyms::SynonymConfig;
    use spock::writer::{Writer, WriterConfig};
    let cfg = AnalyzerConfig::new("en_stem", "en_stem");
    let syn_fixture = Fixture::build_with(&[2, 2], None, &cfg, |prefix, _| {
        let id = |name: &str, body: &str| Doc {
            id: name.to_string(),
            title: String::new(),
            body: body.to_string(),
            url: None,
            fields: BTreeMap::new(),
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
        assert!(
            e.reason.contains("date histograms arrive with issue #25"),
            "{e}"
        );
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
            json!({"sort": [{"@timestamp": {"order": "desc"}}, {"@timestamp": {"order": "asc"}}]}),
            400,
            "parsing_exception",
            "single field",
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
