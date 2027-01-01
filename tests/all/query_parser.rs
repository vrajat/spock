//! #12: native Tantivy query parser capabilities on cold object storage.
//!
//! Every supported query family runs against a cold `file://` index with the sync collect step
//! making no store request, and its count, hits and scores match an in-memory Tantivy reference.
//! Phrase-prefix fixtures span two segments so dictionary expansion and positional reads are
//! exercised independently in each segment. Unsupported families fail with a clear
//! `Error::Unsupported` naming the syntax.

use super::common;

use std::collections::{BTreeMap, HashSet};

use common::cli::{Cli, exit_code, stderr};
use common::{Fixture, assert_same_ranking, batch, scored, write_segment};
use roaring::RoaringTreemap;
use spock::format::schema::{Attr, Doc, SpockSchema, register_analyzer};
use spock::query::opensearch::Request;
use spock::query::search::{FuzzySetting, ParserOptions, SearchRequest, SearchResult};
use spock::reader::{Reader, ReaderConfig};
use spock::storage::{Counts, Kind, Store};
use spock::table::snapshot::SnapshotBuilder;
use tantivy::collector::{Count, TopDocs};
use tantivy::directory::RamDirectory;
use tantivy::query::QueryParser;
use tantivy::schema::Value as _;
use tantivy::{Index, TantivyDocument, Term};
use tempfile::TempDir;

fn counts(store: &Store) -> Counts {
    store.counters().snapshot()
}

fn describe(c: &Counts) -> String {
    let bytes: u64 = Kind::ALL.iter().map(|k| c.bytes(*k)).sum();
    format!(
        "{} rounds, {} requests ({} GET, {} range GET), {bytes} bytes",
        c.rounds(),
        c.total_requests(),
        c.requests(Kind::Get),
        c.requests(Kind::RangeGet),
    )
}

/// One in-memory Tantivy index built with the chosen parser settings: the reference the cold
/// spock search must match.
struct ParserReference {
    index: Index,
    fields: SpockSchema,
}

impl ParserReference {
    fn new(docs: &[&Doc], deleted: &HashSet<String>) -> ParserReference {
        let fields = SpockSchema::new();
        let index = Index::create(
            RamDirectory::create(),
            fields.schema.clone(),
            Default::default(),
        )
        .unwrap();
        register_analyzer(&index);
        let mut w = index.writer_with_num_threads(1, 50_000_000).unwrap();
        for d in docs {
            w.add_document(fields.document(d).unwrap()).unwrap();
        }
        for id in deleted {
            w.delete_term(Term::from_field_text(fields.id, id));
        }
        w.commit().unwrap();
        ParserReference { index, fields }
    }

    fn search(&self, q: &str, k: usize, options: &ParserOptions) -> (Vec<(String, f32)>, usize) {
        let searcher = self.index.reader().unwrap().searcher();
        let mut parser =
            QueryParser::for_index(&self.index, vec![self.fields.title, self.fields.body]);
        if options.conjunction_by_default {
            parser.set_conjunction_by_default();
        }
        for (name, boost) in &options.field_boosts {
            let (field, _) = self.index.schema().find_field(name).unwrap();
            parser.set_field_boost(field, *boost);
        }
        for (name, fuzzy) in &options.fuzzy {
            let (field, _) = self.index.schema().find_field(name).unwrap();
            parser.set_field_fuzzy(
                field,
                fuzzy.prefix,
                fuzzy.distance,
                fuzzy.transpose_cost_one,
            );
        }
        if options.allow_regexes {
            parser.allow_regexes();
        }
        let query = parser.parse_query(q).unwrap();
        let (total, top) = searcher
            .search(&query, &(Count, TopDocs::with_limit(k).order_by_score()))
            .unwrap();
        let hits = top
            .into_iter()
            .map(|(score, addr)| {
                let doc: TantivyDocument = searcher.doc(addr).unwrap();
                let id = doc.get_first(self.fields.id).unwrap().as_str().unwrap();
                (id.to_string(), score)
            })
            .collect();
        (hits, total)
    }
}

/// Runs `q` on a fresh cold reader and checks that `collect` makes no store request.
async fn search_cold(
    index: &spock::catalog::IndexRef,
    q: &str,
    k: usize,
    options: &ParserOptions,
    what: &str,
) -> (SearchResult, Counts, Counts) {
    let reader = Reader::open(index, ReaderConfig::default()).await.unwrap();
    let store = index.store();
    let view = reader.view();
    let searcher = view.searcher().unwrap();
    let req = SearchRequest::new(q, k);
    let query = searcher
        .query_with(&req, options)
        .unwrap_or_else(|e| panic!("{what} ({q}): query: {e}"));
    let before_warm = counts(store);
    let warmed = searcher
        .warm(query, k)
        .await
        .unwrap_or_else(|e| panic!("{what} ({q}): warm: {e}"));
    let warm = counts(store).since(&before_warm);
    let before_sync = counts(store);
    let collected = warmed
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{what} ({q}): collect: {e}"));
    let sync = counts(store).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "{what} ({q}): the sync step read: {}",
        describe(&sync)
    );
    assert_eq!(sync.rounds(), 0, "{what} ({q}): sync rounds");
    let result = warmed
        .hits(collected)
        .await
        .unwrap_or_else(|e| panic!("{what} ({q}): hits: {e}"));
    (result, warm, sync)
}

/// [`search_cold`] plus the agreement of count, hits and scores with Tantivy's reference.
async fn check_cold(
    index: &spock::catalog::IndexRef,
    reference: &ParserReference,
    q: &str,
    k: usize,
    options: &ParserOptions,
    what: &str,
) -> (SearchResult, Counts, Counts) {
    let (result, warm, sync) = search_cold(index, q, k, options, what).await;
    let (want, want_total) = reference.search(q, 1_000, options);
    assert_eq!(result.total as usize, want_total, "{what} ({q}): total");
    assert_same_ranking(&scored(&result), &want, k, q);
    (result, warm, sync)
}

/// The native parser families over a fixture with deletes: each runs on a cold reader, the
/// sync step reads nothing and counts, hits and scores equal the in-memory reference.
#[tokio::test(flavor = "multi_thread")]
async fn every_supported_family_matches_reference_on_cold_storage() {
    let f = Fixture::build(&[250, 200, 150], Some(17)).await;
    let reference = ParserReference::new(&f.all_docs(), &f.deleted);
    let options = ParserOptions::default();
    let queries = [
        // Field scoping and default fields (title, body).
        "w1",
        "title:w4",
        "body:w6",
        "title:w6 body:w2",
        "attrs.group:g1",
        "attrs.n:17",
        "attrs.flag:true",
        // Boolean defaults (OR), explicit operators, prefix +/-, groups.
        "w1 w2",
        "w1 AND w2",
        "w1 OR w2",
        "w1 -w2",
        "+w1 -w2",
        "w1 AND (w2 OR w3)",
        "(w5 OR w1) AND title:w2",
        "title:(w1 OR w2) AND -body:w5",
        // Term and field boosts.
        "title:w1^2 OR body:w1",
        "w1^0.5 AND (title:w2 OR body:\"w3 w4\")",
        // Exact phrases and slop.
        "\"w1 w2\"",
        "\"w3 w4 w5\"",
        "\"w3 w4 w5\"~1",
        "title:\"w2 w3\"",
        "body:\"w1 w2\" OR title:\"w3 w4\"",
        // Term sets.
        "title:IN [w1 w2 w3]",
        "body:IN [w1 w5 w9]",
        "attrs.group:IN [g1 g2]",
        "title:IN [w1 w2]",
        // Ranges: inclusive, exclusive, open and closed.
        "title:[w1 TO w5]",
        "body:{w2 TO w8}",
        "title:[w3 TO *]",
        "title:[* TO w4]",
        "_id:[s0-10 TO s0-19]",
        // Nested combinations of families.
        "(w1 OR w2) AND title:[w1 TO w9]",
        "title:IN [w1 w4] OR body:w7",
        "(title:[w1 TO w4] AND body:w3) OR title:IN [w8 w9]",
        // Match all.
        "*",
    ];
    for q in queries {
        let (_, warm, _) = check_cold(&f.index, &reference, q, 10, &options, "family").await;
        println!("{q}: warm {}", describe(&warm));
    }
}

/// A deterministic doc with explicit title and body.
fn doc_with(id: &str, title: &str, body: &str, group: &str) -> Doc {
    Doc {
        id: id.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        url: None,
        fields: BTreeMap::from([("group".to_string(), Attr::Str(group.to_string()))]),
        timestamp: None,
    }
}

/// Two segments of phrases plus filler terms that push the phrase and prefix vocabulary out of
/// the hotcache's first dictionary block, then a delete snapshot hiding one doc in each segment.
async fn phrase_fixture() -> Fixture {
    let mut f = Fixture::build(&[], None).await;
    let mut seg_a = vec![
        doc_with("a-0", "alpha beta", "running shoes are light", "g1"),
        doc_with("a-1", "alpha gamma", "running shuttle bus", "g1"),
        doc_with("a-2", "alpha delta", "running slowly home", "g2"),
        doc_with("a-3", "beta gamma", "walking shoes fast", "g2"),
        doc_with("a-4", "beta delta", "running", "g1"),
    ];
    let mut seg_b = vec![
        doc_with("b-0", "alpha beta", "running shadow puppet", "g1"),
        doc_with("b-1", "alpha gamma", "running shell beach", "g1"),
        doc_with("b-2", "alpha delta", "running short race", "g2"),
        doc_with("b-3", "beta gamma", "walking shoes fast", "g2"),
        doc_with("b-4", "beta delta", "running", "g1"),
    ];
    // Filler terms start with `z` so they sort after "running"/"sh" and their blocks fill the
    // end of the term dictionary, leaving the phrase-prefix blocks cold for the expansion read.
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
    for i in 0..900 {
        seg_a.push(doc_with(
            &format!("a-z{i}"),
            &format!("title {i}"),
            &filler(i),
            "g3",
        ));
        seg_b.push(doc_with(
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
    // Delete one matching prefix doc (`b-1`, "running shell") and one other (`a-2`, "running
    // slowly") through a native delete file.
    let mut deleted = HashSet::new();
    let mut deletes = BTreeMap::new();
    for (seg, id) in [(&segs[0], "a-2"), (&segs[1], "b-1")] {
        let bits: RoaringTreemap = [u64::from(seg.doc_ids[id])].into_iter().collect();
        deleted.insert(id.to_string());
        deletes.insert(seg.file.file_path().to_string(), bits);
    }
    SnapshotBuilder::new(&f.catalog, &f.index)
        .await
        .unwrap()
        .overwrite(vec![], deletes, &batch(3))
        .await
        .unwrap();
    f.segs = segs;
    f.deleted = deleted;
    f
}

/// Phrase-prefix expansion over two segments: each segment reads its own term dictionary and
/// positional postings before sync collection, the sync step reads nothing, and the result
/// matches the reference.
#[tokio::test(flavor = "multi_thread")]
async fn phrase_prefix_expands_and_reads_positions_in_both_segments() {
    let f = phrase_fixture().await;
    assert_eq!(f.segs.len(), 2);
    let reference = ParserReference::new(&f.all_docs(), &f.deleted);
    let options = ParserOptions::default();

    let (result, warm, _) = check_cold(
        &f.index,
        &reference,
        "body:\"running sh\"*",
        10,
        &options,
        "phrase prefix",
    )
    .await;
    println!("phrase prefix warm: {}", describe(&warm));
    let mut ids: Vec<_> = result.hits.iter().map(|h| h.id.clone()).collect();
    ids.sort();
    assert_eq!(ids, ["a-0", "a-1", "b-0", "b-2"]);
    assert_eq!(result.total, 4);
    assert_eq!(warm.rounds(), 3, "rounds: {}", describe(&warm));
    // Two segments are separate objects: at least one range GET per segment.
    assert!(
        warm.requests(Kind::RangeGet) >= 2,
        "both segments must be read: {}",
        describe(&warm)
    );

    // The same expansion on the title field.
    let (result, warm, _) = check_cold(
        &f.index,
        &reference,
        "title:\"alpha be\"*",
        10,
        &options,
        "title phrase prefix",
    )
    .await;
    println!("title phrase prefix warm: {}", describe(&warm));
    let mut ids: Vec<_> = result.hits.iter().map(|h| h.id.clone()).collect();
    ids.sort();
    assert_eq!(ids, ["a-0", "b-0"]);

    // Nested phrase-prefix with boolean combinations and a term set.
    for q in [
        "(body:\"running sh\"* OR body:\"walking shoes\") AND title:alpha",
        "(body:\"running sh\"* OR body:\"walking shoes\") AND title:IN [alpha beta]",
        "body:\"running sh\"* OR title:\"alpha be\"*",
    ] {
        let (_, warm, _) = check_cold(
            &f.index,
            &reference,
            q,
            10,
            &options,
            "nested phrase prefix",
        )
        .await;
        println!("{q}: warm {}", describe(&warm));
    }

    // `AND NOT` inside a phrase-prefix query is not compared against Tantivy's reference
    // parser, which builds a must-not-only nested BooleanQuery that matches nothing.
    let q = "body:\"running sh\"* AND NOT body:shuttle";
    let (result, warm, _) = search_cold(&f.index, q, 10, &options, "nested negative").await;
    println!("{q}: warm {}", describe(&warm));
    let mut ids: Vec<_> = result.hits.iter().map(|h| h.id.clone()).collect();
    ids.sort();
    assert_eq!(ids, ["a-0", "b-0", "b-2"]);
    assert_eq!(result.total, 3);
}

/// A prefix with more terms than the 50-expansion cap and a broad range: counts, hits and
/// scores still match the reference and the sync step reads nothing.
#[tokio::test(flavor = "multi_thread")]
async fn broad_expansions_match_reference_within_the_documented_limits() {
    // Two segments with 120 terms sharing the prefix `br`, plus one term beyond the 50-expansion
    // cap, and filler terms across many dictionary blocks.
    let mut f = Fixture::build(&[], None).await;
    for n in 0..2 {
        let mut docs: Vec<Doc> = (0..120)
            .map(|i| {
                doc_with(
                    &format!("p{n}-{i}"),
                    "start",
                    &format!("start br{i} filler{i}"),
                    "g1",
                )
            })
            .collect();
        docs.push(doc_with(
            &format!("p{n}-zzz"),
            "start",
            "start brzzz fillerzzz",
            "g1",
        ));
        for i in 0..120 {
            docs.push(doc_with(
                &format!("p{n}-f{i}"),
                &format!("fill {i}"),
                &format!("q{i}a q{i}b q{i}c q{i}d q{i}e"),
                "g2",
            ));
        }
        let seg = write_segment(&f.index, docs).await;
        SnapshotBuilder::new(&f.catalog, &f.index)
            .await
            .unwrap()
            .append(vec![seg.file.clone()], &batch(n as u64 + 1))
            .await
            .unwrap();
        f.segs.push(seg);
    }
    let reference = ParserReference::new(&f.all_docs(), &f.deleted);
    let options = ParserOptions::default();
    let (result, warm, _) = check_cold(
        &f.index,
        &reference,
        "body:\"start br\"*",
        200,
        &options,
        "broad phrase prefix",
    )
    .await;
    println!(
        "broad phrase prefix ({} matches): warm {}",
        result.total,
        describe(&warm)
    );
    assert!(result.total > 0);
    // `brzzz` sorts past the first 50 expansions (the cap), so it is not matched.
    assert!(
        result.hits.iter().all(|h| !h.id.ends_with("-zzz")),
        "expansion exceeded 50 terms"
    );

    // A broad range on a two-segment fixture: all body terms in [a TO z].
    let g = Fixture::build(&[150, 150], None).await;
    let grep = ParserReference::new(&g.all_docs(), &g.deleted);
    let (result, warm, _) = check_cold(
        &g.index,
        &grep,
        "body:[a TO z]",
        10,
        &options,
        "broad range",
    )
    .await;
    println!(
        "broad range ({} matches): warm {}",
        result.total,
        describe(&warm)
    );
    assert_eq!(result.total, 300);
}

/// Parser options: conjunction default, field boosts, regex and fuzzy rejection, exists and
/// JSON ranges rejected with an unsupported-query error naming the syntax.
#[tokio::test(flavor = "multi_thread")]
async fn parser_options_and_unsupported_families() {
    let f = Fixture::build(&[120, 80], None).await;
    let docs = f.all_docs();
    let plain = ParserOptions::default();

    // conjunction_by_default changes `a b` to AND and matches the same option in the reference.
    let and = ParserOptions {
        conjunction_by_default: true,
        ..ParserOptions::default()
    };
    let reference = ParserReference::new(&docs, &f.deleted);
    let (or_result, _, _) =
        check_cold(&f.index, &reference, "w1 w2", 10, &plain, "default OR").await;
    let (and_result, _, _) =
        check_cold(&f.index, &reference, "w1 w2", 10, &and, "conjunction AND").await;
    assert!(and_result.total <= or_result.total);
    let mut or_equals_and = true;
    let or_ids: Vec<_> = or_result.hits.iter().map(|h| h.id.clone()).collect();
    let and_ids: Vec<_> = and_result.hits.iter().map(|h| h.id.clone()).collect();
    if or_ids != and_ids {
        or_equals_and = false;
    }
    assert!(!or_equals_and, "AND and OR must differ on this fixture");

    // Field boost multiplies the field's clause scores and matches the reference.
    let mut boosted = ParserOptions::default();
    boosted.field_boosts.insert("title".to_string(), 3.0);
    let (boosted_result, _, _) = check_cold(
        &f.index,
        &reference,
        "title:w1 OR body:w1",
        10,
        &boosted,
        "field boost",
    )
    .await;
    let (plain_result, _, _) = check_cold(
        &f.index,
        &reference,
        "title:w1 OR body:w1",
        10,
        &plain,
        "unboosted",
    )
    .await;
    let best = |r: &SearchResult| r.hits.first().map_or(0.0, |h| h.score);
    assert!(best(&boosted_result) >= best(&plain_result));
    assert_ne!(best(&boosted_result), best(&plain_result));

    // Fuzzy setting on a field is exposed but rejected at query construction with a clear error
    // naming fuzziness; a query not touching that field still works.
    let mut fuzzy = ParserOptions::default();
    fuzzy.fuzzy.insert(
        "title".to_string(),
        FuzzySetting {
            prefix: false,
            distance: 1,
            transpose_cost_one: true,
        },
    );
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let view = reader.view();
    let s = view.searcher().unwrap();
    let err = s
        .query_with(&SearchRequest::new("title:w1", 10), &fuzzy)
        .unwrap_err();
    assert!(matches!(err, spock::Error::Unsupported(_)), "{err}");
    assert!(err.to_string().contains("fuzzy"), "{err}");
    let (_, _, _) = check_cold(
        &f.index,
        &reference,
        "body:w1",
        10,
        &fuzzy,
        "fuzzy configured elsewhere",
    )
    .await;

    // Regex is off by default (parse error), and with allow_regexes the parser builds it but
    // cold execution rejects it with an unsupported error naming the regex.
    let regex_err = s
        .query_with(&SearchRequest::new("title:/w[0-9]+/", 10), &plain)
        .unwrap_err();
    assert!(matches!(regex_err, spock::Error::Invalid(_)), "{regex_err}");
    let regex = ParserOptions {
        allow_regexes: true,
        ..ParserOptions::default()
    };
    let regex_err = s
        .query_with(&SearchRequest::new("title:/w[0-9]+/", 10), &regex)
        .unwrap_err();
    assert!(
        matches!(regex_err, spock::Error::Unsupported(_)),
        "{regex_err}"
    );
    assert!(regex_err.to_string().contains("regex"), "{regex_err}");

    // Exists queries need fast fields; the spock schema has none.
    for q in ["title:*", "body:*", "attrs:*", "_id:*"] {
        let err = s
            .query_with(&SearchRequest::new(q, 10), &plain)
            .unwrap_err();
        assert!(matches!(err, spock::Error::Unsupported(_)), "{q}: {err}");
        assert!(err.to_string().contains("exists"), "{q}: {err}");
    }
    // JSON ranges are also unsupported (not fast).
    for q in ["attrs.n:[1 TO 5]", "attrs.group:[a TO z]"] {
        let err = s
            .query_with(&SearchRequest::new(q, 10), &plain)
            .unwrap_err();
        assert!(matches!(err, spock::Error::Unsupported(_)), "{q}: {err}");
        assert!(err.to_string().contains("range"), "{q}: {err}");
    }
    let before_all = counts(f.index.store());
    // Phrase and phrase-prefix literals on JSON fields would build a query that only fails
    // at collection (JSON fields have no positions); they are rejected up front.
    for q in [
        "attrs.group:\"g1 g2\"",
        "attrs.group:\"running sh\"*",
        "attrs.url:\"a b\"",
    ] {
        let err = s
            .query_with(&SearchRequest::new(q, 10), &plain)
            .unwrap_err();
        assert!(matches!(err, spock::Error::Unsupported(_)), "{q}: {err}");
        assert!(err.to_string().contains("JSON"), "{q}: {err}");
        assert!(
            err.to_string().contains("phrase") || err.to_string().contains("phrase-prefix"),
            "{q}: {err}"
        );
        assert_eq!(
            counts(f.index.store()).since(&before_all).total_requests(),
            0,
            "{q}: rejected query read from storage"
        );
    }

    // Single-word wildcard syntax is invalid: an unquoted trailing `*` is rejected by Spock,
    // and a quoted single-token prefix is rejected by QueryParser for having fewer than two
    // terms.
    let err = s
        .query_with(&SearchRequest::new("body:w1*", 10), &plain)
        .unwrap_err();
    assert!(matches!(err, spock::Error::Invalid(_)), "{err}");
    assert!(err.to_string().contains("wildcard"), "{err}");
    let err = s
        .query_with(&SearchRequest::new("body:\"w1\"*", 10), &plain)
        .unwrap_err();
    assert!(matches!(err, spock::Error::Invalid(_)), "{err}");

    // And the errors happen before any read.
    let before = counts(f.index.store());
    s.query_with(&SearchRequest::new("title:*", 10), &plain)
        .unwrap_err();
    s.query_with(&SearchRequest::new("body:w1*", 10), &plain)
        .unwrap_err();
    s.search(&SearchRequest::new("attrs.group:\"g1 g2\"", 10))
        .await
        .unwrap_err();
    assert_eq!(counts(f.index.store()).since(&before).total_requests(), 0);
}

/// The CLI exposes the parser options on `query`: `--default-and`, `--boost`, `--fuzzy` and
/// `--allow-regex`.
#[tokio::test(flavor = "multi_thread")]
async fn cli_query_exposes_parser_options() {
    let f = Fixture::build(&[60, 60], None).await;
    let cli = Cli::at(&format!("file://{}", f.dir.path().display()));

    let or = cli.json("idx", &["query", "w1 w2"]);
    let and = cli.json("idx", &["query", "w1 w2", "--default-and"]);
    let explicit_and = cli.json("idx", &["query", "w1 AND w2"]);
    assert_eq!(and["total"], explicit_and["total"]);
    assert!(and["total"].as_u64().unwrap() <= or["total"].as_u64().unwrap());

    let plain = cli.json("idx", &["query", "title:w1"]);
    let boosted = cli.json("idx", &["query", "title:w1", "--boost", "title=2"]);
    let score = |v: &serde_json::Value| v["hits"][0]["score"].as_f64().unwrap();
    if !plain["hits"].as_array().unwrap().is_empty() {
        let ratio = score(&boosted) / score(&plain);
        assert!((ratio - 2.0).abs() < 1e-4, "boost ratio {ratio}");
    }

    let regex_off = cli.output("idx", &["query", "title:/w[0-9]+/"]);
    assert_eq!(exit_code(&regex_off), 1);
    assert!(stderr(&regex_off).contains("Regex queries are not allowed"));
    let regex_on = cli.output("idx", &["query", "title:/w[0-9]+/", "--allow-regex"]);
    assert_eq!(exit_code(&regex_on), 1);
    assert!(
        stderr(&regex_on).contains("unsupported"),
        "{}",
        stderr(&regex_on)
    );

    let fuzzy = cli.output("idx", &["query", "title:w1", "--fuzzy", "title=1,prefix"]);
    assert_eq!(exit_code(&fuzzy), 1);
    assert!(
        stderr(&fuzzy).contains("unsupported") && stderr(&fuzzy).contains("fuzzy"),
        "{}",
        stderr(&fuzzy)
    );
    let bad = cli.output("idx", &["query", "title:w1", "--fuzzy", "title=1,wat"]);
    assert_eq!(exit_code(&bad), 1);
    assert!(stderr(&bad).contains("unknown flag"), "{}", stderr(&bad));
}

/// The three-document fixture for issue #31: ids 1 and 2 match `error`, only id 2 matches
/// `error` without `timeout`, and only id 3 has neither term.
const NEGATION_CASES: [(&str, &[&str]); 10] = [
    ("error AND NOT timeout", &["2"]),
    ("error AND (NOT timeout)", &["2"]),
    ("NOT timeout AND error", &["2"]),
    ("* AND NOT timeout", &["2", "3"]),
    ("error NOT timeout", &["2"]),
    ("error -timeout", &["2"]),
    ("error AND -timeout", &["2"]),
    ("NOT timeout", &["2", "3"]),
    // OR-side repair: each all-negative arm becomes match-all-minus-excluded, and a parent
    // all-negative check runs on the repaired children so the union stays two-armed.
    ("error OR NOT timeout", &["1", "2", "3"]),
    ("NOT timeout OR NOT error", &["2", "3"]),
];

fn sort_ids<'a>(ids: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
    let mut ids: Vec<&str> = ids.into_iter().collect();
    ids.sort();
    ids
}

/// CLI regression for issue #31: `NOT` and `-` clauses, nested under `AND` or alone, return
/// the right ids both through the native query surface and without a 400 for pure `NOT`.
#[tokio::test(flavor = "multi_thread")]
async fn cli_negative_clauses_return_expected_ids() {
    let cli = Cli::new();
    cli.ok("idx", &["create"]);
    let dir = TempDir::new().unwrap();
    let batch = dir.path().join("negation.jsonl");
    std::fs::write(
        &batch,
        concat!(
            r#"{"op":"upsert","id":"1","title":"api","body":"error timeout"}"#,
            "\n",
            r#"{"op":"upsert","id":"2","title":"api","body":"error refused"}"#,
            "\n",
            r#"{"op":"upsert","id":"3","title":"web","body":"ok"}"#,
            "\n",
        ),
    )
    .unwrap();
    let report = cli.load("idx", &batch, 1);
    assert_eq!(report["upserts"], 3);

    for (q, want) in NEGATION_CASES {
        let result = cli.json("idx", &["query", q]);
        let hits = result["hits"].as_array().unwrap();
        let ids = sort_ids(hits.iter().map(|h| h["id"].as_str().unwrap()));
        assert_eq!(ids, want, "CLI query {q:?}: {result}");
        assert_eq!(
            result["total"].as_u64().unwrap() as usize,
            want.len(),
            "CLI query {q:?}: total"
        );
    }
}

/// Native `query_string` field resolution is unchanged: a bare unknown field is an error on
/// the library/CLI parser, explicit `attrs.<key>` addresses the attribute, and only the
/// OpenSearch `query_string` clause resolves the bare name to `attrs.<name>`.
#[tokio::test(flavor = "multi_thread")]
async fn native_query_string_keeps_unknown_field_errors_while_opensearch_resolves_attributes() {
    let docs = vec![
        Doc {
            id: "1".to_string(),
            title: "checkout".to_string(),
            body: "api row".to_string(),
            url: None,
            fields: BTreeMap::from([("container".to_string(), Attr::Str("api".to_string()))]),
            timestamp: None,
        },
        Doc {
            id: "2".to_string(),
            title: "checkout".to_string(),
            body: "worker row".to_string(),
            url: None,
            fields: BTreeMap::from([("container".to_string(), Attr::Str("worker".to_string()))]),
            timestamp: None,
        },
    ];
    let f = Fixture::build_with(
        &[2],
        None,
        &spock::format::analysis::AnalyzerConfig::legacy(),
        |_, _| docs.clone(),
    )
    .await;
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();

    // Native parser/library: bare unknown field still errors.
    let err = reader
        .search(&SearchRequest::new("container:\"api\"", 10))
        .await
        .unwrap_err();
    assert!(matches!(err, spock::Error::Invalid(_)), "{err}");
    assert!(err.to_string().contains("Field does not exist"), "{err}");
    assert!(err.to_string().contains("container"), "{err}");
    let err = reader
        .search(&SearchRequest::new("missing:\"x\"", 10))
        .await
        .unwrap_err();
    assert!(matches!(err, spock::Error::Invalid(_)), "{err}");

    // Native explicit attrs.<key> already addresses the attribute.
    let explicit = reader
        .search(&SearchRequest::new("attrs.container:\"api\"", 10))
        .await
        .unwrap();
    assert_eq!(explicit.total, 1);
    assert_eq!(explicit.hits[0].id, "1");

    // The OpenSearch query_string path resolves the bare field and lacks-matches missing.
    let request = Request::parse(&serde_json::json!({
        "query": {"query_string": {"analyze_wildcard": true, "query": "container:\"api\""}},
        "size": 10
    }))
    .unwrap();
    let resp = reader.search_dsl(&request).await.unwrap();
    assert_eq!(resp.hits.total.value, 1);
    assert_eq!(resp.hits.hits[0].id, "1");
    assert_eq!(
        resp.hits.hits[0].source.as_ref().unwrap()["container"],
        "api"
    );
    let missing = Request::parse(&serde_json::json!({
        "query": {"query_string": {"query": "missing:\"x\""}},
        "size": 10
    }))
    .unwrap();
    let resp = reader.search_dsl(&missing).await.unwrap();
    assert_eq!(resp.hits.total.value, 0);
}

/// The same queries on a cold library reader: the sync collect step reads no storage
/// and the matching ids are the expected ones.
#[tokio::test(flavor = "multi_thread")]
async fn negative_clauses_return_expected_ids_on_cold_storage() {
    let f = Fixture::build_with(
        &[3],
        None,
        &spock::format::analysis::AnalyzerConfig::legacy(),
        |_, _| {
            vec![
                doc_with("1", "api", "error timeout", "g"),
                doc_with("2", "api", "error refused", "g"),
                doc_with("3", "web", "ok", "g"),
            ]
        },
    )
    .await;
    let options = ParserOptions::default();
    for (q, want) in NEGATION_CASES {
        let (result, warm, _) = search_cold(&f.index, q, 10, &options, "negative clause").await;
        println!("{q}: warm {}", describe(&warm));
        let ids = sort_ids(result.hits.iter().map(|h| h.id.as_str()));
        assert_eq!(ids, want, "cold query {q:?}");
        assert_eq!(result.total as usize, want.len(), "cold query {q:?}: total");
    }
}
