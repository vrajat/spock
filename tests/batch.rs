//! P1.2: Tantivy schema and analyzer, JSONL and `_bulk` parsing, validation, last-wins plan.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};

use flate2::Compression;
use flate2::write::GzEncoder;
use spock::Error;
use spock::format::analysis::AnalyzerConfig;
use spock::format::schema::{self, Attr, SpockSchema, TIMESTAMP_PROPERTY, TimestampConfig};
use spock::ingest::batch::{BatchOptions, BatchReader, Entry, Format, Op};
use spock::ingest::plan::{OpKind, Plan};
use tantivy::collector::{Count, TopDocs};
use tantivy::query::{PhraseQuery, QueryParser, TermQuery};
use tantivy::schema::{DateTimePrecision, FieldType, IndexRecordOption, Value};
use tantivy::tokenizer::TokenStream;
use tantivy::{Index, TantivyDocument, Term};

fn fixtures(sub: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/batches")
        .join(sub)
}

fn files(sub: &str) -> Vec<PathBuf> {
    let mut out: Vec<_> = std::fs::read_dir(fixtures(sub))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    out.sort();
    out
}

fn ops(path: &Path) -> (Format, Vec<Op>) {
    let reader = BatchReader::open(path).unwrap();
    let format = reader.format();
    let ops = reader.map(|e| e.unwrap().op).collect();
    (format, ops)
}

/// The line number in a fixture name such as `missing-id.line-2.jsonl`.
fn expected_line(path: &Path) -> u64 {
    let name = path.file_name().unwrap().to_str().unwrap();
    let rest = name
        .split(".line-")
        .nth(1)
        .expect("invalid fixtures name their bad line");
    rest.split('.').next().unwrap().parse().unwrap()
}

/// Done when: each invalid fixture fails with the expected line number (AC1).
#[test]
fn invalid_fixtures_fail_with_their_line_number() {
    let invalid = files("invalid");
    assert!(invalid.len() >= 10, "{invalid:?}");
    for path in invalid {
        let reader = BatchReader::open(&path).unwrap();
        let bulk = path.to_str().unwrap().contains(".bulk.");
        let format = if bulk { Format::Bulk } else { Format::Jsonl };
        assert_eq!(reader.format(), format, "{path:?}");
        match Plan::build(reader) {
            Err(Error::Batch { line, reason }) => {
                assert_eq!(line, expected_line(&path), "{path:?}: {reason}")
            }
            other => panic!("{path:?}: expected a batch error, got {other:?}"),
        }
    }
}

/// Done when: each `_bulk` fixture yields the same ops as its JSONL twin (AC10, bulk part).
#[test]
fn bulk_fixtures_match_their_jsonl_twins() {
    let mut twins = 0;
    for jsonl in files("valid")
        .into_iter()
        .filter(|p| p.extension().unwrap() == "jsonl")
    {
        let bulk = jsonl.with_extension("bulk.ndjson");
        let (jf, jops) = ops(&jsonl);
        let (bf, bops) = ops(&bulk);
        assert_eq!((jf, bf), (Format::Jsonl, Format::Bulk));
        assert!(!jops.is_empty());
        assert_eq!(jops, bops, "{jsonl:?} vs {bulk:?}");
        twins += 1;
    }
    assert_eq!(twins, 2);
    assert_eq!(
        files("valid").len(),
        2 * twins,
        "every JSONL fixture has a _bulk twin"
    );
}

#[test]
fn jsonl_fields_parse_into_docs() {
    let (_, ops) = ops(&fixtures("valid/load.jsonl"));
    let Op::Upsert(d1) = &ops[0] else {
        panic!("{:?}", ops[0])
    };
    assert_eq!(d1.id, "d1");
    assert_eq!(d1.url.as_deref(), Some("https://example.org/iceberg"));
    assert_eq!(d1.fields["lang"], Attr::Str("en".into()));
    assert_eq!(d1.fields["year"], Attr::Num(2017.into()));
    assert_eq!(d1.fields["stub"], Attr::Bool(false));
    let Op::Upsert(d4) = &ops[3] else {
        panic!("{:?}", ops[3])
    };
    assert!(d4.fields.is_empty());
}

/// Done when: the plan keeps only each id's last line (AC1, FR6).
#[test]
fn plan_keeps_each_ids_last_line() {
    let plan = Plan::build(BatchReader::open(&fixtures("valid/change.jsonl")).unwrap()).unwrap();
    assert_eq!(plan.ops(), 9);
    assert_eq!(plan.len(), 6);
    let last = |id| plan.get(id).map(|l| (l.line, l.kind));
    assert_eq!(last("d1"), Some((1, OpKind::Upsert)));
    assert_eq!(last("d2"), Some((2, OpKind::Delete)));
    assert_eq!(last("d9"), Some((4, OpKind::Delete)));
    assert_eq!(last("d6"), Some((6, OpKind::Upsert)));
    assert_eq!(last("d3"), Some((7, OpKind::Delete)));
    assert_eq!(last("d4"), Some((9, OpKind::Upsert)));
    assert!(!plan.is_last("d6", 3));
    assert!(plan.is_last("d6", 6));

    let upserts: BTreeSet<_> = plan.ids(OpKind::Upsert).collect();
    assert_eq!(upserts, BTreeSet::from(["d1", "d4", "d6"]));
    let deletes: BTreeSet<_> = plan.ids(OpKind::Delete).collect();
    assert_eq!(deletes, BTreeSet::from(["d2", "d3", "d9"]));

    // Pass 2: a second stream that keeps only each id's last op.
    let kept: Vec<_> = BatchReader::open(&fixtures("valid/change.jsonl"))
        .unwrap()
        .map(Result::unwrap)
        .filter(|e| plan.is_last(e.op.id(), e.line))
        .map(|e| e.op)
        .collect();
    assert_eq!(kept.len(), 6);
    let d6 = kept.iter().find(|op| op.id() == "d6").unwrap();
    let Op::Upsert(d6) = d6 else { panic!("{d6:?}") };
    assert_eq!(d6.body, "The second version wins.");
}

#[test]
fn bulk_plan_uses_action_lines() {
    let path = fixtures("valid/change.bulk.ndjson");
    let plan = Plan::build(BatchReader::open(&path).unwrap()).unwrap();
    assert_eq!(plan.format(), Format::Bulk);
    assert_eq!((plan.ops(), plan.len()), (9, 6));
    assert_eq!(
        plan.get("d6").map(|l| (l.line, l.kind)),
        Some((9, OpKind::Upsert))
    );
    assert_eq!(
        plan.get("d4").map(|l| (l.line, l.kind)),
        Some((13, OpKind::Upsert))
    );
}

#[test]
fn gzip_batches_read_like_plain_ones() {
    let dir = tempfile::TempDir::new().unwrap();
    let gz = dir.path().join("load.jsonl.gz");
    let mut enc = GzEncoder::new(std::fs::File::create(&gz).unwrap(), Compression::default());
    enc.write_all(&std::fs::read(fixtures("valid/load.jsonl")).unwrap())
        .unwrap();
    enc.finish().unwrap();
    assert_eq!(ops(&gz), ops(&fixtures("valid/load.jsonl")));
}

#[test]
fn empty_batch_is_an_empty_plan() {
    let plan = Plan::build(BatchReader::new(&b""[..]).unwrap()).unwrap();
    assert!(plan.is_empty());
    assert_eq!(plan.format(), Format::Jsonl);
}

#[test]
fn analyzer_lowercases_and_drops_tokens_over_40_bytes() {
    let long_ok = "a".repeat(schema::MAX_TOKEN_BYTES);
    let too_long = "b".repeat(schema::MAX_TOKEN_BYTES + 1);
    let mut analyzer = schema::analyzer();
    let text = format!("Hello, WORLD {long_ok} {too_long} done");
    let mut stream = analyzer.token_stream(&text);
    let mut tokens = vec![];
    while stream.advance() {
        tokens.push(stream.token().text.clone());
    }
    assert_eq!(tokens, ["hello", "world", long_ok.as_str(), "done"]);
}

#[test]
fn schema_indexes_text_attrs_and_source() {
    let s = SpockSchema::new();
    let index = Index::create_in_ram(s.schema.clone());
    schema::register_analyzer(&index);
    let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
    let (_, ops) = ops(&fixtures("valid/load.jsonl"));
    for op in &ops {
        let Op::Upsert(doc) = op else { unreachable!() };
        writer.add_document(s.document(doc).unwrap()).unwrap();
    }
    writer.commit().unwrap();
    let searcher = index.reader().unwrap().searcher();

    let parser = QueryParser::for_index(&index, vec![s.title, s.body]);
    let q = parser.parse_query("TANTIVY").unwrap();
    assert_eq!(searcher.search(&q, &Count).unwrap(), 1);

    let phrase = PhraseQuery::new(vec![
        Term::from_field_text(s.body, "table"),
        Term::from_field_text(s.body, "format"),
    ]);
    assert_eq!(searcher.search(&phrase, &Count).unwrap(), 1);

    let attr = |path: &str, value: &str| {
        let mut t = Term::from_field_json_path(s.attrs, path, false);
        t.append_type_and_str(value);
        TermQuery::new(t, IndexRecordOption::Basic)
    };
    assert_eq!(searcher.search(&attr("lang", "en"), &Count).unwrap(), 3);
    let url = attr("url", "https://example.org/s3");
    assert_eq!(searcher.search(&url, &Count).unwrap(), 1);

    let id = TermQuery::new(Term::from_field_text(s.id, "d5"), IndexRecordOption::Basic);
    let hits = searcher
        .search(&id, &TopDocs::with_limit(1).order_by_score())
        .unwrap();
    let stored: TantivyDocument = searcher.doc(hits[0].1).unwrap();
    let source = stored.get_first(s.source).unwrap().as_str().unwrap();
    let json: serde_json::Value = serde_json::from_str(source).unwrap();
    assert_eq!(
        json,
        serde_json::json!({
            "id": "d5",
            "title": "Recherche",
            "body": "La recherche plein texte sur le stockage objet.",
            "fields": {"lang": "fr"}
        })
    );
}

fn parse_entries(input: &str, field: Option<&str>) -> Vec<spock::Result<Entry>> {
    BatchReader::new_with(
        std::io::Cursor::new(input.as_bytes().to_vec()),
        BatchOptions::default(),
    )
    .unwrap()
    .with_timestamp_field(field)
    .collect()
}

fn upsert_doc(entries: &[spock::Result<Entry>], i: usize) -> &spock::format::schema::Doc {
    match &entries[i].as_ref().unwrap().op {
        Op::Upsert(doc) => doc,
        other => panic!("{other:?}"),
    }
}

#[test]
fn timestamp_config_validates_names_and_names_the_property() {
    assert_eq!(
        TimestampConfig::from_property(None).unwrap(),
        TimestampConfig::none()
    );
    for good in ["@timestamp", "ts", "created_at", "event-time"] {
        let config = TimestampConfig::from_property(Some(good)).unwrap();
        assert_eq!(config.field(), Some(good));
        assert_eq!(config.property_value().unwrap().as_deref(), Some(good));
    }
    let long = "x".repeat(65);
    for bad in [
        "",
        "a.b",
        ".",
        "url",
        "title",
        "body",
        "fields",
        "op",
        long.as_str(),
    ] {
        let err = TimestampConfig::from_property(Some(bad)).unwrap_err();
        assert!(
            matches!(&err, Error::Invalid(m) if m.contains(TIMESTAMP_PROPERTY)),
            "{bad:?}: {err}"
        );
    }
    let err = TimestampConfig::from_property(Some("op")).unwrap_err();
    match &err {
        Error::Invalid(m) => {
            assert!(m.contains("reserved"), "{m}");
            for name in ["_id", "attrs", "op", "title", "url"] {
                assert!(m.contains(name), "{name}: {m}");
            }
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn timestamp_schema_adds_a_sixth_date_fast_field_after_source() {
    let legacy = AnalyzerConfig::legacy();
    let plain = SpockSchema::with_analyzers(&legacy);
    assert_eq!(plain.schema.num_fields(), 5);
    assert!(plain.timestamp_field().is_none());
    assert!(plain.timestamp_name().is_none());
    assert!(plain.schema.get_field("@timestamp").is_err());

    let config = TimestampConfig::from_property(Some("@timestamp")).unwrap();
    let ts = SpockSchema::with_analyzers_and_timestamp(&legacy, &config);
    assert_eq!(ts.schema.num_fields(), 6);
    assert_eq!(ts.timestamp_name(), Some("@timestamp"));
    let field = ts.timestamp_field().unwrap();
    assert_eq!(field.field_id(), 5);
    assert_eq!(ts.schema.get_field("@timestamp").unwrap(), field);
    for (name, expected) in [
        ("_id", ts.id),
        ("title", ts.title),
        ("body", ts.body),
        ("attrs", ts.attrs),
        ("_source", ts.source),
    ] {
        assert_eq!(ts.schema.get_field(name).unwrap(), expected, "{name}");
    }
    match ts.schema.get_field_entry(field).field_type() {
        FieldType::Date(opts) => {
            assert!(opts.is_fast());
            assert!(!opts.is_indexed());
            assert!(!opts.is_stored());
            assert_eq!(opts.get_precision(), DateTimePrecision::Milliseconds);
        }
        other => panic!("timestamp field is {other:?}"),
    }
}

#[test]
fn jsonl_and_bulk_lift_the_configured_timestamp_and_keep_it_out_of_fields() {
    let jsonl = concat!(
        "{\"op\":\"upsert\",\"id\":\"a\",\"title\":\"t\",\"body\":\"b\",",
        "\"@timestamp\":1797768000123,\"fields\":{\"group\":\"g\"}}\n",
        "{\"op\":\"upsert\",\"id\":\"b\",\"title\":\"t\",\"body\":\"b\"}\n"
    );
    let entries = parse_entries(jsonl, Some("@timestamp"));
    let a = upsert_doc(&entries, 0);
    assert_eq!(a.timestamp, Some(1_797_768_000_123));
    assert_eq!(a.fields.keys().collect::<Vec<_>>(), ["group"]);
    assert!(!a.fields.contains_key("@timestamp"));
    let b = upsert_doc(&entries, 1);
    assert_eq!(b.timestamp, None);
    assert!(b.fields.is_empty());

    // Stored `_source` carries the configured name at the top level, not under `fields`.
    let config = TimestampConfig::from_property(Some("@timestamp")).unwrap();
    let schema = SpockSchema::with_analyzers_and_timestamp(&AnalyzerConfig::legacy(), &config);
    let stored = schema.document(a).unwrap();
    let source = stored.get_first(schema.source).unwrap().as_str().unwrap();
    let value: serde_json::Value = serde_json::from_str(source).unwrap();
    assert_eq!(value["@timestamp"], 1_797_768_000_123i64);
    assert!(value["fields"].get("@timestamp").is_none());
    let date = stored.get_first(schema.timestamp_field().unwrap()).unwrap();
    let dt = date
        .as_datetime()
        .unwrap_or_else(|| panic!("timestamp value is {date:?}"));
    assert_eq!(dt.into_timestamp_millis(), 1_797_768_000_123);

    let bulk = concat!(
        "{\"index\":{\"_index\":\"idx\",\"_id\":\"a\"}}\n",
        "{\"title\":\"t\",\"body\":\"b\",\"@timestamp\":1797768000456,\"group\":\"g\"}\n",
        "{\"index\":{\"_index\":\"idx\",\"_id\":\"b\"}}\n",
        "{\"title\":\"t\",\"body\":\"b\"}\n"
    );
    let entries = parse_entries(bulk, Some("@timestamp"));
    let a = upsert_doc(&entries, 0);
    assert_eq!(a.timestamp, Some(1_797_768_000_456));
    assert_eq!(a.fields.keys().collect::<Vec<_>>(), ["group"]);
    let b = upsert_doc(&entries, 1);
    assert_eq!(b.timestamp, None);
    assert!(b.fields.is_empty());
}

#[test]
fn invalid_timestamp_values_fail_with_their_line_number() {
    let bad_values = [
        ("\"2026-12-20T12:00:00Z\"", "string"),
        ("1.5", "non-integer"),
        ("-1", "non-negative"),
        ("true", "bool"),
        ("9223372036855", "out of range"),
        ("9223372036854775807", "out of range"),
    ];
    for (raw, problem) in bad_values {
        let bad_line = format!(
            "{{\"op\":\"upsert\",\"id\":\"c\",\"title\":\"t\",\"body\":\"b\",\"@timestamp\":{raw}}}"
        );
        let jsonl = format!(
            "{}\n{}\n{bad_line}\n",
            "{\"op\":\"upsert\",\"id\":\"a\",\"title\":\"t\",\"body\":\"b\"}",
            "{\"op\":\"upsert\",\"id\":\"b\",\"title\":\"t\",\"body\":\"b\"}"
        );
        let err = Plan::build(
            BatchReader::new_with(
                std::io::Cursor::new(jsonl.into_bytes()),
                BatchOptions::default(),
            )
            .unwrap()
            .with_timestamp_field(Some("@timestamp")),
        )
        .unwrap_err();
        match err {
            Error::Batch { line, reason } => {
                assert_eq!(line, 3, "{raw}");
                assert!(reason.contains("@timestamp"), "{raw}: {reason}");
                assert!(reason.contains(problem), "{raw}: {reason}");
                assert!(reason.contains("integer"), "{raw}: {reason}");
            }
            other => panic!("{raw}: {other:?}"),
        }

        let bad_source = format!("{{\"title\":\"t\",\"body\":\"b\",\"@timestamp\":{raw}}}");
        let bulk = format!(
            "{}\n{}\n{}\n{bad_source}\n",
            "{\"index\":{\"_index\":\"idx\",\"_id\":\"a\"}}",
            "{\"title\":\"t\",\"body\":\"b\",\"@timestamp\":1}",
            "{\"index\":{\"_index\":\"idx\",\"_id\":\"b\"}}"
        );
        let err = Plan::build(
            BatchReader::new_with(
                std::io::Cursor::new(bulk.into_bytes()),
                BatchOptions::default(),
            )
            .unwrap()
            .with_timestamp_field(Some("@timestamp")),
        )
        .unwrap_err();
        match err {
            Error::Batch { line, reason } => {
                assert_eq!(line, 4, "{raw}");
                assert!(reason.contains("@timestamp"), "{raw}: {reason}");
                assert!(reason.contains(problem), "{raw}: {reason}");
            }
            other => panic!("{raw}: {other:?}"),
        }
    }
}

#[test]
fn without_the_property_timestamp_keys_keep_today_behavior() {
    let jsonl = "{\"op\":\"upsert\",\"id\":\"a\",\"title\":\"t\",\"body\":\"b\",\"@timestamp\":1797768000000}\n";
    let err = Plan::build(
        BatchReader::new_with(
            std::io::Cursor::new(jsonl.as_bytes().to_vec()),
            BatchOptions::default(),
        )
        .unwrap(),
    )
    .unwrap_err();
    assert!(matches!(err, Error::Batch { line: 1, .. }), "{err}");
    assert!(err.to_string().contains("unknown key"), "{err}");

    let bulk = concat!(
        "{\"index\":{\"_index\":\"idx\",\"_id\":\"a\"}}\n",
        "{\"title\":\"t\",\"body\":\"b\",\"@timestamp\":1797768000000}\n"
    );
    let entries = parse_entries(bulk, None);
    let a = upsert_doc(&entries, 0);
    assert_eq!(a.timestamp, None);
    assert_eq!(
        a.fields.get("@timestamp"),
        Some(&Attr::Num(1_797_768_000_000u64.into()))
    );
}

#[test]
fn nested_timestamp_key_is_reserved_on_contracted_indexes() {
    let jsonl_cases = [
        "{\"op\":\"upsert\",\"id\":\"bad\",\"title\":\"t\",\"body\":\"b\",\"fields\":{\"@timestamp\":\"2026-12-20T12:00:00Z\"}}",
        "{\"op\":\"upsert\",\"id\":\"bad\",\"title\":\"t\",\"body\":\"b\",\"@timestamp\":1797768000000,\"fields\":{\"@timestamp\":1797768000000}}",
    ];
    for bad_line in jsonl_cases {
        let jsonl = format!(
            "{}\n{bad_line}\n",
            "{\"op\":\"upsert\",\"id\":\"ok\",\"title\":\"t\",\"body\":\"b\"}"
        );
        let err = Plan::build(
            BatchReader::new_with(
                std::io::Cursor::new(jsonl.into_bytes()),
                BatchOptions::default(),
            )
            .unwrap()
            .with_timestamp_field(Some("@timestamp")),
        )
        .unwrap_err();
        match err {
            Error::Batch { line, reason } => {
                assert_eq!(line, 2, "{bad_line}");
                assert!(reason.contains("@timestamp"), "{bad_line}: {reason}");
                assert!(reason.contains("nested"), "{bad_line}: {reason}");
            }
            other => panic!("{bad_line}: {other:?}"),
        }
    }

    let bulk_cases = [
        "{\"title\":\"t\",\"body\":\"b\",\"fields\":{\"@timestamp\":\"2026-12-20T12:00:00Z\"}}",
        "{\"title\":\"t\",\"body\":\"b\",\"@timestamp\":1797768000000,\"fields\":{\"@timestamp\":1797768000000}}",
    ];
    for bad_source in bulk_cases {
        let bulk = format!("{{\"index\":{{\"_index\":\"idx\",\"_id\":\"bad\"}}}}\n{bad_source}\n");
        let err = Plan::build(
            BatchReader::new_with(
                std::io::Cursor::new(bulk.into_bytes()),
                BatchOptions::default(),
            )
            .unwrap()
            .with_timestamp_field(Some("@timestamp")),
        )
        .unwrap_err();
        match err {
            Error::Batch { line, reason } => {
                assert_eq!(line, 2, "{bad_source}");
                assert!(reason.contains("@timestamp"), "{bad_source}: {reason}");
                assert!(reason.contains("nested"), "{bad_source}: {reason}");
            }
            other => panic!("{bad_source}: {other:?}"),
        }
    }

    // Without the contract a nested `@timestamp` stays an ordinary field attribute.
    let legacy = "{\"op\":\"upsert\",\"id\":\"a\",\"title\":\"t\",\"body\":\"b\",\"fields\":{\"@timestamp\":\"2026-12-20T12:00:00Z\"}}\n";
    let entries = parse_entries(legacy, None);
    let a = upsert_doc(&entries, 0);
    assert_eq!(a.timestamp, None);
    assert_eq!(
        a.fields.get("@timestamp"),
        Some(&Attr::Str("2026-12-20T12:00:00Z".to_string()))
    );
}
