//! The Tantivy schema, the legacy analyzer and the document type.

use std::collections::BTreeMap;

use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize, Serializer};
use tantivy::schema::{
    DateOptions, DateTimePrecision, Field, FieldType, IndexRecordOption, JsonObjectOptions,
    OwnedValue, STORED, Schema, TextFieldIndexing, TextOptions,
};
use tantivy::tokenizer::{LowerCaser, RemoveLongFilter, SimpleTokenizer, TextAnalyzer};
use tantivy::{DateTime, Index, TantivyDocument};

use crate::format::analysis::AnalyzerConfig;
use crate::{Error, Result};

/// Name of the text analyzer; table property `spock.analyzer` records its version.
pub const ANALYZER: &str = "spock_default";
/// Table property that records the analyzer version.
pub const ANALYZER_PROPERTY: &str = "spock.analyzer";
/// Table property that names the optional document timestamp field.
pub const TIMESTAMP_PROPERTY: &str = "spock.timestamp-field";
/// Optional timestamp partition transform.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PartitionGranularity {
    #[default]
    None,
    Hour,
    Day,
}

/// Longest timestamp field name, in bytes.
pub const MAX_TIMESTAMP_FIELD_BYTES: usize = 64;
/// Greatest epoch-millisecond value whose nanosecond product fits in `i64` and therefore in a
/// Tantivy `DateTime` (`i64::MAX / 1_000_000`, i.e. 9_223_372_036_854).
pub const MAX_TIMESTAMP_MS: i64 = i64::MAX / 1_000_000;

/// Converts epoch milliseconds to a Tantivy `DateTime` without overflow. `None` when
/// `ms * 1_000_000` would overflow `i64` (the accepted positive range is
/// `0..=MAX_TIMESTAMP_MS`). This is the single bound used by ingest validation, the
/// timestamp range parser/translation and [`SpockSchema::document`].
pub fn date_time_from_millis(ms: i64) -> Option<DateTime> {
    ms.checked_mul(1_000_000)?;
    Some(DateTime::from_timestamp_millis(ms))
}
/// Table property that records the on-storage format version.
pub const FORMAT_PROPERTY: &str = "spock.format";
/// Value of the `spock.format` table property.
pub const FORMAT_VERSION: &str = "1";
/// Value of the `spock.analyzer` table property.
pub const ANALYZER_VERSION: &str = "default-v1";
/// Longest token kept, in bytes (FR3).
pub const MAX_TOKEN_BYTES: usize = 40;

/// The durable timestamp contract: an optional document field holding epoch milliseconds.
///
/// An index without `spock.timestamp-field` has no timestamp contract and keeps the five-field
/// schema. A configured name adds one typed date fast field after `_source`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TimestampConfig {
    field: Option<String>,
}

impl TimestampConfig {
    /// No timestamp contract.
    pub fn none() -> TimestampConfig {
        TimestampConfig::default()
    }

    /// A timestamp contract naming `field`; call [`TimestampConfig::validate`] (or create/open)
    /// to reject invalid names early.
    pub fn new(field: impl Into<String>) -> TimestampConfig {
        TimestampConfig {
            field: Some(field.into()),
        }
    }

    /// The configured field name, if any.
    pub fn field(&self) -> Option<&str> {
        self.field.as_deref()
    }

    /// Whether this configuration names a timestamp field.
    pub fn is_set(&self) -> bool {
        self.field.is_some()
    }

    fn check(field: &str) -> std::result::Result<(), String> {
        if field.is_empty() {
            return Err("field name must not be empty".into());
        }
        if field.len() > MAX_TIMESTAMP_FIELD_BYTES {
            return Err(format!(
                "field name is {} bytes, at most {MAX_TIMESTAMP_FIELD_BYTES} are allowed",
                field.len()
            ));
        }
        if field.contains('.') {
            return Err(format!("field name {field:?} must not contain '.'"));
        }
        const RESERVED: &[&str] = &[
            "_id", "_source", "attrs", "body", "fields", "id", "op", "title", "url",
        ];
        if RESERVED.contains(&field) {
            return Err(format!(
                "field name {field:?} is reserved by the document or schema \
                 (reserved: {})",
                RESERVED.join(", ")
            ));
        }
        Ok(())
    }

    /// Rejects an invalid timestamp field name before anything is written or opened.
    pub fn validate(&self) -> Result<()> {
        match &self.field {
            Some(field) => Self::check(field)
                .map_err(|why| Error::Invalid(format!("{TIMESTAMP_PROPERTY}: {why}"))),
            None => Ok(()),
        }
    }

    /// The value to persist in the `spock.timestamp-field` table property; absent when unset.
    pub fn property_value(&self) -> Result<Option<String>> {
        self.validate()?;
        Ok(self.field.clone())
    }

    /// Parses and validates the `spock.timestamp-field` table property. An absent property is
    /// no contract; every error is `Invalid` naming `spock.timestamp-field`.
    pub fn from_property(value: Option<&str>) -> Result<TimestampConfig> {
        let Some(value) = value else {
            return Ok(TimestampConfig::none());
        };
        let config = TimestampConfig::new(value);
        config.validate()?;
        Ok(config)
    }
}

/// A flat attribute value: string, number or bool (FR2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Attr {
    Str(String),
    Num(serde_json::Number),
    Bool(bool),
}

/// A document (FR2). `_source` stores it as JSON.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Doc {
    pub id: String,
    pub title: String,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, Attr>,
    /// Epoch milliseconds for the index's configured timestamp field, if present.
    #[serde(skip)]
    pub timestamp: Option<i64>,
}

/// Simple tokenizer, lower case, tokens over `MAX_TOKEN_BYTES` dropped.
pub fn analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(MAX_TOKEN_BYTES + 1))
        .filter(LowerCaser)
        .build()
}

/// Registers the legacy analyzer on an index. Every index spock writes or opens needs the
/// analyzers its `spock.analyzer` property selects; this is the legacy profile only.
pub fn register_analyzer(index: &Index) {
    index.tokenizers().register(ANALYZER, analyzer());
}

/// The `DateOptions` of the timestamp field.
///
/// Tantivy 0.27 adds a date field with `SchemaBuilder::add_date_field(name, impl Into<DateOptions>)`.
/// A `DateOptions::default()` field is not indexed, not stored and not fast, with `Seconds`
/// precision. `DateTime` is i64 UTC nanoseconds internally (`from_timestamp_millis(ms)` stores
/// `ms * 1_000_000`), and the fast-field writer truncates values to the configured
/// `DateTimePrecision`. We set fast and `Milliseconds` so the columnar column preserves epoch
/// milliseconds; leaving it at the default `Seconds` would drop them. The field is not stored
/// and not indexed, so it adds no stored bytes, postings or fieldnorms (BM25 is untouched).
fn timestamp_options() -> DateOptions {
    DateOptions::default()
        .set_fast()
        .set_precision(DateTimePrecision::Milliseconds)
}

/// The spock Tantivy schema and its fields.
#[derive(Clone, Debug)]
pub struct SpockSchema {
    pub schema: Schema,
    pub id: Field,
    pub title: Field,
    pub body: Field,
    pub attrs: Field,
    pub source: Field,
    timestamp: Option<Field>,
    timestamp_name: Option<String>,
}

impl Default for SpockSchema {
    fn default() -> Self {
        Self::new()
    }
}

impl SpockSchema {
    /// The schema with the legacy `default-v1` analyzer on `title` and `body`.
    pub fn new() -> SpockSchema {
        Self::with_analyzers(&AnalyzerConfig::legacy())
    }

    /// The schema with the analyzers `config` assigns to `title` and `body`.
    pub fn with_analyzers(config: &AnalyzerConfig) -> SpockSchema {
        Self::with_analyzers_and_timestamp(config, &TimestampConfig::none())
    }

    /// [`SpockSchema::with_analyzers_and_timestamp`] with a shorter name.
    pub fn with_timestamp(analyzers: &AnalyzerConfig, timestamp: &TimestampConfig) -> SpockSchema {
        Self::with_analyzers_and_timestamp(analyzers, timestamp)
    }

    /// The schema with `analyzers` on `title` and `body`, and, when `timestamp` names a field,
    /// one typed date fast field appended after `_source` so existing field ids are unchanged.
    pub fn with_analyzers_and_timestamp(
        config: &AnalyzerConfig,
        timestamp: &TimestampConfig,
    ) -> SpockSchema {
        let mut b = Schema::builder();
        // `_id` and `attrs` are never scored by length, so they carry no fieldnorms.
        let id_indexing = TextFieldIndexing::default()
            .set_tokenizer("raw")
            .set_index_option(IndexRecordOption::Basic)
            .set_fieldnorms(false);
        let id = b.add_text_field(
            "_id",
            TextOptions::default()
                .set_indexing_options(id_indexing)
                .set_stored(),
        );
        let text = |tokenizer: &str| {
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer(tokenizer)
                    .set_index_option(IndexRecordOption::WithFreqsAndPositions),
            )
        };
        let title = b.add_text_field("title", text(&config.title_tokenizer()));
        let body = b.add_text_field("body", text(&config.body_tokenizer()));
        let attrs = b.add_json_field(
            "attrs",
            JsonObjectOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer("raw")
                    .set_index_option(IndexRecordOption::Basic)
                    .set_fieldnorms(false),
            ),
        );
        let source = b.add_text_field("_source", STORED);
        let timestamp_name = timestamp.field().map(str::to_string);
        let timestamp = timestamp
            .field()
            .map(|name| b.add_date_field(name, timestamp_options()));
        SpockSchema {
            schema: b.build(),
            id,
            title,
            body,
            attrs,
            source,
            timestamp,
            timestamp_name,
        }
    }

    /// The typed date fast-field handle of the configured timestamp field, if any.
    pub fn timestamp_field(&self) -> Option<Field> {
        self.timestamp
    }

    /// The configured timestamp field name, if any.
    pub fn timestamp_name(&self) -> Option<&str> {
        self.timestamp_name.as_deref()
    }

    /// The Tantivy document for `doc`: `attrs` holds `url` and every `fields` key. A
    /// configured timestamp is converted through [`date_time_from_millis`]; an epoch-millisecond
    /// value whose nanosecond product overflows `i64` is `Error::Invalid` naming the field.
    pub fn document(&self, doc: &Doc) -> Result<TantivyDocument> {
        if let Some(name) = self.timestamp_name()
            && doc.fields.contains_key(name)
        {
            return Err(Error::Invalid(format!(
                "timestamp field {name:?} must not appear in nested attributes; the top-level key \
                 is the only timestamp value on a contracted index"
            )));
        }
        let mut d = TantivyDocument::new();
        d.add_text(self.id, &doc.id);
        d.add_text(self.title, &doc.title);
        d.add_text(self.body, &doc.body);
        let mut attrs: BTreeMap<String, OwnedValue> = doc
            .fields
            .iter()
            .map(|(k, v)| (k.clone(), attr_value(v)))
            .collect();
        if let Some(url) = &doc.url {
            attrs.insert("url".into(), OwnedValue::Str(url.clone()));
        }
        if !attrs.is_empty() {
            d.add_object(self.attrs, attrs);
        }
        let timestamp = self.timestamp_name().zip(doc.timestamp);
        if let (Some(field), Some(ms)) = (self.timestamp, doc.timestamp) {
            let name = self.timestamp_name().unwrap_or("timestamp");
            let dt = date_time_from_millis(ms).ok_or_else(|| {
                Error::Invalid(format!(
                    "timestamp field {name:?}: epoch-millisecond integer {ms} is out of range \
                     for a Tantivy DateTime (representable range is \
                     -{MAX_TIMESTAMP_MS}..={MAX_TIMESTAMP_MS})"
                ))
            })?;
            d.add_date(field, dt);
        }
        let source =
            serde_json::to_string(&SourceJson { doc, timestamp }).expect("a Doc always serializes");
        d.add_text(self.source, source);
        Ok(d)
    }
}

/// The stored `_source` object: the document fields, with the timestamp (if any) at the top
/// level under the configured name rather than duplicated under `fields`.
struct SourceJson<'a> {
    doc: &'a Doc,
    timestamp: Option<(&'a str, i64)>,
}

impl Serialize for SourceJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let doc = self.doc;
        let len = 3
            + usize::from(doc.url.is_some())
            + usize::from(!doc.fields.is_empty())
            + usize::from(self.timestamp.is_some());
        let mut map = serializer.serialize_map(Some(len))?;
        map.serialize_entry("id", &doc.id)?;
        map.serialize_entry("title", &doc.title)?;
        map.serialize_entry("body", &doc.body)?;
        if let Some(url) = &doc.url {
            map.serialize_entry("url", url)?;
        }
        if !doc.fields.is_empty() {
            map.serialize_entry("fields", &doc.fields)?;
        }
        if let Some((name, ms)) = self.timestamp {
            map.serialize_entry(name, &ms)?;
        }
        map.end()
    }
}

/// Checks that a Tantivy schema has the spock fields at the ids `fields` uses, the analyzers
/// `config` assigns to `title` and `body`, exact `raw` tokenizers for `_id` and `attrs`, and
/// the configured timestamp date fast field when `fields` has a timestamp contract.
pub fn check_schema(schema: &Schema, fields: &SpockSchema, config: &AnalyzerConfig) -> Result<()> {
    let same = [
        ("_id", fields.id),
        ("title", fields.title),
        ("body", fields.body),
        ("attrs", fields.attrs),
        ("_source", fields.source),
    ]
    .iter()
    .all(|(name, field)| schema.get_field(name).ok() == Some(*field));
    if !same {
        return Err(Error::Invalid(
            "segment schema is not the spock schema".into(),
        ));
    }
    if let (Some(name), Some(field)) = (fields.timestamp_name(), fields.timestamp_field()) {
        let ok = schema.get_field(name).ok() == Some(field)
            && matches!(
                schema.get_field_entry(field).field_type(),
                FieldType::Date(opts) if *opts == timestamp_options()
            );
        if !ok {
            return Err(Error::Invalid(format!(
                "segment schema timestamp field {name:?} is not the spock date fast field"
            )));
        }
    }
    let text_tokenizer = |field: Field| match schema.get_field_entry(field).field_type() {
        FieldType::Str(opts) => opts
            .get_indexing_options()
            .map(|i| i.tokenizer().to_string()),
        _ => None,
    };
    for (name, field, expected) in [
        ("title", fields.title, config.title_tokenizer()),
        ("body", fields.body, config.body_tokenizer()),
        ("_id", fields.id, "raw".to_string()),
    ] {
        let got = text_tokenizer(field);
        if got.as_deref() != Some(expected.as_str()) {
            return Err(Error::Invalid(format!(
                "segment schema tokenizer for {name} is {got:?}, expected {expected:?}"
            )));
        }
    }
    let attrs = match schema.get_field_entry(fields.attrs).field_type() {
        FieldType::JsonObject(opts) => opts
            .get_text_indexing_options()
            .map(|i| i.tokenizer().to_string()),
        _ => None,
    };
    if attrs.as_deref() != Some("raw") {
        return Err(Error::Invalid(format!(
            "segment schema tokenizer for attrs is {attrs:?}, expected \"raw\""
        )));
    }
    Ok(())
}

/// [`check_schema`] for a segment meta's serialized schema JSON.
pub fn check_schema_json(
    schema: &serde_json::Value,
    fields: &SpockSchema,
    config: &AnalyzerConfig,
) -> Result<()> {
    let schema: Schema = serde_json::from_value(schema.clone())
        .map_err(|e| Error::Invalid(format!("segment schema is not valid: {e}")))?;
    check_schema(&schema, fields, config)
}

fn attr_value(v: &Attr) -> OwnedValue {
    match v {
        Attr::Str(s) => OwnedValue::Str(s.clone()),
        Attr::Bool(b) => OwnedValue::Bool(*b),
        Attr::Num(n) => match (n.as_i64(), n.as_u64(), n.as_f64()) {
            (Some(i), _, _) => OwnedValue::I64(i),
            (_, Some(u), _) => OwnedValue::U64(u),
            (_, _, f) => OwnedValue::F64(f.unwrap_or(f64::NAN)),
        },
    }
}
