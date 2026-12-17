//! The Tantivy schema, the `default` analyzer and the document type.

use std::collections::BTreeMap;

use serde::Serialize;
use tantivy::schema::{
    Field, IndexRecordOption, JsonObjectOptions, OwnedValue, STORED, Schema, TextFieldIndexing,
    TextOptions,
};
use tantivy::tokenizer::{LowerCaser, RemoveLongFilter, SimpleTokenizer, TextAnalyzer};
use tantivy::{Index, TantivyDocument};

/// Name of the text analyzer; table property `spock.analyzer` records its version.
pub const ANALYZER: &str = "spock_default";
/// Table property that records the analyzer version.
pub const ANALYZER_PROPERTY: &str = "spock.analyzer";
/// Table property that records the on-storage format version.
pub const FORMAT_PROPERTY: &str = "spock.format";
/// Value of the `spock.format` table property.
pub const FORMAT_VERSION: &str = "1";
/// Value of the `spock.analyzer` table property.
pub const ANALYZER_VERSION: &str = "default-v1";
/// Longest token kept, in bytes (FR3).
pub const MAX_TOKEN_BYTES: usize = 40;

/// A flat attribute value: string, number or bool (FR2).
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Attr {
    Str(String),
    Num(serde_json::Number),
    Bool(bool),
}

/// A document (FR2). `_source` stores it as JSON.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Doc {
    pub id: String,
    pub title: String,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, Attr>,
}

/// Simple tokenizer, lower case, tokens over `MAX_TOKEN_BYTES` dropped.
pub fn analyzer() -> TextAnalyzer {
    TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(MAX_TOKEN_BYTES + 1))
        .filter(LowerCaser)
        .build()
}

/// Registers the analyzer on an index. Every index spock writes or opens needs it.
pub fn register_analyzer(index: &Index) {
    index.tokenizers().register(ANALYZER, analyzer());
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
}

impl Default for SpockSchema {
    fn default() -> Self {
        Self::new()
    }
}

impl SpockSchema {
    pub fn new() -> SpockSchema {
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
        let text = TextOptions::default().set_indexing_options(
            TextFieldIndexing::default()
                .set_tokenizer(ANALYZER)
                .set_index_option(IndexRecordOption::WithFreqsAndPositions),
        );
        let title = b.add_text_field("title", text.clone());
        let body = b.add_text_field("body", text);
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
        SpockSchema {
            schema: b.build(),
            id,
            title,
            body,
            attrs,
            source,
        }
    }

    /// The Tantivy document for `doc`: `attrs` holds `url` and every `fields` key.
    pub fn document(&self, doc: &Doc) -> TantivyDocument {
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
        let source = serde_json::to_string(doc).expect("a Doc always serializes");
        d.add_text(self.source, source);
        d
    }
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
