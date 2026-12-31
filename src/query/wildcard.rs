//! Bounded trailing-prefix wildcard (`PREFIX*`) and prefix-equivalent regex (`/LITERAL.*/`)
//! support for OpenSearch `query_string`.
//!
//! The slice accepts one unquoted trailing-prefix wildcard or one prefix-equivalent regex as
//! the entire `query_string.query`, only when `analyze_wildcard: true`:
//!
//! - `PREFIX*` / `/LITERAL.*/` search Spock's default text fields `title` and `body`;
//! - `body:PREFIX*` / `body:/LITERAL.*/` search `body`;
//! - `title:PREFIX*` / `title:/LITERAL.*/` search `title`.
//!
//! The prefix/literal is case-preserving input analyzed by each searched field's configured
//! analyzer and must analyze to exactly one token per field. Validation and token analysis are
//! pure in-memory work; no store read happens for rejected forms. The accepted query expands
//! the exact half-open term range from [`crate::query::search::prefix_bounds`] and is bounded
//! to [`MAX_WILDCARD_PREFIX_TERMS`] matching term-dictionary entries summed across all searched
//! fields and segments. The warm phase enumerates the dictionary asynchronously first and
//! refuses overflow with an OpenSearch-shaped 400 error before any postings are warmed.
//!
//! Existing `*` match-all, `field:*` exists, quoted phrase prefixes, general regexes and all
//! other query syntax are intentionally left to the existing parser unchanged. Unsupported
//! regex forms are rejected explicitly. No analyzer or index-format changes are made by this
//! module.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Bound;
use std::sync::Arc;

use futures::future::try_join_all;
use tantivy::query::{BooleanQuery, Occur, Query, RangeQuery};
use tantivy::query_grammar::{self, Delimiter, UserInputAst, UserInputLeaf};
use tantivy::schema::{Field, Term};
use tantivy::{Index, InvertedIndexReader, Searcher};

use crate::Error;
use crate::format::schema::SpockSchema;
use crate::query::opensearch::OsError;
use crate::query::search::prefix_bounds;
use crate::query::synonyms::analyzed_tokens;
use crate::storage::spawn_blocking;

/// Maximum number of matching dictionary term entries one wildcard clause may expand to,
/// summed over every searched field and segment. Parallel to `MAX_K`.
pub const MAX_WILDCARD_PREFIX_TERMS: usize = 1_000;

/// Maximum raw prefix length in UTF-8 bytes (before the trailing `*`).
pub const MAX_WILDCARD_PREFIX_BYTES: usize = 256;

/// A built-in text field a wildcard clause may search.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WildcardField {
    Title,
    Body,
}

impl WildcardField {
    /// The field name used in query text and error messages.
    pub fn name(self) -> &'static str {
        match self {
            WildcardField::Title => "title",
            WildcardField::Body => "body",
        }
    }

    fn field_id(self, fields: &SpockSchema) -> Field {
        match self {
            WildcardField::Title => fields.title,
            WildcardField::Body => fields.body,
        }
    }
}

impl fmt::Display for WildcardField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The result of classifying one `query_string.query` for this slice.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WildcardQueryOutcome {
    /// The query is not a wildcard or prefix-equivalent regex form owned by this module. The
    /// existing parser handles it unchanged (including `*`, `field:*`, quoted phrase prefixes
    /// and ordinary syntax).
    Unchanged,
    /// A syntactically accepted single trailing-prefix wildcard or prefix-equivalent regex
    /// clause, before token analysis. For a regex the `prefix` field holds the literal without
    /// the `/.../` delimiters or trailing `.*`.
    Prefix(ParsedPrefixWildcard),
}

/// Private classification result that tells the parser entry point whether an accepted
/// `Prefix` came from a regex leaf, so regex-specific analyzer error wording stays private
/// and does not add a public outcome variant.
struct ClassifiedQueryString {
    outcome: WildcardQueryOutcome,
    regex: bool,
}

/// A syntactically accepted prefix wildcard before field analysis.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedPrefixWildcard {
    /// Explicit `title:`/`body:` scope, or `None` for the default `title` + `body` union.
    pub field: Option<WildcardField>,
    /// Raw prefix without the trailing `*`, preserving case.
    pub prefix: String,
}

/// One analyzed prefix target field and its exact half-open term range.
#[derive(Clone, Debug)]
pub struct PrefixTarget {
    /// Which built-in text field this target is.
    pub field: WildcardField,
    /// The schema field id.
    pub field_id: Field,
    /// The single token the prefix analyzes to under this field's configured analyzer.
    pub token: String,
    /// Inclusive lower dictionary bound: `prefix`.
    pub lower: Bound<Term>,
    /// Exclusive upper dictionary bound: the exclusive end of strings starting with `prefix`.
    pub upper: Bound<Term>,
}

impl PrefixTarget {
    /// The field name used in messages.
    pub fn field_name(&self) -> &'static str {
        self.field.name()
    }
}

/// The accepted wildcard query plan: raw prefix, analyzed targets and term ranges. The plan is
/// also what the warm phase enumerates before warming postings.
#[derive(Clone, Debug)]
pub struct WildcardPlan {
    prefix: String,
    targets: Vec<PrefixTarget>,
}

impl WildcardPlan {
    /// The raw prefix supplied in the query text, case preserved.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// The searched fields in deterministic order: `title` then `body` for an unfielded
    /// wildcard, or the single explicit field.
    pub fn targets(&self) -> &[PrefixTarget] {
        &self.targets
    }

    /// The Tantivy query for this wildcard: a `RangeQuery` per target over its exact prefix
    /// bounds, combined as a `BooleanQuery(Should)` for the unfielded `title` + `body` union.
    pub fn build_query(&self) -> Box<dyn Query> {
        let mut queries: Vec<Box<dyn Query>> = self
            .targets
            .iter()
            .map(|target| {
                Box::new(RangeQuery::new(target.lower.clone(), target.upper.clone()))
                    as Box<dyn Query>
            })
            .collect();
        match queries.len() {
            0 => Box::new(BooleanQuery::new(Vec::new())),
            1 => queries.pop().expect("one query"),
            _ => Box::new(BooleanQuery::new(
                queries.into_iter().map(|q| (Occur::Should, q)).collect(),
            )),
        }
    }

    /// Wraps [`WildcardPlan::build_query`] in a [`WildcardQuery`] that still carries the plan,
    /// so a top-level warm path can downcast and find the wildcard expansion plan.
    pub fn into_query(self) -> Box<dyn Query> {
        Box::new(WildcardQuery::new(self))
    }
}

/// A query carrying its wildcard plan for a top-level warm path that downcasts the query.
/// Nested use (for example inside a bool clause) must collect `plan` into the enclosing warm
/// plan instead of relying on a top-level downcast.
pub struct WildcardQuery {
    inner: Box<dyn Query>,
    plan: WildcardPlan,
}

impl Clone for WildcardQuery {
    fn clone(&self) -> WildcardQuery {
        WildcardQuery {
            inner: self.inner.box_clone(),
            plan: self.plan.clone(),
        }
    }
}

impl WildcardQuery {
    /// Builds the range query for `plan` and keeps the plan alongside it.
    pub fn new(plan: WildcardPlan) -> WildcardQuery {
        let inner = plan.build_query();
        WildcardQuery { inner, plan }
    }

    /// The wildcard expansion/warm plan of this query.
    pub fn plan(&self) -> &WildcardPlan {
        &self.plan
    }

    /// The wildcard plan if `query` is a top-level [`WildcardQuery`].
    pub fn plan_of(query: &dyn Query) -> Option<&WildcardPlan> {
        query.downcast_ref::<WildcardQuery>().map(|q| &q.plan)
    }

    /// The underlying range query.
    pub fn into_inner(self) -> Box<dyn Query> {
        self.inner
    }
}

impl fmt::Debug for WildcardQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WildcardQuery")
            .field("prefix", &self.plan.prefix)
            .field("inner", &self.inner)
            .finish()
    }
}

impl Query for WildcardQuery {
    fn weight(
        &self,
        enable_scoring: tantivy::query::EnableScoring<'_>,
    ) -> tantivy::Result<Box<dyn tantivy::query::Weight>> {
        self.inner.weight(enable_scoring)
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        self.inner.query_terms(visitor);
    }
}

/// Validates a raw prefix before analysis: non-empty, at most
/// [`MAX_WILDCARD_PREFIX_BYTES`] UTF-8 bytes, and free of wildcard, regex, quote, boolean,
/// grouping, boost, range/set and field punctuation. Returns a 400
/// `illegal_argument_exception` on rejection.
pub fn validate_prefix(prefix: &str) -> Result<(), OsError> {
    if prefix.is_empty() {
        return Err(OsError::illegal(
            "wildcard prefix must not be empty; a wildcard query is PREFIX*",
        ));
    }
    if prefix.len() > MAX_WILDCARD_PREFIX_BYTES {
        return Err(OsError::illegal(format!(
            "wildcard prefix {:?} is {} UTF-8 bytes, more than the maximum of \
             {MAX_WILDCARD_PREFIX_BYTES}",
            prefix,
            prefix.len()
        )));
    }
    for (offset, ch) in prefix.char_indices() {
        if ch.is_whitespace() {
            return Err(OsError::illegal(format!(
                "wildcard prefix {:?} contains whitespace at byte {offset}; wildcard clauses \
                 are a single unquoted term and do not compose with other clauses",
                prefix
            )));
        }
        if ch.is_control() {
            return Err(OsError::illegal(format!(
                "wildcard prefix {:?} contains a control character at byte {offset}",
                prefix
            )));
        }
        if is_forbidden_prefix_char(ch) {
            return Err(OsError::illegal(format!(
                "wildcard prefix {:?} contains unsupported character {ch:?} at byte {offset}; \
                 wildcards only support a single trailing '*' on a literal prefix and do not \
                 compose with wildcard, regex, quote, boolean, grouping, boost or range/set \
                 syntax",
                prefix
            )));
        }
    }
    Ok(())
}

fn is_forbidden_prefix_char(ch: char) -> bool {
    matches!(
        ch,
        '*' | '?'
            | '/'
            | '\\'
            | '"'
            | '\''
            | ':'
            | '('
            | ')'
            | '['
            | ']'
            | '{'
            | '}'
            | '^'
            | '~'
            | '+'
            | '-'
            | '!'
            | '&'
            | '|'
            | ','
            | ';'
            | '<'
            | '>'
            | '='
    )
}

/// Classifies one `query_string.query` for the first-slice wildcard and prefix-equivalent
/// regex rules by inspecting the parsed Tantivy grammar leaves rather than matching raw query
/// strings.
///
/// - Existing quoted phrase-prefix literals (`"two words"*`, including inside boolean or
///   grouped queries), ordinary quoted phrases containing punctuation (`"what?"`, `"Http*"`,
///   `"/Http.*/"`), `IN [...]` sets, `[...]`/`{...}` ranges, standalone `*` match-all
///   compositions and `field:*` exists forms contain no unquoted wildcard/regex leaf and route
///   unchanged to the existing parser and warm path.
/// - A single top-level `Regex` leaf is accepted only as the whole allowed prefix-equivalent
///   form `/LITERAL.*/`, `body:/LITERAL.*/` or `title:/LITERAL.*/` with `analyze_wildcard:
///   true`; every other regex leaf, nested/composed regex, unrecognized regex-looking slash
///   token and malformed regex form is rejected as an OpenSearch-shaped 400
///   `illegal_argument_exception` before any store read.
/// - Only unquoted `Literal` leaves containing `*` or `?` are wildcard candidates. A candidate
///   is accepted only when the whole query is the single allowed trailing-prefix form
///   (`PREFIX*`, `body:PREFIX*` or `title:PREFIX*`) with `analyze_wildcard: true`; every other
///   candidate (composed unquoted wildcard, invalid shape, unsupported field) is rejected as
///   an OpenSearch-shaped 400 `illegal_argument_exception` before any store read.
pub fn classify_query_string(
    query: &str,
    analyze_wildcard: bool,
) -> Result<WildcardQueryOutcome, OsError> {
    classify_query_string_with_kind(query, analyze_wildcard).map(|classified| classified.outcome)
}

fn classify_query_string_with_kind(
    query: &str,
    analyze_wildcard: bool,
) -> Result<ClassifiedQueryString, OsError> {
    let unchanged = || ClassifiedQueryString {
        outcome: WildcardQueryOutcome::Unchanged,
        regex: false,
    };
    let prefix = |parsed: ParsedPrefixWildcard, regex: bool| ClassifiedQueryString {
        outcome: WildcardQueryOutcome::Prefix(parsed),
        regex,
    };
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return Ok(unchanged());
    }
    let Ok(ast) = query_grammar::parse_query(trimmed) else {
        // Keep an explicit regex rejection for malformed regex-looking slash forms that cannot
        // be parsed; ordinary slash-bearing literals such as `/api/v1` are not regex-like, and
        // the existing parser reports other malformed syntax.
        if has_regex_like_token(trimmed) || is_regex_query(trimmed) {
            return Err(regex_rejection(trimmed));
        }
        if trimmed.contains('*') || trimmed.contains('?') {
            return Err(reject_wildcard_query(trimmed));
        }
        return Ok(unchanged());
    };
    if let UserInputAst::Leaf(leaf) = &ast
        && let UserInputLeaf::Regex { field, pattern } = leaf.as_ref()
    {
        return classify_regex_leaf(trimmed, field.as_deref(), pattern, analyze_wildcard);
    }
    let mut unquoted_wildcards = 0usize;
    let mut saw_regex = false;
    inspect_grammar_leaves(&ast, &mut unquoted_wildcards, &mut saw_regex);
    // A malformed regex-looking slash token that parsed as an ordinary literal
    // (`/Http.*/i`, `/Http.*`), a nested regex leaf, or a paren/boost/negation composition
    // around a regex is rejected explicitly rather than reaching the native parser or
    // storage. Ordinary slash-bearing literals (`body:/api/v1`, `/api/v1`) are not matched
    // by the regex-like token test and stay on the existing parser path.
    if saw_regex || has_regex_like_token(trimmed) {
        return Err(regex_rejection(trimmed));
    }
    if unquoted_wildcards == 0 {
        return Ok(unchanged());
    }
    let parsed = parse_prefix_wildcard_clause(trimmed)?;
    if !analyze_wildcard {
        return Err(OsError::illegal(format!(
            "query_string wildcard query {trimmed:?} requires analyze_wildcard: true"
        )));
    }
    Ok(prefix(parsed, false))
}

fn classify_regex_leaf(
    query: &str,
    ast_field: Option<&str>,
    pattern: &str,
    analyze_wildcard: bool,
) -> Result<ClassifiedQueryString, OsError> {
    // The grammar AST collapses parentheses and a leading `+` into a bare leaf, so require the
    // raw trimmed query to be exactly the single slash-delimited term shape as well.
    let Some((raw_field, raw_pattern)) = parse_regex_raw_shape(query) else {
        return Err(regex_rejection(query));
    };
    if raw_field != ast_field || raw_pattern != pattern {
        return Err(regex_rejection(query));
    }
    let field = match ast_field {
        None => None,
        Some("title") => Some(WildcardField::Title),
        Some("body") => Some(WildcardField::Body),
        Some(other) => {
            return Err(OsError::illegal(format!(
                "query_string regex on field [{other}] is not supported; regex queries only \
                 search title, body or the default title and body fields"
            )));
        }
    };
    let literal = regex_prefix_literal(pattern)?;
    if !analyze_wildcard {
        return Err(OsError::illegal(format!(
            "query_string regex query {query:?} requires analyze_wildcard: true"
        )));
    }
    Ok(ClassifiedQueryString {
        outcome: WildcardQueryOutcome::Prefix(ParsedPrefixWildcard {
            field,
            prefix: literal.to_string(),
        }),
        regex: true,
    })
}

/// Splits the exact top-level `[/LITERAL.*/]`, `[body:/LITERAL.*/]` or
/// `[title:/LITERAL.*/]` raw shape into optional field and the pattern between slashes.
/// Whitespace, parentheses, boosts, negation, boolean composition and trailing flags do not
/// match.
fn parse_regex_raw_shape(query: &str) -> Option<(Option<&str>, &str)> {
    let (field, rest) = match split_field_scope(query) {
        Some((name, rest)) => (Some(name), rest),
        None => (None, query),
    };
    if rest.len() < 2 || !rest.starts_with('/') || !rest.ends_with('/') {
        return None;
    }
    let pattern = &rest[1..rest.len() - 1];
    if pattern.contains('/') || pattern.chars().any(char::is_whitespace) {
        return None;
    }
    Some((field, pattern))
}

fn regex_prefix_literal(pattern: &str) -> Result<&str, OsError> {
    let Some(literal) = pattern.strip_suffix(".*") else {
        return Err(OsError::illegal(format!(
            "query_string regex pattern /{pattern}/ is not supported: only the prefix-equivalent \
             form /LITERAL.*/ (or body:/LITERAL.*/, title:/LITERAL.*/) is supported; general \
             regex syntax is out of this slice"
        )));
    };
    if literal.is_empty() {
        return Err(OsError::illegal(
            "query_string regex literal must not be empty; a regex is /LITERAL.*/ with a \
             non-empty literal prefix",
        ));
    }
    if let Err(err) = validate_prefix(literal) {
        return Err(OsError::illegal(format!(
            "query_string regex literal {literal:?} is not supported: {}",
            err.reason
        )));
    }
    for (offset, ch) in literal.char_indices() {
        if matches!(
            ch,
            '.' | '*'
                | '+'
                | '?'
                | '('
                | ')'
                | '['
                | ']'
                | '{'
                | '}'
                | '|'
                | '^'
                | '$'
                | '\\'
                | '/'
        ) {
            return Err(OsError::illegal(format!(
                "query_string regex literal {literal:?} contains unsupported regex \
                 metacharacter {ch:?} at byte {offset}; only a literal prefix followed by .* is \
                 supported"
            )));
        }
    }
    Ok(literal)
}

/// Whether `query` contains an unquoted token whose value (after an optional field prefix)
/// looks like a regex or malformed regex form. Quoted phrases and literals are ignored so
/// `body:"/Http.*/"` stays a quoted phrase and `url:http://x` does not look like a regex.
/// Ordinary slash-bearing literals such as `body:/api/v1` are not regex-like unless they are
/// slash-delimited (`//`, `/Http/`) or carry unquoted wildcard/regex punctuation (`*`/`?`,
/// e.g. `/Http.*/i` or `/Http.*`).
fn has_regex_like_token(query: &str) -> bool {
    let mut token = String::new();
    let mut quote: Option<char> = None;
    let mut quoted_token = false;
    let mut chars = query.chars();
    while let Some(ch) = chars.next() {
        if let Some(q) = quote {
            if ch == '\\' {
                let _ = chars.next();
            } else if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '"' | '\'' => {
                quote = Some(ch);
                quoted_token = true;
            }
            c if c.is_whitespace() || matches!(c, '(' | ')') => {
                if !quoted_token && is_regex_like_token(&token) {
                    return true;
                }
                token.clear();
                quoted_token = false;
            }
            _ => token.push(ch),
        }
    }
    !quoted_token && is_regex_like_token(&token)
}

fn is_regex_like_token(token: &str) -> bool {
    let token = token.trim_start_matches(['+', '-']);
    let value = match token.split_once(':') {
        Some((field, rest))
            if !field.is_empty()
                && field
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '@' | '-')) =>
        {
            rest
        }
        _ => token,
    };
    is_regex_like_phrase(value)
}

fn is_regex_like_phrase(phrase: &str) -> bool {
    phrase.starts_with('/')
        && (phrase.ends_with('/') || phrase.contains('*') || phrase.contains('?'))
}

/// True when a parsed grammar leaf is an unquoted literal carrying wildcard `*`/`?` text.
/// Quoted literals (ordinary phrases and phrase prefixes) and non-literal leaves are not
/// wildcard candidates for this module.
fn is_unquoted_wildcard_literal(literal: &query_grammar::UserInputLiteral) -> bool {
    literal.delimiter == Delimiter::None
        && (literal.phrase.contains('*') || literal.phrase.contains('?'))
}

fn inspect_grammar_leaves(
    ast: &UserInputAst,
    unquoted_wildcards: &mut usize,
    saw_regex: &mut bool,
) {
    match ast {
        UserInputAst::Clause(children) => {
            for (_, child) in children {
                inspect_grammar_leaves(child, unquoted_wildcards, saw_regex);
            }
        }
        UserInputAst::Boost(child, _) => {
            inspect_grammar_leaves(child, unquoted_wildcards, saw_regex);
        }
        UserInputAst::Leaf(leaf) => match leaf.as_ref() {
            UserInputLeaf::Literal(literal) => {
                if is_unquoted_wildcard_literal(literal) {
                    *unquoted_wildcards += 1;
                }
            }
            UserInputLeaf::Regex { .. } => *saw_regex = true,
            UserInputLeaf::All
            | UserInputLeaf::Range { .. }
            | UserInputLeaf::Set { .. }
            | UserInputLeaf::Exists { .. } => {}
        },
    }
}

fn regex_rejection(query: &str) -> OsError {
    OsError::illegal(format!(
        "query_string regex query {query:?} is not supported: this slice accepts only a single \
         prefix-equivalent regex /LITERAL.*/ (or body:/LITERAL.*/, title:/LITERAL.*/) as the \
         entire query with analyze_wildcard: true; general regex syntax, composition and other \
         fields are rejected"
    ))
}

/// Builds the explicit 400 for an unquoted wildcard candidate that is not the single allowed
/// trailing-prefix form. The shape/field specific reasons from
/// [`parse_prefix_wildcard_clause`] are preserved where they apply.
fn reject_wildcard_query(query: &str) -> OsError {
    parse_prefix_wildcard_clause(query)
        .err()
        .unwrap_or_else(|| {
            OsError::illegal(format!(
                "query_string wildcard query {query:?} must be a single unquoted trailing-prefix \
             wildcard of the form PREFIX*, body:PREFIX* or title:PREFIX*; composed wildcards \
             are not supported"
            ))
        })
}

/// Parses one wildcard clause after the caller has established that the query has an
/// unquoted wildcard literal. Every malformed/composed form is rejected as 400 illegal_argument.
fn parse_prefix_wildcard_clause(query: &str) -> Result<ParsedPrefixWildcard, OsError> {
    if query.contains('"') || query.contains('\'') {
        return Err(OsError::illegal(format!(
            "query_string wildcard query {query:?} must be an unquoted trailing-prefix \
             wildcard; unquoted wildcards composed with quoted clauses are not supported"
        )));
    }
    let (field, rest) = match split_field_scope(query) {
        Some((name, rest)) => {
            let field = match name {
                "title" => Some(WildcardField::Title),
                "body" => Some(WildcardField::Body),
                other => {
                    return Err(OsError::illegal(format!(
                        "query_string wildcard on field [{other}] is not supported; wildcard \
                         queries only search title, body or the default title and body fields"
                    )));
                }
            };
            (field, rest)
        }
        None => (None, query),
    };
    if rest.contains('?') {
        return Err(OsError::illegal(format!(
            "query_string wildcard query {query:?} uses '?'; only a single trailing '*' \
             prefix wildcard is supported"
        )));
    }
    let stars = rest.matches('*').count();
    if stars != 1 || !rest.ends_with('*') {
        return Err(OsError::illegal(format!(
            "query_string wildcard clause {query:?} must be a single trailing-prefix wildcard \
             of the form PREFIX*, body:PREFIX* or title:PREFIX*; leading, middle, multiple and \
             composed wildcards are not supported"
        )));
    }
    let prefix = &rest[..rest.len() - 1];
    validate_prefix(prefix)?;
    Ok(ParsedPrefixWildcard {
        field,
        prefix: prefix.to_string(),
    })
}

/// Splits a leading `field:` scope only when the left side looks like a field name (so a
/// colon inside a composed clause is not mistaken for a valid scope).
fn split_field_scope(query: &str) -> Option<(&str, &str)> {
    let (field, rest) = query.split_once(':')?;
    if !field.is_empty()
        && field
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, '_' | '.' | '@' | '-'))
    {
        Some((field, rest))
    } else {
        None
    }
}

fn is_regex_query(query: &str) -> bool {
    let rest = split_field_scope(query).map_or(query, |(_, rest)| rest);
    rest.len() >= 2 && rest.starts_with('/') && rest.ends_with('/')
}

/// Resolves field scopes and analyzes the prefix under each searched field's configured
/// analyzer. The prefix must analyze to exactly one token per searched field; token-count and
/// byte failures are 400 `illegal_argument_exception` before any store read.
pub fn analyze_prefix_wildcard(
    index: &Index,
    fields: &SpockSchema,
    parsed: &ParsedPrefixWildcard,
) -> Result<WildcardPlan, OsError> {
    validate_prefix(&parsed.prefix)?;
    let searched: Vec<WildcardField> = match parsed.field {
        Some(field) => vec![field],
        None => vec![WildcardField::Title, WildcardField::Body],
    };
    let mut targets = Vec::with_capacity(searched.len());
    for wildcard_field in searched {
        let field_id = wildcard_field.field_id(fields);
        let tokens = analyzed_tokens(index, field_id, &parsed.prefix).map_err(|e| {
            OsError::illegal(format!(
                "wildcard prefix {:?} cannot be analyzed on field [{}]: {e}",
                parsed.prefix,
                wildcard_field.name()
            ))
        })?;
        if tokens.len() != 1 {
            return Err(OsError::illegal(format!(
                "wildcard prefix {:?} analyzes to {} tokens on field [{}]; a wildcard prefix \
                 must analyze to exactly one token on every searched field",
                parsed.prefix,
                tokens.len(),
                wildcard_field.name()
            )));
        }
        let token = tokens[0].1.clone();
        if token.is_empty() {
            return Err(OsError::illegal(format!(
                "wildcard prefix {:?} analyzes to an empty token on field [{}]",
                parsed.prefix,
                wildcard_field.name()
            )));
        }
        let term = Term::from_field_text(field_id, &token);
        let (lower, upper) = prefix_bounds(field_id, &term);
        targets.push(PrefixTarget {
            field: wildcard_field,
            field_id,
            token,
            lower,
            upper,
        });
    }
    Ok(WildcardPlan {
        prefix: parsed.prefix.clone(),
        targets,
    })
}

/// Classifies `query` and, when it is an accepted prefix wildcard or prefix-equivalent regex,
/// resolves its fields and analyzes the prefix literal. `Ok(None)` means the query is outside
/// this module's slice and must be passed to the existing parser unchanged.
pub fn parse_query_string_wildcard(
    index: &Index,
    fields: &SpockSchema,
    query: &str,
    analyze_wildcard: bool,
) -> Result<Option<WildcardPlan>, OsError> {
    match classify_query_string_with_kind(query, analyze_wildcard)? {
        ClassifiedQueryString {
            outcome: WildcardQueryOutcome::Unchanged,
            ..
        } => Ok(None),
        ClassifiedQueryString {
            outcome: WildcardQueryOutcome::Prefix(parsed),
            regex: false,
        } => Ok(Some(analyze_prefix_wildcard(index, fields, &parsed)?)),
        ClassifiedQueryString {
            outcome: WildcardQueryOutcome::Prefix(parsed),
            regex: true,
        } => Ok(Some(analyze_regex_prefix(index, fields, &parsed)?)),
    }
}

/// Analyzer step for an accepted prefix-equivalent regex: reuses [`analyze_prefix_wildcard`]
/// and keeps regex-specific wording on failures (token count, byte cap, analyzer error) so
/// unsupported regex literals report an explicit regex-related 400.
fn analyze_regex_prefix(
    index: &Index,
    fields: &SpockSchema,
    parsed: &ParsedPrefixWildcard,
) -> Result<WildcardPlan, OsError> {
    analyze_prefix_wildcard(index, fields, parsed).map_err(|err| {
        OsError::illegal(format!(
            "query_string regex literal {:?} cannot be analyzed: {}",
            parsed.prefix, err.reason
        ))
    })
}

/// One matched term-dictionary entry in one segment and field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WildcardTermMatch {
    /// Segment ordinal in the snapshot searcher.
    pub segment_ord: usize,
    /// Which built-in text field the term belongs to.
    pub field: WildcardField,
    /// The schema field id.
    pub field_id: Field,
    /// The matched dictionary term text.
    pub term: String,
}

/// An accepted, bounded wildcard expansion with its opened inverted-index readers. No postings
/// have been warmed yet; call [`warm_wildcard_postings`] after all expansion plans for a
/// request have passed their bounds checks.
pub struct WildcardExpansion {
    plan: WildcardPlan,
    terms: Vec<WildcardTermMatch>,
    inverted: HashMap<(usize, WildcardField), Arc<InvertedIndexReader>>,
}

impl fmt::Debug for WildcardExpansion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WildcardExpansion")
            .field("prefix", &self.plan.prefix)
            .field("count", &self.terms.len())
            .field("terms", &self.terms)
            .finish()
    }
}

impl WildcardExpansion {
    /// The accepted plan this expansion belongs to.
    pub fn plan(&self) -> &WildcardPlan {
        &self.plan
    }

    /// Every matched dictionary entry in deterministic order: targets in plan order
    /// (`title`, then `body`), segments ascending, terms lexicographically.
    pub fn terms(&self) -> &[WildcardTermMatch] {
        &self.terms
    }

    /// Number of matched dictionary term entries summed over all fields and segments.
    pub fn count(&self) -> usize {
        self.terms.len()
    }

    /// Whether no dictionary term matched the prefix.
    pub fn is_empty(&self) -> bool {
        self.terms.is_empty()
    }
}

/// An error from the asynchronous wildcard expansion/warm path. Overflow is an
/// OpenSearch-shaped 400 `illegal_argument_exception`; storage errors preserve the crate
/// error and can be converted by the caller.
#[derive(Debug)]
pub enum WildcardWarmError {
    /// More than [`MAX_WILDCARD_PREFIX_TERMS`] dictionary entries matched; no postings were
    /// warmed.
    Overflow(OsError),
    /// A storage or Tantivy failure while opening or enumerating term dictionaries.
    Storage(Error),
}

impl WildcardWarmError {
    /// Whether this error is the deterministic term-count overflow rejection.
    pub fn is_overflow(&self) -> bool {
        matches!(self, WildcardWarmError::Overflow(_))
    }

    /// Converts to the OpenSearch error shape: overflow stays 400 illegal_argument_exception;
    /// storage errors use the crate's existing error mapping.
    pub fn into_os_error(self) -> OsError {
        match self {
            WildcardWarmError::Overflow(os) => os,
            WildcardWarmError::Storage(err) => OsError::from(err),
        }
    }

    /// Converts to the crate error type for a `crate::Result` warm path. Overflow becomes
    /// `Error::Invalid` (mapped back to 400 illegal_argument_exception by `OsError::from`);
    /// callers that need the exact `OsError` should handle `Overflow` directly.
    pub fn into_library_error(self) -> Error {
        match self {
            WildcardWarmError::Overflow(os) => Error::Invalid(os.reason),
            WildcardWarmError::Storage(err) => err,
        }
    }
}

impl fmt::Display for WildcardWarmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WildcardWarmError::Overflow(os) => fmt::Display::fmt(os, f),
            WildcardWarmError::Storage(err) => fmt::Display::fmt(err, f),
        }
    }
}

impl std::error::Error for WildcardWarmError {}

impl From<Error> for WildcardWarmError {
    fn from(err: Error) -> WildcardWarmError {
        WildcardWarmError::Storage(err)
    }
}

fn prefix_overflow_error(prefix: &str, field: WildcardField) -> OsError {
    OsError::illegal(format!(
        "query_string wildcard prefix {prefix:?} matches more than \
         {MAX_WILDCARD_PREFIX_TERMS} matching dictionary terms (limit \
         {MAX_WILDCARD_PREFIX_TERMS}) across the searched fields and segments while expanding \
         field [{}]; narrow the prefix so the expansion is bounded",
        field.name()
    ))
}

async fn open_wildcard_inverted(
    searcher: &Searcher,
    plan: &WildcardPlan,
) -> Result<HashMap<(usize, WildcardField), Arc<InvertedIndexReader>>, Error> {
    let segments = searcher.segment_readers().len();
    let mut wanted: Vec<(usize, WildcardField, Field)> = Vec::new();
    for target in plan.targets() {
        for segment_ord in 0..segments {
            wanted.push((segment_ord, target.field, target.field_id));
        }
    }
    let searcher = searcher.clone();
    spawn_blocking(move || {
        let mut out = HashMap::new();
        for (segment_ord, field_kind, field) in wanted {
            let inverted = searcher.segment_readers()[segment_ord].inverted_index(field)?;
            out.insert((segment_ord, field_kind), inverted);
        }
        Ok::<_, Error>(out)
    })
    .await
    .map_err(|e| Error::Io(std::io::Error::other(e)))?
}

/// Async dictionary-enumeration step: opens every searched field's inverted index in every
/// segment and enumerates the exact `prefix_bounds` range up to `MAX_WILDCARD_PREFIX_TERMS + 1`
/// entries. This reads term dictionaries asynchronously and warms *no postings*.
///
/// Enumeration order is deterministic for a snapshot: targets in plan order (`title`, then
/// `body`), segments ascending, dictionary terms lexicographically. If more than
/// [`MAX_WILDCARD_PREFIX_TERMS`] entries match across fields and segments, it returns
/// [`WildcardWarmError::Overflow`] with the 400 error naming the limit, field and prefix.
/// The caller must not warm any postings when this returns an error.
pub async fn prepare_wildcard_expansion(
    searcher: &Searcher,
    plan: &WildcardPlan,
) -> Result<WildcardExpansion, WildcardWarmError> {
    let segments = searcher.segment_readers().len();
    let inverted = open_wildcard_inverted(searcher, plan)
        .await
        .map_err(WildcardWarmError::Storage)?;
    let mut terms: Vec<WildcardTermMatch> = Vec::new();
    for target in plan.targets() {
        for segment_ord in 0..segments {
            let inverted = inverted
                .get(&(segment_ord, target.field))
                .expect("every target field is opened for every segment")
                .clone();
            let mut builder = inverted.terms().range();
            builder = match &target.lower {
                Bound::Included(term) => builder.ge(term.serialized_value_bytes()),
                Bound::Excluded(term) => builder.gt(term.serialized_value_bytes()),
                Bound::Unbounded => builder,
            };
            builder = match &target.upper {
                Bound::Included(term) => builder.le(term.serialized_value_bytes()),
                Bound::Excluded(term) => builder.lt(term.serialized_value_bytes()),
                Bound::Unbounded => builder,
            };
            let mut stream = builder
                .limit(MAX_WILDCARD_PREFIX_TERMS as u64 + 1)
                .into_stream_async()
                .await
                .map_err(|e| {
                    WildcardWarmError::Storage(Error::Io(std::io::Error::new(
                        e.kind(),
                        format!(
                            "enumerating wildcard dictionary range on field [{}] in segment \
                             {segment_ord}: {e}",
                            target.field
                        ),
                    )))
                })?;
            // Enumerate at most cap + 1 entries explicitly: `limit` above only bounds the
            // dictionary data fetched, and `warm_postings_range` must never be the overflow
            // check because its own `limit` silently truncates while the scorer still matches
            // every term in the range.
            while let Some((key, _term_info)) = stream.next() {
                if terms.len() >= MAX_WILDCARD_PREFIX_TERMS {
                    return Err(WildcardWarmError::Overflow(prefix_overflow_error(
                        plan.prefix(),
                        target.field,
                    )));
                }
                let term = std::str::from_utf8(key).map_err(|e| {
                    WildcardWarmError::Storage(Error::Invalid(format!(
                        "wildcard dictionary term on field [{}] in segment {segment_ord} is \
                         not UTF-8: {e}",
                        target.field
                    )))
                })?;
                terms.push(WildcardTermMatch {
                    segment_ord,
                    field: target.field,
                    field_id: target.field_id,
                    term: term.to_string(),
                });
            }
        }
    }
    Ok(WildcardExpansion {
        plan: plan.clone(),
        terms,
        inverted,
    })
}

/// Async postings-warm step for an accepted expansion. Warms every admitted prefix-range
/// postings list for every searched field and segment with positions disabled. The dictionary
/// enumeration already proved the expansion is within [`MAX_WILDCARD_PREFIX_TERMS`], so the
/// unlimited range read warms exactly the admitted terms and cannot silently truncate.
pub async fn warm_wildcard_postings(expansion: &WildcardExpansion) -> Result<(), Error> {
    let mut pairs: Vec<(usize, WildcardField)> = Vec::new();
    let mut seen = HashSet::new();
    for matched in expansion.terms() {
        let pair = (matched.segment_ord, matched.field);
        if seen.insert(pair) {
            pairs.push(pair);
        }
    }
    let mut futures = Vec::with_capacity(pairs.len());
    for (segment_ord, field) in pairs {
        let target = expansion
            .plan()
            .targets()
            .iter()
            .find(|target| target.field == field)
            .expect("expansion field is in its plan");
        let inverted = expansion
            .inverted
            .get(&(segment_ord, field))
            .expect("expansion pair has an opened inverted index")
            .clone();
        let lower = target.lower.clone();
        let upper = target.upper.clone();
        futures.push(async move {
            inverted
                .warm_postings_range((lower, upper), None, false)
                .await
        });
    }
    let _ = try_join_all(futures).await?;
    Ok(())
}

/// Convenience async warm for one wildcard plan: bounded dictionary enumeration and overflow
/// check first, then postings warming (positions disabled) only when within the cap. Overflow
/// returns before any postings call. Callers that need separate round accounting can call
/// [`prepare_wildcard_expansion`] and [`warm_wildcard_postings`] explicitly.
pub async fn warm_wildcard_prefix(
    searcher: &Searcher,
    plan: &WildcardPlan,
) -> Result<WildcardExpansion, WildcardWarmError> {
    let expansion = prepare_wildcard_expansion(searcher, plan).await?;
    warm_wildcard_postings(&expansion)
        .await
        .map_err(WildcardWarmError::Storage)?;
    Ok(expansion)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::format::analysis::AnalyzerConfig;
    use crate::format::schema::Doc;
    use tantivy::collector::Count;
    use tantivy::directory::RamDirectory;
    use tantivy::indexer::NoMergePolicy;
    use tantivy::{IndexWriter, Searcher};

    fn doc(id: &str, title: &str, body: &str) -> Doc {
        Doc {
            id: id.to_string(),
            title: title.to_string(),
            body: body.to_string(),
            url: None,
            fields: Default::default(),
            timestamp: None,
        }
    }

    fn memory_index(
        analyzers: &AnalyzerConfig,
        segments: &[Vec<Doc>],
    ) -> (Index, SpockSchema, Searcher) {
        let fields = SpockSchema::with_analyzers(analyzers);
        let index = Index::create(
            RamDirectory::create(),
            fields.schema.clone(),
            Default::default(),
        )
        .unwrap();
        analyzers.register(&index).unwrap();
        if !segments.is_empty() {
            let mut writer: IndexWriter = index.writer_with_num_threads(1, 50_000_000).unwrap();
            writer.set_merge_policy(Box::new(NoMergePolicy));
            for docs in segments {
                for d in docs {
                    writer.add_document(fields.document(d).unwrap()).unwrap();
                }
                writer.commit().unwrap();
            }
        }
        let searcher = index.reader().unwrap().searcher();
        (index, fields, searcher)
    }

    fn plan_for(
        index: &Index,
        fields: &SpockSchema,
        query: &str,
        analyze_wildcard: bool,
    ) -> Result<Option<WildcardPlan>, OsError> {
        parse_query_string_wildcard(index, fields, query, analyze_wildcard)
    }

    #[test]
    fn classifies_only_single_unquoted_trailing_prefix_wildcard() {
        let cases = [
            ("Http*", None, "Http"),
            ("body:Http*", Some(WildcardField::Body), "Http"),
            ("title:Http*", Some(WildcardField::Title), "Http"),
            ("  Http*  ", None, "Http"),
        ];
        for (query, field, prefix) in cases {
            assert_eq!(
                classify_query_string(query, true).unwrap(),
                WildcardQueryOutcome::Prefix(ParsedPrefixWildcard {
                    field,
                    prefix: prefix.to_string(),
                }),
                "{query:?}"
            );
        }

        for query in ["Http*", "body:Http*", "title:Http*"] {
            let disabled = classify_query_string(query, false).unwrap_err();
            assert_eq!(disabled.status, 400, "{query:?}: {disabled}");
            assert_eq!(disabled.kind, "illegal_argument_exception", "{query:?}");
            assert!(
                disabled.reason.contains("analyze_wildcard"),
                "{query:?}: {disabled}"
            );
        }
        assert_eq!(
            classify_query_string("body:Http", false).unwrap(),
            WildcardQueryOutcome::Unchanged
        );
        assert_eq!(
            classify_query_string("Http", false).unwrap(),
            WildcardQueryOutcome::Unchanged
        );

        for query in [
            "*",
            "title:*",
            "body:*",
            "_id:*",
            "attrs.key:*",
            "body:\"two words\"*",
            "title:\"a b\"*",
            "\"Http\"*",
            "body:\"running sh\"* AND NOT body:shuttle",
            "(body:\"running sh\"* OR body:\"walking shoes\") AND title:alpha",
            "body:\"what?\"",
            "body:\"star*token\"",
            "body:\"what?\" AND title:\"a b\"",
            "\"Http*\"",
            "'Http*'",
            "body:\"Http*\"",
            "body:\"http request\"* AND NOT body:\"retried!\"",
            "body:\"/Http.*/\"",
            "* AND NOT timeout",
            "body:* AND title:x",
            "title:IN [w1 w2*]",
            "title:[w* TO w9]",
            "title:[w? TO w9]",
            "title:{w* TO w9}",
            "body:IN [a* b?]",
            "body:Http",
            "title:\"w1 w2\"~1",
            "a OR b",
            "body:/api/v1",
            "/api/v1",
            "body:/api/v1 AND title:alpha",
            "(body:/api/v1 OR body:/api/v2) AND title:alpha",
        ] {
            assert_eq!(
                classify_query_string(query, true).unwrap(),
                WildcardQueryOutcome::Unchanged,
                "{query:?}"
            );
        }

        for query in [
            "*Http",
            "H*ttp",
            "Http*Service",
            "Http**",
            "H?ttp",
            "Http* Service",
            "Http* AND error",
            "error AND body:Http*",
            "body:\"running sh\"* AND Http*",
            "_id:Http*",
            "attrs.key:Http*",
            "@timestamp:Http*",
            "unknown:Http*",
            "title:Http* AND body:x",
            "Http* OR Other*",
            "Http*^2",
            "-Http*",
            "+Http*",
            "(Http*)",
            "Http\\*",
            "title:(Http*)",
            "body: Http*",
            "title:IN [w1 w2*] AND body:Http*",
            "Http* AND title:[w* TO w9]",
        ] {
            let err = classify_query_string(query, true).unwrap_err();
            assert_eq!(err.status, 400, "{query:?}: {err}");
            assert_eq!(err.kind, "illegal_argument_exception", "{query:?}: {err}");
            assert!(!err.reason.is_empty(), "{query:?}");
        }
    }

    #[test]
    fn prefix_length_and_character_constraints_are_enforced() {
        assert!(validate_prefix("Http").is_ok());
        assert!(validate_prefix(&"a".repeat(256)).is_ok());

        for bad in [
            "",
            "Http*",
            "H?ttp",
            "/Http/",
            "Http Client",
            "Http:Body",
            "(Http)",
            "[Http]",
            "{Http}",
            "Http^2",
            "Http~2",
            "+Http",
            "-Http",
            "!Http",
            "Http\\Body",
            "Http\"Body",
            "Http'Body",
            "Http|Body",
            "Http&Body",
        ] {
            let err = validate_prefix(bad).unwrap_err();
            assert_eq!(err.status, 400, "{bad:?}: {err}");
            assert_eq!(err.kind, "illegal_argument_exception", "{bad:?}: {err}");
        }

        let too_long = "a".repeat(257);
        let err = validate_prefix(&too_long).unwrap_err();
        assert_eq!(err.status, 400);
        assert!(err.reason.contains("257"), "{err}");
        assert!(err.reason.contains("256"), "{err}");

        // The byte cap counts UTF-8 bytes, not characters: 128 two-byte chars are 256 bytes.
        let multibyte = "é".repeat(128);
        assert_eq!(multibyte.len(), 256);
        assert!(validate_prefix(&multibyte).is_ok());
        let multibyte_too_long = "é".repeat(129);
        assert_eq!(multibyte_too_long.len(), 258);
        let err = validate_prefix(&multibyte_too_long).unwrap_err();
        assert_eq!(err.status, 400);
        assert!(err.reason.contains("258"), "{err}");
        assert!(err.reason.contains("256"), "{err}");
    }

    #[test]
    fn analysis_uses_each_field_analyzer_and_requires_exactly_one_token() {
        // Legacy analyzer lowercases both fields and simple-tokenizes punctuation.
        let (index, fields, _) = memory_index(&AnalyzerConfig::legacy(), &[]);
        let plan = plan_for(&index, &fields, "Http*", true).unwrap().unwrap();
        assert_eq!(plan.prefix(), "Http");
        assert_eq!(plan.targets().len(), 2);
        assert_eq!(plan.targets()[0].field, WildcardField::Title);
        assert_eq!(plan.targets()[0].token, "http");
        assert_eq!(plan.targets()[1].field, WildcardField::Body);
        assert_eq!(plan.targets()[1].token, "http");
        for target in plan.targets() {
            let term = Term::from_field_text(target.field_id, &target.token);
            let (lower, upper) = prefix_bounds(target.field_id, &term);
            assert_eq!(target.lower, lower);
            assert_eq!(target.upper, upper);
        }

        // Multi-token and zero-token prefixes are rejected before any storage read.
        for query in [
            "Http.Client*",
            "Http-Client*",
            "...*",
            " ___*",
            "Http_Client*",
        ] {
            let err = plan_for(&index, &fields, query, true).unwrap_err();
            assert_eq!(err.status, 400, "{query:?}: {err}");
            assert_eq!(err.kind, "illegal_argument_exception", "{query:?}: {err}");
        }
        let split = plan_for(&index, &fields, "Http.Client*", true).unwrap_err();
        assert!(split.reason.contains("exactly one token"), "{split}");
        assert!(split.reason.contains("field [title]"), "{split}");
        let zero = plan_for(&index, &fields, "...*", true).unwrap_err();
        assert!(zero.reason.contains("0 tokens"), "{zero}");
        assert!(zero.reason.contains("field [title]"), "{zero}");

        // A mixed raw/legacy schema analyzes case differently per field.
        let mixed = AnalyzerConfig::new("raw", "default-v1");
        let (mixed_index, mixed_fields, _) = memory_index(&mixed, &[]);
        let plan = plan_for(&mixed_index, &mixed_fields, "Http*", true)
            .unwrap()
            .unwrap();
        assert_eq!(plan.targets()[0].field, WildcardField::Title);
        assert_eq!(plan.targets()[0].token, "Http");
        assert_eq!(plan.targets()[1].field, WildcardField::Body);
        assert_eq!(plan.targets()[1].token, "http");

        // One searched field accepting a token is not enough: body rejects `Foo.Bar*`, while
        // the explicit title-only query analyzes it as a single raw token.
        let body_err = plan_for(&mixed_index, &mixed_fields, "body:Foo.Bar*", true).unwrap_err();
        assert_eq!(body_err.status, 400);
        assert!(body_err.reason.contains("body"), "{body_err}");
        let title_plan = plan_for(&mixed_index, &mixed_fields, "title:Foo.Bar*", true)
            .unwrap()
            .unwrap();
        assert_eq!(title_plan.targets().len(), 1);
        assert_eq!(title_plan.targets()[0].token, "Foo.Bar");

        // The legacy analyzer's 40-byte token limit rejects long tokens even below the raw
        // 256-byte byte cap.
        let long = "a".repeat(100);
        let legacy_err = plan_for(&index, &fields, &format!("{long}*"), true).unwrap_err();
        assert_eq!(legacy_err.status, 400);
        assert!(
            legacy_err.reason.contains("exactly one token"),
            "{legacy_err}"
        );
    }

    #[test]
    fn raw_analyzer_accepts_256_bytes_and_rejects_257() {
        let raw = AnalyzerConfig::new("raw", "raw");
        let (index, fields, _) = memory_index(&raw, &[]);
        let accepted = "a".repeat(256);
        let plan = plan_for(&index, &fields, &format!("{accepted}*"), true)
            .unwrap()
            .unwrap();
        assert_eq!(plan.targets().len(), 2);
        assert_eq!(plan.targets()[0].token, accepted);
        assert_eq!(plan.targets()[1].token, accepted);

        let rejected = "a".repeat(257);
        let err = plan_for(&index, &fields, &format!("{rejected}*"), true).unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.kind, "illegal_argument_exception");
        assert!(err.reason.contains("257"), "{err}");
        assert!(err.reason.contains("256"), "{err}");

        // Multibyte prefixes are capped in UTF-8 bytes, not characters, on the parse path too.
        let multibyte = "é".repeat(128);
        assert_eq!(multibyte.len(), 256);
        let accepted = plan_for(&index, &fields, &format!("{multibyte}*"), true)
            .unwrap()
            .unwrap();
        assert_eq!(accepted.targets().len(), 2);
        assert_eq!(accepted.targets()[0].token, multibyte);
        let multibyte_too_long = "é".repeat(129);
        assert_eq!(multibyte_too_long.len(), 258);
        let err = plan_for(&index, &fields, &format!("{multibyte_too_long}*"), true).unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.kind, "illegal_argument_exception");
        assert!(err.reason.contains("258"), "{err}");
        assert!(err.reason.contains("256"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn range_plan_builds_and_matches_documents() {
        let docs = vec![vec![
            doc("a", "HttpService", "http request handled"),
            doc("b", "Other", "database connection timeout"),
            doc("c", "Service", "HttpClient opened a connection"),
            doc("below", "Htt", "htt prefix below lower bound"),
            doc("at-upper", "Httq", "httq exclusive upper bound token"),
        ]];
        let (index, fields, searcher) = memory_index(&AnalyzerConfig::legacy(), &docs);
        let plan = plan_for(&index, &fields, "Http*", true).unwrap().unwrap();
        assert_eq!(plan.targets().len(), 2);
        let query = plan.build_query();
        let total = searcher.search(&*query, &Count).unwrap();
        assert_eq!(total, 2);

        // The wrapper query carries the plan for a top-level warm path and matches the same docs.
        let carried = plan.clone().into_query();
        assert_eq!(
            WildcardQuery::plan_of(&*carried).unwrap().prefix(),
            plan.prefix()
        );
        let carried_total = searcher.search(&*carried, &Count).unwrap();
        assert_eq!(carried_total, 2);

        let body_plan = plan_for(&index, &fields, "body:Http*", true)
            .unwrap()
            .unwrap();
        assert_eq!(body_plan.targets().len(), 1);
        assert_eq!(body_plan.targets()[0].field, WildcardField::Body);
        let body_total = searcher.search(&*body_plan.build_query(), &Count).unwrap();
        assert_eq!(body_total, 2);

        let title_plan = plan_for(&index, &fields, "title:Http*", true)
            .unwrap()
            .unwrap();
        assert_eq!(title_plan.targets().len(), 1);
        assert_eq!(title_plan.targets()[0].field, WildcardField::Title);
        let title_total = searcher.search(&*title_plan.build_query(), &Count).unwrap();
        assert_eq!(title_total, 1);
    }

    fn terms(range: std::ops::RangeInclusive<usize>) -> String {
        range
            .map(|i| format!("p{i:04}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Two segments and both fields carrying 1,000 matching dictionary entries total: 250 in
    /// each of title/body in each segment. The cap is inclusive at exactly 1,000.
    #[tokio::test(flavor = "multi_thread")]
    async fn expansion_accepts_exactly_cap_terms_across_fields_and_segments() {
        let docs = vec![
            vec![doc("s0", &terms(0..=249), &terms(250..=499))],
            vec![doc("s1", &terms(500..=749), &terms(750..=999))],
        ];
        let (index, fields, searcher) = memory_index(&AnalyzerConfig::legacy(), &docs);
        assert_eq!(
            searcher.segment_readers().len(),
            2,
            "fixture must have two segments"
        );
        let plan = plan_for(&index, &fields, "P*", true).unwrap().unwrap();
        let expansion = prepare_wildcard_expansion(&searcher, &plan).await.unwrap();
        assert_eq!(expansion.count(), MAX_WILDCARD_PREFIX_TERMS);
        assert_eq!(expansion.terms().len(), 1000);
        let title_count = expansion
            .terms()
            .iter()
            .filter(|t| t.field == WildcardField::Title)
            .count();
        let body_count = expansion
            .terms()
            .iter()
            .filter(|t| t.field == WildcardField::Body)
            .count();
        assert_eq!(title_count, 500);
        assert_eq!(body_count, 500);
        let mut segment_ords: Vec<usize> =
            expansion.terms().iter().map(|t| t.segment_ord).collect();
        segment_ords.sort_unstable();
        segment_ords.dedup();
        assert_eq!(segment_ords, vec![0, 1]);

        // All postings for the 1,000 admitted entries can be warmed after the count check.
        warm_wildcard_postings(&expansion).await.unwrap();
        let total = searcher.search(&*plan.build_query(), &Count).unwrap();
        assert_eq!(total, 2);
    }

    /// One extra term pushes the total over the cap: 1,001 entries across title/body and two
    /// segments. The overflow is rejected in the body field, names the limit, field and prefix,
    /// and is deterministic for the snapshot.
    #[tokio::test(flavor = "multi_thread")]
    async fn expansion_rejects_1001_terms_with_detailed_overflow() {
        let docs = vec![
            vec![doc("s0", &terms(0..=249), &terms(250..=499))],
            vec![doc(
                "s1",
                &terms(500..=749),
                &format!("{} p1000", terms(750..=999)),
            )],
        ];
        let (index, fields, searcher) = memory_index(&AnalyzerConfig::legacy(), &docs);
        let plan = plan_for(&index, &fields, "p*", true).unwrap().unwrap();

        let err = prepare_wildcard_expansion(&searcher, &plan)
            .await
            .unwrap_err();
        assert!(err.is_overflow(), "{err}");
        let err = match err {
            WildcardWarmError::Overflow(os) => os,
            other => panic!("expected overflow, got {other:?}"),
        };
        assert_eq!(err.status, 400);
        assert_eq!(err.kind, "illegal_argument_exception");
        assert!(err.reason.contains("limit 1000"), "{err}");
        assert!(err.reason.contains("field [body]"), "{err}");
        assert!(err.reason.contains("prefix \"p\""), "{err}");

        // The same snapshot yields the same deterministic error.
        let again = prepare_wildcard_expansion(&searcher, &plan)
            .await
            .unwrap_err();
        let again = match again {
            WildcardWarmError::Overflow(os) => os,
            other => panic!("expected overflow, got {other:?}"),
        };
        assert_eq!(again, err);

        // The combined warm helper also rejects overflow before warming any postings.
        let warm_err = warm_wildcard_prefix(&searcher, &plan).await.unwrap_err();
        assert!(warm_err.is_overflow(), "{warm_err}");
        assert_eq!(warm_err.to_string(), err.to_string());

        // Converting to a library error keeps it a 400 illegal_argument on the OpenSearch path.
        let os = WildcardWarmError::Overflow(err).into_os_error();
        assert_eq!(os.status, 400);
        assert_eq!(os.kind, "illegal_argument_exception");
        let lib = WildcardWarmError::Storage(Error::Invalid("x".into())).into_library_error();
        assert!(matches!(lib, Error::Invalid(_)), "{lib}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cap_is_shared_across_fields_before_reaching_1001() {
        // 1,001 entries spread over title 600 and body 401; body triggers the overflow.
        let docs = vec![vec![doc("s", &terms(0..=599), &terms(600..=1000))]];
        let (index, fields, searcher) = memory_index(&AnalyzerConfig::legacy(), &docs);
        let plan = plan_for(&index, &fields, "p*", true).unwrap().unwrap();
        let err = prepare_wildcard_expansion(&searcher, &plan)
            .await
            .unwrap_err();
        let os = match err {
            WildcardWarmError::Overflow(os) => os,
            other => panic!("expected overflow, got {other:?}"),
        };
        assert!(os.reason.contains("field [body]"), "{os}");
        assert!(os.reason.contains("limit 1000"), "{os}");
        assert!(os.reason.contains("prefix \"p\""), "{os}");
    }

    #[test]
    fn classifies_only_single_prefix_equivalent_regex_leaf() {
        for (query, field, literal) in [
            ("/Http.*/", None, "Http"),
            ("body:/Http.*/", Some(WildcardField::Body), "Http"),
            ("title:/Http.*/", Some(WildcardField::Title), "Http"),
            ("  /http.*/  ", None, "http"),
            ("title:/a_B@c.*/", Some(WildcardField::Title), "a_B@c"),
        ] {
            assert_eq!(
                classify_query_string(query, true).unwrap(),
                WildcardQueryOutcome::Prefix(ParsedPrefixWildcard {
                    field,
                    prefix: literal.to_string(),
                }),
                "{query:?}"
            );
        }

        for query in ["/Http.*/", "body:/Http.*/", "title:/Http.*/"] {
            let disabled = classify_query_string(query, false).unwrap_err();
            assert_eq!(disabled.status, 400, "{query:?}: {disabled}");
            assert_eq!(disabled.kind, "illegal_argument_exception", "{query:?}");
            assert!(
                disabled.reason.contains("analyze_wildcard"),
                "{query:?}: {disabled}"
            );
            assert!(disabled.reason.contains("regex"), "{query:?}: {disabled}");
        }

        let long = format!("/{}.*/", "a".repeat(MAX_WILDCARD_PREFIX_BYTES + 1));
        let multibyte = format!("/{}.*/", "é".repeat(129));
        let cases: Vec<String> = [
            "/.*/",
            "/Http/",
            "//",
            "/Http.+/",
            "/Http[0-9].*/",
            "/Http(Client|Server).*/",
            "/H.*p.*/",
            "/.*Http.*/",
            "/^Http.*$/",
            "/Http.*/i",
            "/(?i)Http.*/",
            "/Http\\.*/",
            "/Http\\/.*/",
            "/Http.Client.*/",
            "body:/Http.Client.*/",
            "body:/Http|.*/",
            "body:/Http+.*/",
            "body:/Http?.*/",
            "body:/Http{.*/",
            "body:/Http$.*/",
            "body:/Http*.*/",
            "body:/Http Client.*/",
            "body:/Http\n.*/",
            "body:/Http.*/ AND title:x",
            "body:/Http.*/ OR body:other",
            "(body:/Http.*/)",
            "body:/Http.*/^2",
            "-body:/Http.*/",
            "+body:/Http.*/",
            "body:/Http.*/ error",
            "/Http.*/ AND error",
            "body:/Http.*/ AND title:x",
            "body:/Http.*/ AND NOT body:shuttle",
            "title:(/Http.*/)",
            "body: /Http.*/",
            "/Http.*",
            "body:/Http.*",
            "body:/Http.*/i",
            "_id:/Http.*/",
            "attrs.key:/Http.*/",
            "@timestamp:/Http.*/",
            "unknown:/Http.*/",
            "service:/Http.*/",
        ]
        .into_iter()
        .map(str::to_string)
        .chain([long, multibyte])
        .collect();
        for query in cases {
            let err = classify_query_string(&query, true).unwrap_err();
            assert_eq!(err.status, 400, "{query:?}: {err}");
            assert_eq!(err.kind, "illegal_argument_exception", "{query:?}: {err}");
            assert!(err.reason.contains("regex"), "{query:?}: {err}");
            let disabled = classify_query_string(&query, false).unwrap_err();
            assert_eq!(disabled.status, 400, "{query:?}: {disabled}");
            assert_eq!(
                disabled.kind, "illegal_argument_exception",
                "{query:?}: {disabled}"
            );
        }

        // Quoted text is never a regex, including a quoted slash pattern and compositions.
        for query in [
            "body:\"/Http.*/\"",
            "body:\"/Http.*/\" AND title:\"a b\"",
            "title:\"star*token\"",
        ] {
            assert_eq!(
                classify_query_string(query, true).unwrap(),
                WildcardQueryOutcome::Unchanged,
                "{query:?}"
            );
        }
    }

    #[test]
    fn regex_literal_validation_and_analyzer_errors_include_regex() {
        let (index, fields, _) = memory_index(&AnalyzerConfig::legacy(), &[]);
        let split = plan_for(&index, &fields, "body:/Http_Client.*/", true).unwrap_err();
        assert_eq!(split.status, 400);
        assert!(split.reason.contains("regex"), "{split}");
        assert!(split.reason.contains("exactly one token"), "{split}");
        assert!(split.reason.contains("field [body]"), "{split}");

        let zero = plan_for(&index, &fields, "body:/...*/", true).unwrap_err();
        assert_eq!(zero.status, 400);
        assert!(zero.reason.contains("regex"), "{zero}");

        let raw_err = plan_for(
            &index,
            &fields,
            &format!("/{}.*/", "a".repeat(MAX_WILDCARD_PREFIX_BYTES + 1)),
            true,
        )
        .unwrap_err();
        assert!(raw_err.reason.contains("regex"), "{raw_err}");
        assert!(raw_err.reason.contains("256"), "{raw_err}");

        // Case is preserved into each field analyzer: legacy lowercases both fields.
        let plan = plan_for(&index, &fields, "/Http.*/", true)
            .unwrap()
            .unwrap();
        assert_eq!(plan.prefix(), "Http");
        assert_eq!(plan.targets().len(), 2);
        assert_eq!(plan.targets()[0].token, "http");
        assert_eq!(plan.targets()[1].token, "http");

        // Mixed raw/default schema preserves case on raw title and lowercases body.
        let mixed = AnalyzerConfig::new("raw", "default-v1");
        let (mixed_index, mixed_fields, _) = memory_index(&mixed, &[]);
        let plan = plan_for(&mixed_index, &mixed_fields, "/Http.*/", true)
            .unwrap()
            .unwrap();
        assert_eq!(plan.targets()[0].field, WildcardField::Title);
        assert_eq!(plan.targets()[0].token, "Http");
        assert_eq!(plan.targets()[1].field, WildcardField::Body);
        assert_eq!(plan.targets()[1].token, "http");

        // Raw analyzer accepts 256-byte literals and rejects 257 bytes; multibyte cap counts bytes.
        let raw = AnalyzerConfig::new("raw", "raw");
        let (raw_index, raw_fields, _) = memory_index(&raw, &[]);
        let accepted = "a".repeat(256);
        let plan = plan_for(&raw_index, &raw_fields, &format!("/{accepted}.*/"), true)
            .unwrap()
            .unwrap();
        assert_eq!(plan.targets()[0].token, accepted);
        let accepted_mb = "é".repeat(128);
        assert_eq!(accepted_mb.len(), 256);
        assert!(
            plan_for(&raw_index, &raw_fields, &format!("/{accepted_mb}.*/"), true)
                .unwrap()
                .is_some()
        );
        let too_long = plan_for(
            &raw_index,
            &raw_fields,
            &format!("/{}.*/", "a".repeat(257)),
            true,
        )
        .unwrap_err();
        assert_eq!(too_long.status, 400);
        assert!(too_long.reason.contains("257"), "{too_long}");
        assert!(too_long.reason.contains("256"), "{too_long}");
        let too_long_mb = plan_for(
            &raw_index,
            &raw_fields,
            &format!("/{}.*/", "é".repeat(129)),
            true,
        )
        .unwrap_err();
        assert_eq!(too_long_mb.status, 400);
        assert!(too_long_mb.reason.contains("258"), "{too_long_mb}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn regex_plan_matches_like_prefix_and_bounds_overflow() {
        let docs = vec![vec![
            doc("a", "HttpService", "http request handled"),
            doc("b", "Other", "database connection timeout"),
            doc("c", "Service", "HttpClient opened a connection"),
            doc("my", "Service", "MyHttpClient wrapper"),
        ]];
        let (index, fields, searcher) = memory_index(&AnalyzerConfig::legacy(), &docs);
        let plan = plan_for(&index, &fields, "/Http.*/", true)
            .unwrap()
            .unwrap();
        let total = searcher.search(&*plan.build_query(), &Count).unwrap();
        assert_eq!(total, 2);
        let body = plan_for(&index, &fields, "body:/MyHttp.*/", true)
            .unwrap()
            .unwrap();
        assert_eq!(searcher.search(&*body.build_query(), &Count).unwrap(), 1);
        let carried = plan.clone().into_query();
        assert_eq!(WildcardQuery::plan_of(&*carried).unwrap().prefix(), "Http");

        // Exactly 1,000 matching entries accepted; 1,001 rejected before postings warm.
        let accepted_docs = vec![
            vec![doc("s0", &terms(0..=249), &terms(250..=499))],
            vec![doc("s1", &terms(500..=749), &terms(750..=999))],
        ];
        let (acc_index, acc_fields, acc_searcher) =
            memory_index(&AnalyzerConfig::legacy(), &accepted_docs);
        let plan = plan_for(&acc_index, &acc_fields, "/P.*/", true)
            .unwrap()
            .unwrap();
        let expansion = prepare_wildcard_expansion(&acc_searcher, &plan)
            .await
            .unwrap();
        assert_eq!(expansion.count(), MAX_WILDCARD_PREFIX_TERMS);
        warm_wildcard_postings(&expansion).await.unwrap();

        let over_docs = vec![
            vec![doc("s0", &terms(0..=249), &terms(250..=499))],
            vec![doc(
                "s1",
                &terms(500..=749),
                &format!("{} p1000", terms(750..=999)),
            )],
        ];
        let (over_index, over_fields, over_searcher) =
            memory_index(&AnalyzerConfig::legacy(), &over_docs);
        let plan = plan_for(&over_index, &over_fields, "/p.*/", true)
            .unwrap()
            .unwrap();
        let err = prepare_wildcard_expansion(&over_searcher, &plan)
            .await
            .unwrap_err();
        assert!(err.is_overflow(), "{err}");
        let os = err.into_os_error();
        assert_eq!(os.status, 400);
        assert_eq!(os.kind, "illegal_argument_exception");
        assert!(os.reason.contains("limit 1000"), "{os}");
        assert!(os.reason.contains("field [body]"), "{os}");
        assert!(os.reason.contains("prefix \"p\""), "{os}");
    }
}
