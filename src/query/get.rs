//! Get by `_id`: the same rounds as a search, over the `_id` term.

use tantivy::query::TermQuery;
use tantivy::schema::{IndexRecordOption, Term};

use crate::Result;
use crate::query::search::{Hit, SnapshotSearcher};

/// The live doc with `id`, if any. Costs the three search rounds.
pub async fn get(searcher: &SnapshotSearcher, id: &str) -> Result<Option<Hit>> {
    let term = Term::from_field_text(searcher.fields().id, id);
    let query = Box::new(TermQuery::new(term, IndexRecordOption::Basic));
    let warmed = searcher.warm(query, 1).await?;
    let collected = warmed.collect().await?;
    Ok(warmed.hits(collected).await?.hits.pop())
}
