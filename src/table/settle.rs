//! Settling an unclear commit error: did the commit land or not?

use std::time::Duration;

use iceberg::table::Table;

use crate::catalog::{IndexRef, SpockCatalog};
use crate::{Error, Result};

/// How long to wait before the second read of a root that has not moved: a conditional PUT
/// that timed out on the client can still land late on the server.
pub const RECHECK_DELAY: Duration = Duration::from_secs(1);

/// After a failed commit: `Conflict` and `Stale` mean redo (`Ok(None)`). Any other error may
/// hide a commit that won, so the root is read again: the commit won if its snapshot id is in
/// the head's metadata (`Some`), another commit won (`None`, redo), or the root did not
/// move. A root that has not moved is read once more after [`RECHECK_DELAY`] before the
/// error stands.
///
/// Residual case: a PUT that lands later than that, after this returned the error. The
/// caller then reports an error for a commit that applied. A rerun of a writer batch is
/// refused by its batch id; a rerun of a merge finds nothing to do or merges again from
/// the new head.
pub async fn settle(
    catalog: &SpockCatalog,
    index: &IndexRef,
    error: Error,
    base_location: Option<&str>,
    snapshot_id: i64,
) -> Result<Option<Table>> {
    if matches!(error, Error::Conflict | Error::Stale(_)) {
        return Ok(None);
    }
    for pass in 0..2 {
        if pass > 0 {
            tokio::time::sleep(RECHECK_DELAY).await;
        }
        let Ok(Some(head)) = index.root_file().read().await else {
            return Err(error);
        };
        if Some(head.pointer.metadata_location.as_str()) == base_location {
            continue;
        }
        let Ok(table) = catalog.table_at(index, &head).await else {
            return Err(error);
        };
        let ours = table.metadata().snapshot_by_id(snapshot_id).is_some();
        return Ok(ours.then_some(table));
    }
    Err(error)
}
