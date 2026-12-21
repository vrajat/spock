//! Expire: drop old snapshots through the crate's `expire_snapshots`, committed by `SpockCatalog`,
//! then delete the files that only the expired snapshots reached.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iceberg::transaction::{ApplyTransactionAction, Transaction};

use crate::catalog::{IndexRef, Root, SpockCatalog};
use crate::maintainer::reach;
use crate::{Error, Result};

/// Expire settings.
#[derive(Clone, Debug)]
pub struct ExpireConfig {
    /// Snapshots older than this may expire.
    pub older_than: Duration,
    /// The newest snapshots that are always kept; at least 1.
    pub retain_last: usize,
}

impl Default for ExpireConfig {
    fn default() -> Self {
        ExpireConfig {
            older_than: Duration::from_secs(3600),
            retain_last: 3,
        }
    }
}

/// What an expire did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExpireReport {
    /// Ids of the expired snapshots.
    pub expired: Vec<i64>,
    /// Keys of the files deleted: reached before the expire and not after.
    pub deleted: Vec<String>,
}

/// Expires snapshots older than `older_than` beyond the newest `retain_last`, commits that
/// through the root CAS (the crate retries a `Conflict`), then deletes `reach(before) - reach(after)`.
/// A delete Puffin goes only when none of its blobs is still referenced.
pub async fn expire(index: &IndexRef, config: &ExpireConfig) -> Result<ExpireReport> {
    if config.retain_last == 0 {
        return Err(Error::Invalid("retain_last must be at least 1".into()));
    }
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(index).await?;
    let before_ids: Vec<i64> = table
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    let before = reach(index, &table).await?;

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| Error::Invalid(e.to_string()))?
        .as_millis() as i64;
    let cutoff = now - config.older_than.as_millis() as i64;
    let tx = Transaction::new(&table);
    let tx = tx
        .expire_snapshots()
        .expire_older_than_ms(cutoff)
        .retain_last(config.retain_last)
        .apply(tx)?;
    let after_table = tx.commit(&catalog).await?;

    let after = reach(index, &after_table).await?;
    let kept: Vec<i64> = after_table
        .metadata()
        .snapshots()
        .map(|s| s.snapshot_id())
        .collect();
    let expired = before_ids
        .into_iter()
        .filter(|id| !kept.contains(id))
        .collect();
    let mut deleted = vec![];
    for key in before.difference(&after) {
        index.store().delete(key).await?;
        deleted.push(key.clone());
    }
    Ok(ExpireReport { expired, deleted })
}
