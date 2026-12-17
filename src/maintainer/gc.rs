//! Gc: LIST the index prefix and delete what no kept snapshot reaches once it is older than
//! the grace period. This removes the orphans of failed or lost writers and committers.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::catalog::{IndexRef, Root, SpockCatalog};
use crate::maintainer::reach;
use crate::{Error, Result};

/// Gc settings.
#[derive(Clone, Debug)]
pub struct GcConfig {
    /// An unreachable object is deleted only when it was last modified more than this ago.
    pub grace: Duration,
}

impl Default for GcConfig {
    fn default() -> Self {
        GcConfig {
            grace: Duration::from_secs(3600),
        }
    }
}

/// What a gc did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcReport {
    /// Keys deleted.
    pub deleted: Vec<String>,
    /// Unreachable objects kept because they are within the grace period.
    pub young: usize,
}

/// Deletes the objects under the index prefix that the head's snapshots do not reach and
/// that are older than the grace period. It never deletes `root.json`, `root.json.lock` or
/// the metadata file the root names; `root.json.tmp-*` leftovers follow the grace rule.
pub async fn gc(index: &IndexRef, config: &GcConfig) -> Result<GcReport> {
    let store = index.store();
    let catalog = SpockCatalog::new(Root::from_store(store.clone()));
    let (head, table) = catalog.head(index).await?;
    let mut keep = reach(index, &table).await?;
    keep.insert(store.key_of(&head.pointer.metadata_location)?.to_string());
    let root = index.root_file().key().to_string();
    keep.insert(format!("{root}.lock"));
    keep.insert(root);

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| Error::Invalid(e.to_string()))?
        .as_millis() as i64;
    let mut report = GcReport {
        deleted: vec![],
        young: 0,
    };
    for (key, listed) in list_all(index).await? {
        if keep.contains(&key) {
            continue;
        }
        // The LIST entry carries the modification time where the store gives one; otherwise a
        // HEAD does. Without a modification time the object is never deleted.
        let modified = match listed {
            Some(ms) => Some(ms),
            None => store.stat(&key).await?.and_then(|m| m.last_modified_ms),
        };
        match modified {
            Some(ms) if now - ms > config.grace.as_millis() as i64 => {
                store.delete(&key).await?;
                report.deleted.push(key);
            }
            _ => report.young += 1,
        }
    }
    Ok(report)
}

/// Every object key under the index prefix with its last-modified time if the LIST gave it,
/// by delimited LISTs down the prefixes.
async fn list_all(index: &IndexRef) -> Result<BTreeMap<String, Option<i64>>> {
    let store = index.store();
    let mut keys = BTreeMap::new();
    let mut todo = vec![index.prefix()];
    while let Some(prefix) = todo.pop() {
        for entry in store.list(&prefix).await? {
            if entry.is_dir {
                todo.push(entry.key);
            } else {
                keys.insert(entry.key, entry.last_modified_ms);
            }
        }
    }
    Ok(keys)
}
