//! The maintainer: merge segments, expire snapshots, gc unreachable files, and report `info`.
//!
//! `reach` is the set of files a table's snapshots reference; expire and gc both use it.

pub mod expire;
pub mod gc;
pub mod info;
pub mod merge;
pub mod merge_policy;
pub mod tokens;

use std::collections::BTreeSet;

use iceberg::spec::DataContentType;
use iceberg::table::Table;

use crate::catalog::IndexRef;
use crate::{Error, Result};

pub use expire::{ExpireConfig, ExpireReport, expire};
pub use gc::{GcConfig, GcReport, gc};
pub use info::{
    BytesByKind, IndexInfo, SegmentInfo, SnapshotInfo, index_config, info, inspect_index,
};
pub use merge::{MergeConfig, MergeMode, MergeReport, Merger};
pub use merge_policy::MergePolicyConfig;

/// The keys of every file that `table` keeps: its metadata file and the log of earlier ones,
/// and for each snapshot its manifest list, manifests, and the segments and delete files that
/// its live (`Existing` or `Added`) entries point at.
pub async fn reach(index: &IndexRef, table: &Table) -> Result<BTreeSet<String>> {
    let store = index.store();
    let md = table.metadata();
    let mut keys = BTreeSet::new();
    let mut add = |url: &str| -> Result<()> {
        keys.insert(store.key_of(url)?.to_string());
        Ok(())
    };
    if let Some(location) = table.metadata_location() {
        add(location)?;
    }
    for entry in md.metadata_log() {
        add(&entry.metadata_file)?;
    }
    let mut manifests = BTreeSet::new();
    for snapshot in md.snapshots() {
        add(snapshot.manifest_list())?;
        let list = table.manifest_list_reader(snapshot).load().await?;
        for file in list.entries() {
            add(&file.manifest_path)?;
            // A manifest shared by several snapshots is read once.
            if !manifests.insert(file.manifest_path.clone()) {
                continue;
            }
            let manifest = table.manifest_reader().read(file).await?;
            for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
                let data = entry.data_file();
                match data.content_type() {
                    DataContentType::Data | DataContentType::PositionDeletes => {
                        add(data.file_path())?;
                    }
                    DataContentType::EqualityDeletes => {
                        return Err(Error::Invalid(format!(
                            "{}: equality deletes are not used by spock",
                            data.file_path()
                        )));
                    }
                }
            }
        }
    }
    Ok(keys)
}
