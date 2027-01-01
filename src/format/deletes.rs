//! Native Tantivy delete files in `*.del.puffin` containers.
//!
//! Every blob is a complete Tantivy `.del` file: an alive bitset followed by Tantivy's
//! footer. A deleted position is a Tantivy doc id in the referenced segment.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, Struct};
use roaring::RoaringTreemap;
use tantivy::directory::footer::Footer;
use tantivy::directory::{
    Directory, FileSlice, ManagedDirectory, OwnedBytes, RamDirectory, TerminatingWrite,
};
use tantivy::fastfield::{AliveBitSet, write_alive_bitset};

use crate::format::puffin::PuffinWriter;
use crate::storage::Store;
use crate::{Error, Result};

/// Puffin blob type of a native Tantivy delete file.
pub const DELETE_BLOB: &str = "spock-tantivy-delete-v1";
/// Object-name suffix of a Puffin file containing native Tantivy delete blobs.
pub const DELETE_FILE_SUFFIX: &str = ".del.puffin";

/// One data file whose position deletes are being written.
#[derive(Clone, Debug)]
pub struct DeleteTarget {
    pub segment: String,
    pub max_doc: u32,
    pub deleted: RoaringTreemap,
    pub partition: Struct,
    pub partition_spec_id: i32,
}

/// A validated native Tantivy delete file.
///
/// `bytes` includes Tantivy's footer and can be materialized directly as a `.del` file.
#[derive(Clone, Debug)]
pub struct DeleteData {
    pub bytes: OwnedBytes,
    pub deleted: u32,
    pub max_doc: u32,
}

impl DeleteData {
    /// Converts the deleted doc ids to the writer's in-memory representation.
    pub fn to_roaring(&self) -> Result<RoaringTreemap> {
        let (_, alive) = open(&self.bytes, Some(self.max_doc))?;
        Ok((0..self.max_doc)
            .filter(|id| alive.is_deleted(*id))
            .map(u64::from)
            .collect())
    }
}

fn invalid(why: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("native delete file: {why}"))
}

/// Encodes a complete Tantivy `.del` file for a segment of `max_doc` docs.
pub fn encode(max_doc: u32, deleted: &RoaringTreemap) -> Result<Vec<u8>> {
    if deleted.max().is_some_and(|id| id >= u64::from(max_doc)) {
        return Err(invalid(format!(
            "a deleted position is past the segment's {max_doc} docs"
        )));
    }
    let mut alive = tantivy_common::BitSet::with_max_value_and_full(max_doc);
    for id in deleted {
        alive.remove(id as u32);
    }
    // A managed directory supplies the versioned footer and checksum Tantivy expects.
    let ram = ManagedDirectory::wrap(Box::new(RamDirectory::create()))?;
    let path = Path::new("delete.del");
    let mut writer = ram.open_write(path).map_err(io::Error::other)?;
    write_alive_bitset(&alive, &mut writer)?;
    writer.terminate()?;
    Ok(ram.atomic_read(path).map_err(io::Error::other)?)
}

/// Validates and decodes a complete Tantivy `.del` file.
///
/// When `expected_max_doc` is known from the segment's `record_count`, a mismatch is
/// rejected. Malformed footers, checksums and alive bitsets return `Invalid` rather than
/// reaching Tantivy's assertions.
pub fn decode(bytes: &[u8], expected_max_doc: Option<u32>) -> Result<DeleteData> {
    let owned = OwnedBytes::new(bytes.to_vec());
    let (max_doc, alive) = open(&owned, expected_max_doc)?;
    let alive_count = u32::try_from(alive.num_alive_docs())
        .map_err(|_| invalid("alive document count exceeds u32"))?;
    let deleted = max_doc
        .checked_sub(alive_count)
        .ok_or_else(|| invalid("alive document count exceeds max_doc"))?;
    Ok(DeleteData {
        bytes: owned,
        deleted,
        max_doc,
    })
}

/// Extracts and checks Tantivy's footer and alive bitset without panicking on bad bytes.
fn open(bytes: &OwnedBytes, expected_max_doc: Option<u32>) -> Result<(u32, AliveBitSet)> {
    // Footer::extract_footer checks for four bytes but then reads an eight-byte footer tail.
    if bytes.len() < 8 {
        return Err(invalid("file is shorter than the Tantivy footer metadata"));
    }
    let file = FileSlice::new(Arc::new(bytes.clone()));
    let (footer, body) = Footer::extract_footer(file).map_err(invalid)?;
    footer
        .is_compatible()
        .map_err(|e| invalid(format!("incompatible Tantivy footer: {e:?}")))?;
    let body = body.read_bytes().map_err(invalid)?;
    if crc32fast::hash(body.as_slice()) != footer.crc {
        return Err(invalid("Tantivy footer checksum mismatch"));
    }
    let max_doc_bytes: [u8; 4] = body
        .as_slice()
        .get(..4)
        .ok_or_else(|| invalid("alive bitset is shorter than its max_doc header"))?
        .try_into()
        .map_err(|_| invalid("invalid alive bitset max_doc header"))?;
    let max_doc = u32::from_le_bytes(max_doc_bytes);
    if let Some(expected) = expected_max_doc
        && max_doc != expected
    {
        return Err(invalid(format!(
            "max_doc is {max_doc}, expected {expected}"
        )));
    }
    // ReadOnlyBitSet::open asserts this shape. Check it before calling AliveBitSet::open.
    let words = usize::try_from(max_doc.div_ceil(64)).map_err(|_| invalid("invalid max_doc"))?;
    let expected_body_len = words
        .checked_mul(8)
        .and_then(|n| n.checked_add(4))
        .ok_or_else(|| invalid("alive bitset length overflows usize"))?;
    if body.len() != expected_body_len {
        return Err(invalid(format!(
            "alive bitset is {} bytes, expected {expected_body_len} for max_doc {max_doc}",
            body.len()
        )));
    }
    let used_in_last_word = max_doc % 64;
    if used_in_last_word != 0 {
        let last_word: [u8; 8] = body.as_slice()[body.len() - 8..]
            .try_into()
            .map_err(|_| invalid("alive bitset has no complete final word"))?;
        let padding = u64::from_le_bytes(last_word) & (u64::MAX << used_in_last_word);
        if padding != 0 {
            return Err(invalid("alive bitset has set bits at or past max_doc"));
        }
    }
    Ok((max_doc, AliveBitSet::open(body)))
}

/// Reads and validates the native delete blob at `offset..offset + len` of `url`.
/// The range values come from the delete-file entry; `expected_max_doc` comes from its segment.
pub async fn read(
    store: &Store,
    url: &str,
    offset: i64,
    len: i64,
    expected_max_doc: Option<u32>,
) -> Result<DeleteData> {
    let (Ok(offset), Ok(len)) = (u64::try_from(offset), u64::try_from(len)) else {
        return Err(Error::Invalid(format!("{url}: negative delete range")));
    };
    let end = offset
        .checked_add(len)
        .ok_or_else(|| Error::Invalid(format!("{url}: delete range overflows u64")))?;
    let key = store.key_of(url)?;
    decode(&store.read_range(key, offset..end).await?, expected_max_doc)
}

/// Reads the raw delete-file bytes at `offset..offset + len` of the file at `url` (one
/// range GET), for callers that cache them before decoding.
pub(crate) async fn read_bytes(store: &Store, url: &str, offset: i64, len: i64) -> Result<Bytes> {
    let (Ok(offset), Ok(len)) = (u64::try_from(offset), u64::try_from(len)) else {
        return Err(Error::Invalid(format!("{url}: negative delete range")));
    };
    let end = offset
        .checked_add(len)
        .ok_or_else(|| Error::Invalid(format!("{url}: delete range overflows u64")))?;
    let key = store.key_of(url)?;
    store.read_range(key, offset..end).await
}

/// Reads and validates the native delete file of a delete-file entry.
pub async fn read_entry(
    store: &Store,
    entry: &DataFile,
    expected_max_doc: Option<u32>,
) -> Result<DeleteData> {
    let (Some(offset), Some(len)) = (entry.content_offset(), entry.content_size_in_bytes()) else {
        return Err(Error::Invalid(format!(
            "{} has no delete range",
            entry.file_path()
        )));
    };
    read(store, entry.file_path(), offset, len, expected_max_doc).await
}

/// Writes one `*.del.puffin` at `key` with one native delete blob per segment.
/// Each tuple is `(segment data-file path, segment max_doc, deleted doc ids)`.
pub async fn write_delete_file(
    store: &Store,
    key: &str,
    deletes: &[(String, u32, RoaringTreemap)],
) -> Result<Vec<DataFile>> {
    let targets: Vec<_> = deletes
        .iter()
        .map(|(segment, max_doc, deleted)| DeleteTarget {
            segment: segment.clone(),
            max_doc: *max_doc,
            deleted: deleted.clone(),
            partition: Struct::empty(),
            partition_spec_id: 0,
        })
        .collect();
    write_delete_file_for_targets(store, key, &targets).await
}

/// Writes position-delete entries with the partition metadata of each referenced data file.
pub async fn write_delete_file_for_targets(
    store: &Store,
    key: &str,
    deletes: &[DeleteTarget],
) -> Result<Vec<DataFile>> {
    let mut writer = PuffinWriter::new(store, key).await?;
    let mut blobs = vec![];
    for target in deletes {
        let props = BTreeMap::from([
            ("referenced-data-file".to_string(), target.segment.clone()),
            ("cardinality".to_string(), target.deleted.len().to_string()),
        ]);
        let bytes = Bytes::from(encode(target.max_doc, &target.deleted)?);
        blobs.push(writer.add(DELETE_BLOB, vec![], props, bytes).await?);
    }
    let (size, _) = writer.finish().await?;
    let url = store.url_of(key);
    deletes
        .iter()
        .zip(blobs)
        .map(|(target, blob)| {
            DataFileBuilder::default()
                .content(DataContentType::PositionDeletes)
                .file_path(url.clone())
                .file_format(DataFileFormat::Puffin)
                .partition(target.partition.clone())
                .record_count(target.deleted.len())
                .file_size_in_bytes(size)
                .partition_spec_id(target.partition_spec_id)
                .referenced_data_file(Some(target.segment.clone()))
                .content_offset(Some(blob.offset as i64))
                .content_size_in_bytes(Some(blob.length as i64))
                .build()
                .map_err(|e| Error::Invalid(format!("delete entry: {e}")))
        })
        .collect()
}
