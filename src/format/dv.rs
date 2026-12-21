//! Deletion vectors: Iceberg spec framing, `*.dv.puffin` files and their delete-file entries.
//!
//! A DV position is a Tantivy doc id in the referenced segment.

use std::collections::BTreeMap;

use bytes::Bytes;
use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat};
use roaring::RoaringTreemap;

use crate::format::puffin::PuffinWriter;
use crate::storage::Store;
use crate::{Error, Result};

/// Puffin blob type of a deletion vector.
pub const DV_BLOB: &str = "deletion-vector-v1";
/// Field id of the reserved `_pos` column, which DV blobs reference.
const POS_FIELD: i32 = 2_147_483_645;
const DV_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];

/// Frames a DV: big-endian length of magic + bitmap, magic, portable 64-bit roaring
/// bitmap, then the big-endian CRC-32 of magic + bitmap.
pub fn encode(deleted: &RoaringTreemap) -> Result<Vec<u8>> {
    let mut body = DV_MAGIC.to_vec();
    deleted.serialize_into(&mut body)?;
    let mut out = Vec::with_capacity(body.len() + 8);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
    Ok(out)
}

/// Parses a framed DV, checking its length, magic and CRC.
pub fn decode(blob: &[u8]) -> Result<RoaringTreemap> {
    let bad = |why: &str| Error::Invalid(format!("deletion vector: {why}"));
    let len_bytes: [u8; 4] = blob
        .get(..4)
        .ok_or_else(|| bad("short"))?
        .try_into()
        .unwrap();
    let len = u32::from_be_bytes(len_bytes) as usize;
    if blob.len() != len + 8 {
        return Err(bad("length does not match the blob size"));
    }
    let body = &blob[4..4 + len];
    if body.get(..4) != Some(&DV_MAGIC[..]) {
        return Err(bad("bad magic"));
    }
    if crc32fast::hash(body).to_be_bytes() != blob[4 + len..] {
        return Err(bad("CRC mismatch"));
    }
    Ok(RoaringTreemap::deserialize_from(&body[4..])?)
}

/// Reads and decodes the DV blob at `offset..offset + len` of the file at `url` (one
/// range GET). The values come from the delete-file entry.
pub async fn read(store: &Store, url: &str, offset: i64, len: i64) -> Result<RoaringTreemap> {
    decode(&read_blob(store, url, offset, len).await?)
}

pub(crate) async fn read_blob(store: &Store, url: &str, offset: i64, len: i64) -> Result<Bytes> {
    let (Ok(offset), Ok(len)) = (u64::try_from(offset), u64::try_from(len)) else {
        return Err(Error::Invalid(format!("{url}: negative DV range")));
    };
    let key = store.key_of(url)?;
    store.read_range(key, offset..offset + len).await
}

/// Reads the DV of a delete-file entry.
pub async fn read_entry(store: &Store, entry: &DataFile) -> Result<RoaringTreemap> {
    let (Some(offset), Some(len)) = (entry.content_offset(), entry.content_size_in_bytes()) else {
        return Err(Error::Invalid(format!(
            "{} has no DV range",
            entry.file_path()
        )));
    };
    read(store, entry.file_path(), offset, len).await
}

/// Writes one `*.dv.puffin` at `key` with one DV blob per segment and returns the
/// delete-file entries. `dvs` pairs a segment's data file path with its deleted doc ids.
pub async fn write_dv_file(
    store: &Store,
    key: &str,
    dvs: &[(String, RoaringTreemap)],
) -> Result<Vec<DataFile>> {
    let mut w = PuffinWriter::new(store, key).await?;
    let mut blobs = vec![];
    for (segment, deleted) in dvs {
        let props = BTreeMap::from([
            ("referenced-data-file".to_string(), segment.clone()),
            ("cardinality".to_string(), deleted.len().to_string()),
        ]);
        let bytes = Bytes::from(encode(deleted)?);
        blobs.push(w.add(DV_BLOB, vec![POS_FIELD], props, bytes).await?);
    }
    let (size, _) = w.finish().await?;
    let url = store.url_of(key);
    dvs.iter()
        .zip(blobs)
        .map(|((segment, deleted), blob)| {
            DataFileBuilder::default()
                .content(DataContentType::PositionDeletes)
                .file_path(url.clone())
                .file_format(DataFileFormat::Puffin)
                .record_count(deleted.len())
                .file_size_in_bytes(size)
                .partition_spec_id(0)
                .referenced_data_file(Some(segment.clone()))
                .content_offset(Some(blob.offset as i64))
                .content_size_in_bytes(Some(blob.length as i64))
                .build()
                .map_err(|e| Error::Invalid(format!("DV entry: {e}")))
        })
        .collect()
}
