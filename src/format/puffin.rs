//! Streaming Puffin files (Iceberg Puffin spec, uncompressed) over a `Store`.
//!
//! iceberg's `PuffinWriter` needs whole blobs in memory; this writer streams them.

use std::collections::BTreeMap;
use std::future::Future;
use std::ops::Range;
use std::path::Path;
use tokio::fs::File;
use tokio::io::AsyncReadExt;

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::storage::Store;
use crate::storage::store::StoreWriter;
use crate::{Error, Result};

const MAGIC: &[u8; 4] = b"PFA1";
/// Footer struct after the payload: payload size (u32 LE), flags (4 bytes), magic.
const FOOTER_STRUCT: usize = 12;
const COPY_CHUNK: usize = 1 << 20;

/// One blob entry of a Puffin footer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct BlobMeta {
    #[serde(rename = "type")]
    pub blob_type: String,
    pub fields: Vec<i32>,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub offset: u64,
    pub length: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct Footer {
    blobs: Vec<BlobMeta>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    properties: BTreeMap<String, String>,
}

/// Writes one Puffin file as one streaming PUT. Every blob has snapshot id and sequence
/// number -1; the footer has `created-by: spock`.
pub struct PuffinWriter {
    w: StoreWriter,
    at: u64,
    blobs: Vec<BlobMeta>,
}

impl PuffinWriter {
    pub async fn new(store: &Store, key: &str) -> Result<PuffinWriter> {
        let mut w = store.writer(key).await?;
        w.write(Bytes::from_static(MAGIC)).await?;
        Ok(PuffinWriter {
            w,
            at: MAGIC.len() as u64,
            blobs: vec![],
        })
    }

    /// Adds a blob held in memory.
    pub async fn add(
        &mut self,
        blob_type: &str,
        fields: Vec<i32>,
        properties: BTreeMap<String, String>,
        bytes: Bytes,
    ) -> Result<BlobMeta> {
        let length = bytes.len() as u64;
        self.w.write(bytes).await?;
        Ok(self.record(blob_type, fields, properties, length))
    }

    /// Adds a local file as a blob, copied in 1 MiB chunks; `len` is its expected size.
    pub async fn add_file(
        &mut self,
        blob_type: &str,
        properties: BTreeMap<String, String>,
        path: &Path,
        len: u64,
    ) -> Result<BlobMeta> {
        let mut f = File::open(path).await?;
        let mut copied = 0;
        loop {
            let mut buf = vec![0; COPY_CHUNK];
            let n = f.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            buf.truncate(n);
            copied += n as u64;
            self.w.write(Bytes::from(buf)).await?;
        }
        if copied != len {
            return Err(Error::Invalid(format!(
                "{} changed while it was copied",
                path.display()
            )));
        }
        Ok(self.record(blob_type, vec![], properties, copied))
    }

    fn record(
        &mut self,
        blob_type: &str,
        fields: Vec<i32>,
        properties: BTreeMap<String, String>,
        length: u64,
    ) -> BlobMeta {
        let meta = BlobMeta {
            blob_type: blob_type.into(),
            fields,
            snapshot_id: -1,
            sequence_number: -1,
            offset: self.at,
            length,
            properties,
        };
        self.at += length;
        self.blobs.push(meta.clone());
        meta
    }

    /// Writes the footer and closes the upload; returns the file size and the blobs.
    pub async fn finish(mut self) -> Result<(u64, Vec<BlobMeta>)> {
        let payload = serde_json::to_vec(&Footer {
            blobs: self.blobs.clone(),
            properties: [("created-by".to_string(), "spock".to_string())].into(),
        })?;
        let mut footer = Vec::with_capacity(payload.len() + 16);
        footer.extend_from_slice(MAGIC);
        footer.extend_from_slice(&payload);
        footer.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        footer.extend_from_slice(&[0; 4]);
        footer.extend_from_slice(MAGIC);
        self.w.write(Bytes::from(footer)).await?;
        let size = self.w.close().await?;
        Ok((size, self.blobs))
    }
}

/// The end of a Puffin file read so far, and its footer blobs.
pub struct Tail {
    bytes: Bytes,
    start: u64,
    pub blobs: Vec<BlobMeta>,
}

impl Tail {
    /// Reads the footer with one suffix GET of `first_read` bytes (a second if the footer is
    /// longer). `size` comes from the manifest. Checks both footer magics and that every blob
    /// lies between the header and the footer.
    pub async fn read(store: &Store, key: &str, size: u64, first_read: u64) -> Result<Tail> {
        Self::read_via(key, size, first_read, |r| store.read_range(key, r)).await
    }

    /// [`Tail::read`] with the range reads done by `read`, so a caller can serve them from a
    /// cache before the store.
    pub async fn read_via<F, Fut>(key: &str, size: u64, first_read: u64, read: F) -> Result<Tail>
    where
        F: Fn(Range<u64>) -> Fut,
        Fut: Future<Output = Result<Bytes>>,
    {
        let start = size.saturating_sub(first_read);
        let mut tail = Tail {
            bytes: read(start..size).await?,
            start,
            blobs: vec![],
        };
        let footer_start = tail.footer_start(key, size)?;
        tail.extend_via(footer_start, &read).await?;
        tail.decode_footer(key, footer_start)?;
        Ok(tail)
    }

    /// Parses a local copy of a file's suffix.
    pub(crate) fn from_suffix(key: &str, size: u64, bytes: Bytes) -> Result<Tail> {
        let bad = || Error::Invalid(format!("{key}: incomplete cached footer"));
        let mut tail = Tail {
            start: size.checked_sub(bytes.len() as u64).ok_or_else(bad)?,
            bytes,
            blobs: vec![],
        };
        let footer_start = tail.footer_start(key, size)?;
        if footer_start < tail.start {
            return Err(bad());
        }
        tail.decode_footer(key, footer_start)?;
        Ok(tail)
    }

    fn footer_start(&self, key: &str, size: u64) -> Result<u64> {
        let bad = |why: &str| Error::Invalid(format!("{key}: {why}"));
        let b = &self.bytes;
        let n = b.len();
        if n < FOOTER_STRUCT + 4 || &b[n - 4..] != MAGIC {
            return Err(bad("not a Puffin file"));
        }
        if b[n - 8..n - 4] != [0; 4] {
            return Err(bad("compressed Puffin footers are not supported"));
        }
        let payload_len = u32::from_le_bytes(b[n - 12..n - 8].try_into().unwrap()) as u64;
        size.checked_sub(payload_len + FOOTER_STRUCT as u64 + 4)
            .ok_or_else(|| bad("footer is longer than the file"))
    }

    fn decode_footer(&mut self, key: &str, footer_start: u64) -> Result<()> {
        let bad = |why: &str| Error::Invalid(format!("{key}: {why}"));
        let from = (footer_start - self.start) as usize;
        if &self.bytes[from..from + MAGIC.len()] != MAGIC {
            return Err(bad("footer does not start with the Puffin magic"));
        }
        let from = from + MAGIC.len();
        let end = self.bytes.len() - FOOTER_STRUCT;
        let footer: Footer = serde_json::from_slice(&self.bytes[from..end])?;
        for b in &footer.blobs {
            let inside = b.offset >= MAGIC.len() as u64
                && b.offset
                    .checked_add(b.length)
                    .is_some_and(|end| end <= footer_start);
            if !inside {
                return Err(bad(&format!(
                    "blob {} at {}+{} lies outside the file",
                    b.blob_type, b.offset, b.length
                )));
            }
        }
        self.blobs = footer.blobs;
        Ok(())
    }

    /// Makes the tail start at or before `from`, with one more range GET if needed.
    pub async fn extend_to(&mut self, store: &Store, key: &str, from: u64) -> Result<()> {
        self.extend_via(from, &|r| store.read_range(key, r)).await
    }

    /// [`Tail::extend_to`] with the range read done by `read`.
    pub async fn extend_via<F, Fut>(&mut self, from: u64, read: &F) -> Result<()>
    where
        F: Fn(Range<u64>) -> Fut,
        Fut: Future<Output = Result<Bytes>>,
    {
        if from < self.start {
            let head = read(from..self.start).await?;
            let mut joined = Vec::with_capacity(head.len() + self.bytes.len());
            joined.extend_from_slice(&head);
            joined.extend_from_slice(&self.bytes);
            self.bytes = Bytes::from(joined);
            self.start = from;
        }
        Ok(())
    }

    /// The bytes from `from` to the end of the file; `from` must lie inside the tail.
    pub fn suffix_from(&self, from: u64) -> Bytes {
        self.bytes.slice(from.saturating_sub(self.start) as usize..)
    }

    /// The first blob of `blob_type`.
    pub fn find(&self, blob_type: &str) -> Option<&BlobMeta> {
        self.blobs.iter().find(|b| b.blob_type == blob_type)
    }

    /// The bytes of a blob that lies inside the tail.
    pub fn blob(&self, b: &BlobMeta) -> Result<Bytes> {
        let from = b.offset.checked_sub(self.start);
        match from {
            Some(from) if from + b.length <= self.bytes.len() as u64 => {
                Ok(self.bytes.slice(from as usize..(from + b.length) as usize))
            }
            _ => Err(Error::Invalid(format!(
                "blob at {} is not in the tail",
                b.offset
            ))),
        }
    }
}
