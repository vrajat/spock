//! Consumer loop that loads buffered batches into an index until shutdown.
//!
//! Each batch is committed before it is acknowledged, so a restart resumes from the index's
//! last committed batch id without losing or replaying an acknowledged batch.

use std::future::Future;
use std::io::Cursor;
use std::time::Duration;

use crate::catalog::IndexRef;
use crate::ingest::{BatchSource, BufferedBatch};
use crate::{Error, Result};

use super::{Writer, WriterConfig, last_batch_id};

/// Consumer loop settings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestConfig {
    /// Delay between polls while the source has no batch.
    pub poll_interval: Duration,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(500),
        }
    }
}

/// What an ingestion run processed and acknowledged.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IngestReport {
    /// Batches processed and acknowledged (including batches already committed by a fenced
    /// consumer during handoff recovery).
    pub batches: u64,
    /// Batch id of the last committed batch, if any.
    pub last_batch_id: Option<u64>,
}

/// Loads batches from a [`BatchSource`] into an index.
pub struct IngestRunner {
    writer: Writer,
    config: IngestConfig,
}

impl IngestRunner {
    pub fn new(index: &IndexRef, writer: WriterConfig, config: IngestConfig) -> Self {
        Self {
            writer: Writer::new(index, writer),
            config,
        }
    }

    /// The sequence to resume from: the index's last batch id, or zero when it has none.
    ///
    /// Batch sequence `seq` commits as batch id `seq + 1`, so the last committed batch id is
    /// also the next unprocessed sequence.
    pub async fn resume_from(&self) -> Result<u64> {
        let (_, table) = self.writer.catalog.head(&self.writer.index).await?;
        Ok(last_batch_id(&table)?.unwrap_or(0))
    }

    /// Commits and acknowledges batches until `shutdown` resolves.
    ///
    /// Shutdown is taken between batches and during idle polling. Commit happens before ack,
    /// and the batch id is the batch's sequence plus one.
    pub async fn run<S: BatchSource>(
        &self,
        source: &mut S,
        shutdown: impl Future<Output = ()>,
    ) -> Result<IngestReport> {
        tokio::pin!(shutdown);
        self.writer.mark_ingest_managed().await?;
        let mut report = IngestReport::default();
        loop {
            let batch = tokio::select! {
                biased;
                () = &mut shutdown => break,
                batch = source.next_batch() => batch?,
            };
            let Some(BufferedBatch { seq, payload }) = batch else {
                tokio::select! {
                    biased;
                    () = &mut shutdown => break,
                    () = tokio::time::sleep(self.config.poll_interval) => {}
                }
                continue;
            };
            let batch_id = seq.checked_add(1).ok_or_else(|| {
                Error::Buffer(format!("batch sequence {seq} overflows the batch id"))
            })?;
            match self
                .writer
                .load_reader_ingest(Cursor::new(payload), batch_id)
                .await
            {
                Ok(_) => {}
                Err(e @ Error::Invalid(_)) | Err(e @ Error::LostRace { .. }) => {
                    // An older fenced consumer may have won the commit for this batch id even
                    // after its ack failed. If the batch id is already committed, ack confirms
                    // this consumer is active and unfenced.
                    if self.resume_from().await? < batch_id {
                        return Err(e);
                    }
                }
                Err(e) => return Err(e),
            }
            source.ack(seq).await?;
            report.batches += 1;
            report.last_batch_id = Some(batch_id);
        }
        Ok(report)
    }
}
