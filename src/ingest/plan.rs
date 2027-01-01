//! Pass 1 of a load: validate the whole batch and keep each id's last line (FR5, FR6).
//!
//! Memory holds ids, line numbers and op kinds only, never documents.

use std::collections::HashMap;
use std::io::BufRead;

use crate::ingest::batch::{BatchReader, Format, Op};
use crate::{Error, Result};

/// Whether an id's last op upserts or deletes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpKind {
    Upsert,
    Delete,
}

/// The line and kind of an id's last op.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Last {
    pub line: u64,
    pub kind: OpKind,
}

/// The last-wins plan of a valid batch. Pass 2 keeps an op only when `is_last(id, line)`.
#[derive(Clone, Debug)]
pub struct Plan {
    format: Format,
    ops: u64,
    last: HashMap<String, Last>,
}

impl Plan {
    /// Streams the whole batch; the first bad line fails the plan with its number.
    pub fn build<R: BufRead>(reader: BatchReader<R>) -> Result<Plan> {
        Self::build_with_append_only(reader, false)
    }

    /// Builds a plan while optionally rejecting every delete operation as it is read.
    /// The ordinary [`Plan::build`] API keeps its existing behavior.
    pub(crate) fn build_with_append_only<R: BufRead>(
        reader: BatchReader<R>,
        append_only: bool,
    ) -> Result<Plan> {
        let format = reader.format();
        let mut ops = 0;
        let mut last = HashMap::new();
        for entry in reader {
            let entry = entry?;
            let (id, kind) = match entry.op {
                Op::Upsert(doc) => (doc.id, OpKind::Upsert),
                Op::Delete { .. } if append_only => {
                    return Err(Error::Batch {
                        line: entry.line,
                        reason: "delete operations are not allowed in append-only mode".into(),
                    });
                }
                Op::Delete { id } => (id, OpKind::Delete),
            };
            ops += 1;
            last.insert(
                id,
                Last {
                    line: entry.line,
                    kind,
                },
            );
        }
        Ok(Plan { format, ops, last })
    }

    pub fn format(&self) -> Format {
        self.format
    }

    /// Ops in the batch, before last-wins.
    pub fn ops(&self) -> u64 {
        self.ops
    }

    /// Distinct ids.
    pub fn len(&self) -> usize {
        self.last.len()
    }

    pub fn is_empty(&self) -> bool {
        self.last.is_empty()
    }

    pub fn get(&self, id: &str) -> Option<Last> {
        self.last.get(id).copied()
    }

    /// True if the op at `line` is the last one for `id`.
    pub fn is_last(&self, id: &str, line: u64) -> bool {
        self.get(id).is_some_and(|l| l.line == line)
    }

    /// Ids whose last op is `kind`.
    pub fn ids(&self, kind: OpKind) -> impl Iterator<Item = &str> {
        self.last
            .iter()
            .filter(move |(_, l)| l.kind == kind)
            .map(|(id, _)| id.as_str())
    }
}
