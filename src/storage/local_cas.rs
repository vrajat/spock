//! Compare-and-swap of `root.json` on a local file system: lock file, compare, rename.
//!
//! Correct across processes on one host (`flock(2)`), not on network file systems.

use std::fs::{File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::{Error, Result};

const ROOT: &str = "root.json";
const LOCK: &str = "root.json.lock";

/// Sizes of the reads and writes one swap made, for the store counters.
#[derive(Clone, Copy, Debug, Default)]
pub struct SwapIo {
    pub read_bytes: u64,
    pub written_bytes: u64,
}

#[derive(Deserialize)]
struct Version {
    version: u64,
}

/// Replaces `<dir>/root.json` with `bytes` if its `version` equals `base`.
/// `base = None` creates it, failing with `AlreadyExists` if it exists; a mismatch is `Conflict`.
/// Blocking: call it from `spawn_blocking`.
pub fn swap(dir: &Path, base: Option<u64>, bytes: &[u8]) -> Result<SwapIo> {
    std::fs::create_dir_all(dir)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(LOCK))?;
    lock.lock()?;
    let res = swap_locked(dir, base, bytes);
    lock.unlock()?;
    res
}

fn swap_locked(dir: &Path, base: Option<u64>, bytes: &[u8]) -> Result<SwapIo> {
    let root = dir.join(ROOT);
    let (current, read_bytes) = match std::fs::read(&root) {
        Ok(b) => (
            Some(serde_json::from_slice::<Version>(&b)?.version),
            b.len(),
        ),
        Err(e) if e.kind() == ErrorKind::NotFound => (None, 0),
        Err(e) => return Err(e.into()),
    };
    match (base, current) {
        (None, Some(_)) => return Err(Error::AlreadyExists(root.display().to_string())),
        (b, c) if b != c => return Err(Error::Conflict),
        _ => {}
    }
    let tmp = dir.join(format!("{ROOT}.tmp-{}", uuid::Uuid::new_v4()));
    if let Err(e) = write_synced(&tmp, bytes).and_then(|_| std::fs::rename(&tmp, &root)) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    File::open(dir)?.sync_all()?;
    Ok(SwapIo {
        read_bytes: read_bytes as u64,
        written_bytes: bytes.len() as u64,
    })
}

fn write_synced(path: &PathBuf, bytes: &[u8]) -> std::io::Result<()> {
    let mut f = File::create_new(path)?;
    f.write_all(bytes)?;
    f.sync_all()
}
