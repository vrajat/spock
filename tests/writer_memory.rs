//! P1.6: memory bounds of a load (FR10). A counting global allocator tracks live heap bytes and
//! their peak; a mutex runs the tests one at a time so the peak belongs to one test.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use spock::catalog::Root;
use spock::ingest::batch::{BatchOptions, BatchReader};
use spock::ingest::plan::Plan;
use spock::writer::{Writer, WriterConfig};
use tempfile::TempDir;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

const MIB: usize = 1 << 20;

/// Peak heap above the level when called.
fn start() -> usize {
    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    base
}

/// Pass 1 holds ids only: a 100 MiB batch of 1 MiB docs plans in far less than one doc's size
/// per line, and a line over the limit is refused without being buffered.
#[test]
fn plan_memory_does_not_grow_with_document_size() {
    let _g = serial();
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("big.jsonl");
    let body = "x".repeat(MIB);
    let mut f = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
    for i in 0..100 {
        let line = format!(r#"{{"op":"upsert","id":"d-{i}","title":"t","body":"{body}"}}"#);
        writeln!(f, "{line}").unwrap();
    }
    f.flush().unwrap();
    drop(f);
    assert!(std::fs::metadata(&path).unwrap().len() > 100 * MIB as u64);

    let base = start();
    let plan = Plan::build(BatchReader::open(&path).unwrap()).unwrap();
    let peak = PEAK.load(Ordering::Relaxed) - base;
    assert_eq!(plan.len(), 100);
    eprintln!(
        "plan of 100 x 1 MiB docs: peak heap {:.1} MiB",
        peak as f64 / MIB as f64
    );
    assert!(peak < 8 * MIB, "peak {peak} B");

    // A 1 GiB line without a newline stops at the limit.
    let options = BatchOptions {
        max_line_bytes: MIB,
        index: None,
    };
    let endless = std::io::BufReader::new(std::io::repeat(b'x').take(1 << 30));
    let base = start();
    let err = BatchReader::new_with(endless, options)
        .err()
        .expect("too long");
    let peak = PEAK.load(Ordering::Relaxed) - base;
    assert!(matches!(err, spock::Error::Batch { line: 1, .. }), "{err}");
    assert!(peak < 4 * MIB, "peak {peak} B");
}

use std::io::Read as _;

/// A whole load of 1,500 docs of about 40 KB (60 MB of text) at `heap_mib` 48 keeps its peak
/// heap near `heap_mib`: pass 2 and the build never hold the batch.
/// About 70 s in debug builds; run with `cargo test --release -- --ignored`.
#[test]
#[ignore]
fn load_heap_stays_near_heap_mib_for_long_docs() {
    let _g = serial();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    rt.block_on(Writer::create_index(&index)).unwrap();

    let path = dir.path().join("long.jsonl");
    let mut f = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for i in 0..1_500 {
        let mut body = String::new();
        for _ in 0..5_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            body.push_str(&format!("w{}x{} ", state % 4_000, (state >> 20) % 13));
        }
        writeln!(
            f,
            r#"{{"op":"upsert","id":"d-{i}","title":"doc {i}","body":"{body}"}}"#
        )
        .unwrap();
    }
    f.flush().unwrap();
    drop(f);

    let heap_mib = 48;
    let w = Writer::new(
        &index,
        WriterConfig {
            heap_mib,
            ..WriterConfig::default()
        },
    );
    let base = start();
    let report = rt.block_on(w.load(&path, 1)).unwrap();
    let peak = PEAK.load(Ordering::Relaxed) - base;
    eprintln!(
        "load of {} long docs: peak heap {:.1} MiB for heap_mib {heap_mib}",
        report.upserts,
        peak as f64 / MIB as f64
    );
    assert_eq!(report.upserts, 1_500);
    // G12: peak ≤ budget + 25%
    assert!(peak <= heap_mib * MIB * 5 / 4, "peak {peak} B");
}
