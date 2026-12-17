//! P1.8: memory bound of a merge. A counting global allocator tracks live heap bytes and their
//! peak. Segment files are memory-mapped by Tantivy and are not heap.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};

use spock::catalog::Root;
use spock::maintainer::{MergeConfig, Merger};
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

const MIB: usize = 1 << 20;

/// A merge of three segments of 500 docs of about 40 KB (60 MB of text), 5% deleted, at
/// `heap_mib` 48 keeps its peak heap near `heap_mib`: it never holds the segments.
/// About 12 s in release builds; run with `cargo test --release -- --ignored`.
#[test]
#[ignore]
fn merge_heap_stays_near_heap_mib_for_long_docs() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    rt.block_on(Writer::create_index(&index)).unwrap();

    let heap_mib = 48;
    let writer = Writer::new(
        &index,
        WriterConfig {
            heap_mib,
            ..WriterConfig::default()
        },
    );
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for batch in 0..3 {
        let path = dir.path().join(format!("long{batch}.jsonl"));
        let mut f = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
        for i in 0..500 {
            let mut body = String::new();
            for _ in 0..5_000 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                body.push_str(&format!("w{}x{} ", state % 4_000, (state >> 20) % 13));
            }
            writeln!(
                f,
                r#"{{"op":"upsert","id":"d-{batch}-{i}","title":"doc {i}","body":"{body}"}}"#
            )
            .unwrap();
        }
        f.flush().unwrap();
        drop(f);
        rt.block_on(writer.load(&path, batch + 1)).unwrap();
    }
    let deletes = dir.path().join("deletes.jsonl");
    let lines: Vec<String> = (0..75)
        .map(|i| format!(r#"{{"op":"delete","id":"d-{}-{}"}}"#, i % 3, i * 6))
        .collect();
    std::fs::write(&deletes, lines.join("\n") + "\n").unwrap();
    rt.block_on(writer.load(&deletes, 4)).unwrap();

    let merger = Merger::new(
        &index,
        MergeConfig {
            heap_mib,
            ..MergeConfig::default()
        },
    );
    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    let report = rt.block_on(merger.merge()).unwrap();
    let peak = PEAK.load(Ordering::Relaxed) - base;
    eprintln!(
        "merge of {} segments into {} docs: peak heap {:.1} MiB for heap_mib {heap_mib}",
        report.merged.len(),
        report.live_docs,
        peak as f64 / MIB as f64
    );
    assert_eq!((report.merged.len(), report.live_docs), (3, 1_425));
    assert!(peak <= heap_mib * MIB * 5 / 4, "peak {peak} B");
}
