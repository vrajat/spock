//! Process-wide heap tracking for integration tests that assert memory bounds.

use std::alloc::{GlobalAlloc, Layout, System};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

pub static LIVE: AtomicUsize = AtomicUsize::new(0);
pub static PEAK: AtomicUsize = AtomicUsize::new(0);

struct Counting;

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

/// Run the real measurement in a filtered subprocess so allocations from sibling tests cannot
/// affect the process-wide peak. Returns true in that subprocess and false in the harness parent.
pub fn run_isolated(test_name: &str) -> bool {
    if std::env::var_os("SPOCK_MEMORY_TEST_CHILD").is_some() {
        return true;
    }
    let status = Command::new(std::env::current_exe().unwrap())
        .args([test_name, "--exact", "--include-ignored", "--nocapture"])
        .env("SPOCK_MEMORY_TEST_CHILD", "1")
        .status()
        .unwrap();
    assert!(status.success(), "isolated memory test failed: {test_name}");
    false
}
