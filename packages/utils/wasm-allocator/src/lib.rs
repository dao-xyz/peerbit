//! The allocator of Peerbit's WebAssembly modules. Linking this crate is enough
//! to use it: `use peerbit_wasm_allocator as _;`.
//!
//! Rust's own allocator grows WebAssembly memory 64 KiB at a time. To JavaScript
//! every growth is a new buffer as large as the whole memory, and once that is
//! more than 64 MiB, V8 answers each one by collecting the entire JavaScript
//! heap. Growing by a share of the memory instead makes growth rare. Room that
//! is not used yet costs address space only.
#![cfg(target_arch = "wasm32")]

use core::arch::wasm32::memory_size;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

const PAGE_BYTES: usize = 64 * 1024;
/// Each growth adds at least one part in this many.
const GROWTH_SHARE: usize = 8;

struct ProportionalGrowth;

#[global_allocator]
static ALLOCATOR: ProportionalGrowth = ProportionalGrowth;

/// The size of the memory, in pages, when room was last made in it.
static PAGES: AtomicUsize = AtomicUsize::new(0);

/// If an allocation made the memory grow, grow it further: take a large block
/// and give it back. It stays available, as WebAssembly memory never shrinks.
#[inline]
fn make_room() {
    let pages = memory_size::<0>();
    if pages == PAGES.load(Relaxed) {
        return;
    }
    if let Ok(room) = Layout::from_size_align(pages / GROWTH_SHARE * PAGE_BYTES, 8) {
        if room.size() > 0 {
            // SAFETY: the size is not zero, and the block is freed as it was taken.
            unsafe {
                let block = System.alloc(room);
                if !block.is_null() {
                    System.dealloc(block, room);
                }
            }
        }
    }
    PAGES.store(memory_size::<0>(), Relaxed);
}

// SAFETY: every block comes from, and goes back to, the system allocator.
unsafe impl GlobalAlloc for ProportionalGrowth {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let block = System.alloc(layout);
        make_room();
        block
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let block = System.alloc_zeroed(layout);
        make_room();
        block
    }

    unsafe fn realloc(&self, block: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let block = System.realloc(block, layout, size);
        make_room();
        block
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        System.dealloc(block, layout);
    }
}
