//! C FFI over the `pivco` crate for the ClickHouse `PIVCO` compression codec, see `include/pivco.h`.

use std::cell::Cell;
use std::panic::{self, AssertUnwindSafe};
use std::{ptr, slice};

use pivco::{ByteDecoder, ByteEncoder, ByteOptions, DEFAULT_BYTE_BLOCK_SIZE};

// The buffers of a coder serve all blocks of a thread. A call takes the coder out, so a panic drops it.
thread_local! {
    static ENCODER: Cell<Option<ByteEncoder>> = const { Cell::new(None) };
    static DECODER: Cell<Option<ByteDecoder>> = const { Cell::new(None) };
}

fn options_for_level(level: i32) -> Option<ByteOptions> {
    Some(match level {
        1 => ByteOptions::fast(),
        2 => ByteOptions::fast().with_pha(true),
        3 => ByteOptions::pha().with_segment_blocks(1),
        _ => return None,
    })
}

#[no_mangle]
pub extern "C" fn pivco_compress_bound(src_size: u64) -> u64 {
    // A block that does not get smaller is stored as is, padded to four bytes, and every block can have a tree of its own.
    // The sizes are in FORMAT.md of the crate.
    const HEADER: u64 = 24;
    const MAX_TREE: u64 = 512 + 2;
    let blocks = src_size.div_ceil(DEFAULT_BYTE_BLOCK_SIZE as u64);
    let trees = 1 + blocks;
    let directory = 8 * (blocks + 1);
    let tree_indexes = 2 + 2 * blocks;
    let padding = 4 * (blocks + 1);
    HEADER + trees * MAX_TREE + tree_indexes + directory + padding + src_size
}

/// # Safety
/// `src` is readable for `src_size` bytes and `dst` is writable for `dst_capacity` bytes.
#[no_mangle]
pub unsafe extern "C" fn pivco_compress(
    level: i32,
    src: *const u8,
    src_size: u64,
    dst: *mut u8,
    dst_capacity: u64,
) -> u64 {
    let compress = || {
        let input = if src_size == 0 { &[] } else { slice::from_raw_parts(src, src_size as usize) };
        let mut out = Vec::new();
        let mut encoder = ENCODER.take().unwrap_or_default();
        encoder.compress_into(input, options_for_level(level)?, &mut out).ok()?;
        ENCODER.set(Some(encoder));
        if out.len() as u64 > dst_capacity {
            return None;
        }
        ptr::copy_nonoverlapping(out.as_ptr(), dst, out.len());
        Some(out.len() as u64)
    };
    panic::catch_unwind(AssertUnwindSafe(compress)).ok().flatten().unwrap_or(0)
}

/// # Safety
/// `src` is readable for `src_size` bytes and `dst` is writable for `dst_size` bytes.
#[no_mangle]
pub unsafe extern "C" fn pivco_decompress(src: *const u8, src_size: u64, dst: *mut u8, dst_size: u64) -> bool {
    let decompress = || {
        let input = slice::from_raw_parts(src, src_size as usize);
        let mut empty = [];
        let output = if dst_size == 0 { &mut empty[..] } else { slice::from_raw_parts_mut(dst, dst_size as usize) };
        let mut decoder = DECODER.take().unwrap_or_default();
        let result = decoder.decompress_into(input, output);
        DECODER.set(Some(decoder));
        matches!(result, Ok(size) if size as u64 == dst_size)
    };
    panic::catch_unwind(AssertUnwindSafe(decompress)).unwrap_or(false)
}
