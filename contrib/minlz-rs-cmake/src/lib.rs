//! C functions over the `minlz` crate for the ClickHouse `MinLZ` compression codec (see `include/minlz.h`).
//!
//! The crate writes and reads a block only through a `Vec`, which cannot refer to a buffer of the C++ code. So a
//! block is compressed and decompressed in a buffer of this wrapper, and then copied to the buffer of the caller.
//! A thread keeps its buffers between the calls: allocating one for every block is slower than the copy, and the
//! decoder of the SIMD blocks needs an output that is initialized, which a buffer that was already used is.

use std::cell::Cell;
use std::panic::{self, AssertUnwindSafe};
use std::ptr;
use std::slice;
use std::thread::LocalKey;

use minlz::Level;

// Keep in sync with `MinLZStatus` in `include/minlz.h`.
const MINLZ_OK: i32 = 0;
const MINLZ_ERROR: i32 = -1;

/// The codec splits its data into blocks of at most this size, which is a part of its format.
const _: () = assert!(minlz::MAX_BLOCK_SIZE >= 8 << 20);

/// A thread keeps a buffer up to this size. ClickHouse compresses blocks of about 1 MiB, and a block of 8 MiB takes a
/// single value of that size: a buffer for it is released after the call.
const MAX_KEPT_CAPACITY: usize = 2 << 20;

/// A SIMD block codes its literals and operations with Huffman tables, which makes ordinary data 17% to 28% smaller
/// than a classic block. Data that is mostly long runs of the same values is the opposite case: a classic block
/// describes a run in a few bytes, so it is several times smaller than the SIMD block, and it is decoded several
/// times faster. So when a level with SIMD blocks makes the data at least this many times smaller, the data is also
/// compressed as a classic block, and the smaller block of the two is kept. On column data, a classic block is
/// practically never the smaller one below this ratio, and compressing such data once more takes little time.
const CLASSIC_ATTEMPT_RATIO: usize = 16;

/// The level with classic blocks to try after `level`, if `level` writes SIMD blocks: the same compressor, except
/// for the "smallest" one, which on such data is about ten times slower than the "balanced" one for 1% of the size.
fn classic_alternative(level: Level) -> Option<Level> {
    match level {
        Level::SuperFastSimd => Some(Level::SuperFast),
        Level::FastestSimd => Some(Level::Fastest),
        Level::BalancedSimd | Level::SmallestSimd => Some(Level::Balanced),
        _ => None,
    }
}

thread_local! {
    static COMPRESSED: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    static DECOMPRESSED: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

/// Calls `f` with the buffer of the thread. A thread that is being destroyed has no buffer any more and gets a new
/// one.
fn with_buffer<R>(key: &'static LocalKey<Cell<Vec<u8>>>, f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
    let mut buffer = key.try_with(Cell::take).unwrap_or_default();
    let result = f(&mut buffer);
    if buffer.capacity() <= MAX_KEPT_CAPACITY {
        let _ = key.try_with(|cell| cell.set(buffer));
    }
    result
}

/// # Safety
///
/// `data` must be readable for `size` bytes, unless `size` is zero.
unsafe fn bytes<'a>(data: *const u8, size: usize) -> &'a [u8] {
    if size == 0 {
        &[]
    } else {
        // SAFETY: the caller guarantees `size` readable bytes at `data`.
        unsafe { slice::from_raw_parts(data, size) }
    }
}

#[no_mangle]
pub extern "C" fn minlz_max_compressed_size(src_size: u64) -> u64 {
    usize::try_from(src_size)
        .ok()
        .and_then(minlz::max_encoded_len)
        .map_or(0, |size| size as u64)
}

/// # Safety
///
/// `src` must be readable for `src_size` bytes, `dst` writable for `dst_capacity` bytes, and `out_size` writable.
#[no_mangle]
pub unsafe extern "C" fn minlz_compress(
    level: i32,
    src: *const u8,
    src_size: u64,
    dst: *mut u8,
    dst_capacity: u64,
    out_size: *mut u64,
) -> i32 {
    let compress = || {
        let Ok(level) = Level::try_from(level) else {
            return MINLZ_ERROR;
        };
        let Ok(src_size) = usize::try_from(src_size) else {
            return MINLZ_ERROR;
        };
        // SAFETY: the caller guarantees `src_size` readable bytes at `src`.
        let src = unsafe { bytes(src, src_size) };

        with_buffer(&COMPRESSED, |block| {
            if minlz::encode(block, src, level).is_err() || block.len() as u64 > dst_capacity {
                return MINLZ_ERROR;
            }
            let mut size = block.len();
            // SAFETY: the block is not larger than `dst_capacity`, the number of writable bytes at `dst`. The
            // buffer of this wrapper cannot overlap the buffers of the caller.
            unsafe { ptr::copy_nonoverlapping(block.as_ptr(), dst, size) };

            if let Some(classic) = classic_alternative(level) {
                if size.saturating_mul(CLASSIC_ATTEMPT_RATIO) <= src.len() {
                    if minlz::encode(block, src, classic).is_err() {
                        return MINLZ_ERROR;
                    }
                    if block.len() < size {
                        size = block.len();
                        // SAFETY: this block is smaller than the previous one, which fits into `dst`.
                        unsafe { ptr::copy_nonoverlapping(block.as_ptr(), dst, size) };
                    }
                }
            }

            // SAFETY: the caller guarantees that `out_size` is writable.
            unsafe { *out_size = size as u64 };
            MINLZ_OK
        })
    };
    panic::catch_unwind(AssertUnwindSafe(compress)).unwrap_or(MINLZ_ERROR)
}

/// # Safety
///
/// `src` must be readable for `src_size` bytes and `dst` writable for `dst_size` bytes.
#[no_mangle]
pub unsafe extern "C" fn minlz_decompress(
    src: *const u8,
    src_size: u64,
    dst: *mut u8,
    dst_size: u64,
) -> i32 {
    let decompress = || {
        let (Ok(src_size), Ok(dst_size)) = (usize::try_from(src_size), usize::try_from(dst_size))
        else {
            return MINLZ_ERROR;
        };
        // SAFETY: the caller guarantees `src_size` readable bytes at `src`.
        let src = unsafe { bytes(src, src_size) };

        // The header of a block holds the size of its data. A block of another size is rejected before any memory is
        // allocated for it.
        if minlz::decoded_len(src) != Ok(dst_size) {
            return MINLZ_ERROR;
        }

        with_buffer(&DECOMPRESSED, |data| {
            if minlz::decode(data, src).is_err() || data.len() != dst_size {
                return MINLZ_ERROR;
            }
            // SAFETY: the caller guarantees `dst_size` writable bytes at `dst`, and the buffer of this wrapper
            // cannot overlap them.
            unsafe { ptr::copy_nonoverlapping(data.as_ptr(), dst, dst_size) };
            MINLZ_OK
        })
    };
    panic::catch_unwind(AssertUnwindSafe(decompress)).unwrap_or(MINLZ_ERROR)
}
