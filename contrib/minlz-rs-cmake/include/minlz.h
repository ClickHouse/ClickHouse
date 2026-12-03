#pragma once

#include <cstdint>

/// C functions over the `minlz` Rust crate (https://github.com/minio/minlz-rs), used by the ClickHouse `MinLZ`
/// compression codec. They work on single MinLZ blocks, which hold at most 8 MiB of data.
///
/// All functions are thread-safe. They never unwind: a panic of the Rust code is reported as `MINLZ_ERROR`.
extern "C"
{

enum MinLZStatus : int32_t
{
    MINLZ_OK = 0,
    /// Compression: an unknown level, more than 8 MiB of data, or a destination that is too small.
    /// Decompression: a block that is corrupted, or that holds another number of bytes than expected.
    MINLZ_ERROR = -1,
};

/// The largest size of a block that holds `src_size` bytes of data, or 0 if a block cannot hold that much.
uint64_t minlz_max_compressed_size(uint64_t src_size);

/// Compresses `src_size` bytes at `src` into one block at `dst`, which has room for `dst_capacity` bytes, and writes
/// the size of the block to `*out_size`. Data that cannot be compressed is stored as it is, so with a `dst_capacity` of
/// `minlz_max_compressed_size(src_size)` the block always fits.
///
/// `level` is the level of the MinLZ libraries: -1 (SuperFast), 1 (Fastest), 2 (Balanced), 3 (Smallest), and the
/// levels that write SIMD blocks: 4 (SuperFast), 5 (Fastest), 6 (Balanced), 7 (Smallest), or 260 to 262 for
/// levels 4 to 6 with delta literals.
///
/// Unlike the MinLZ libraries, levels 4 to 7 do not always write a SIMD block. Data that these levels make at least
/// 16 times smaller is mostly long runs, which a classic block describes in fewer bytes and which is decoded from it
/// several times faster. Such data is also compressed as a classic block (with level -1, 1, 2 and 2 for levels 4, 5,
/// 6 and 7), and the smaller block of the two is written.
int32_t minlz_compress(
    int32_t level,
    const uint8_t * src,
    uint64_t src_size,
    uint8_t * dst,
    uint64_t dst_capacity,
    uint64_t * out_size);

/// Decompresses the block of `src_size` bytes at `src`, which must hold exactly `dst_size` bytes of data, to `dst`.
/// The block can be of any level. Nothing is read or written outside of the two buffers, whatever the block holds.
int32_t minlz_decompress(const uint8_t * src, uint64_t src_size, uint8_t * dst, uint64_t dst_size);

}
