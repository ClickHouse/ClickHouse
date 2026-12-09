#pragma once

/// Before CCCL, which forward-declares `std::get` for these without libc++'s `abi_tag` - see contrib/cccl-cmake.
#include <array>
#include <tuple>
#include <utility>

#include <cuda/stream_ref>

#include <cstddef>
#include <cstdint>

namespace DB::GPU
{

/// Moves `count` offsets back by `minus`; `from` and `to` may be the same.
__host__ void subtractFromOffsets(const uint64_t * from, size_t count, uint64_t minus, uint64_t * to, cuda::stream_ref stream);

/// Turns the sizes of `count` strings at `offsets + 1`, after `offsets[0]` of zero, into the offsets their ends are at, in
/// place, none past `limit`, so that no string reaches past `limit` bytes, whatever the sizes say. Where the last string
/// would end, or `limit + 1` if past `limit`, goes to `*end`, of pinned memory of the host, once the stream is done:
/// the host sees then whether the sizes went past `limit`. It does not wait for the stream.
__host__ void offsetsFromSizesWithin(uint64_t * offsets, size_t count, uint64_t limit, uint64_t * end, cuda::stream_ref stream);

struct CoveredRows
{
    size_t rows = 0;
    uint64_t bytes = 0;
};

/// How many of the rows that `offsets` (`num_rows + 1` of them, from 0) delimit end within `chars_bytes`, and where
/// the last of them ends. Waits for the stream.
__host__ CoveredRows rowsCoveredBy(const uint64_t * offsets, size_t num_rows, uint64_t chars_bytes, cuda::stream_ref stream);

}
