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

/// Turns the sizes of `count` strings at `offsets + 1`, after `offsets[0]` of zero, into the offsets their ends are at, in
/// place, none past `limit`, so that no string reaches past `limit` bytes, whatever the sizes say. Where the last string
/// would end, or `limit + 1` if past `limit`, goes to `*end`, of pinned memory of the host, once the stream is done:
/// the host sees then whether the sizes went past `limit`. It does not wait for the stream.
__host__ void offsetsFromSizesWithin(uint64_t * offsets, size_t count, uint64_t limit, uint64_t * end, cuda::stream_ref stream);

}
