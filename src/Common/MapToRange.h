#pragma once

#include <base/types.h>

#include <cstddef>

namespace DB
{

/// Map each 32-bit hash to `[0, range_size)` (`Id` is `UInt64`, or `UInt16` when `range_size <= 65536`).
template <typename Id>
void mapToRange(const UInt32 * hashes, size_t n, UInt32 range_size, Id * result);

}
