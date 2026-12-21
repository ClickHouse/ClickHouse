#pragma once

#include <Common/AllocatorWithMemoryTracking.h>

#include <absl/container/inlined_vector.h>

namespace DB
{

/// A vector that keeps its first `N` elements inline and allocates only when it grows beyond them.
/// The allocations go through `AllocatorWithMemoryTracking`, see `VectorWithMemoryTracking`.
template <typename T, size_t N>
using InlinedVectorWithMemoryTracking = absl::InlinedVector<T, N, AllocatorWithMemoryTracking<T>>;

}
