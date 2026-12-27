#pragma once

#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/InlinedVector.h>

namespace DB
{

/// `InlinedVector` whose allocations go through `AllocatorWithMemoryTracking`, see `VectorWithMemoryTracking`.
template <typename T, size_t N>
using InlinedVectorWithMemoryTracking = InlinedVector<T, N, AllocatorWithMemoryTracking<T>>;

}
