#pragma once

#include <Common/AbslAllocator.h>

#include <absl/container/flat_hash_set.h>

namespace DB
{

template <typename T, typename Hash = absl::DefaultHashContainerHash<T>, typename Eq = absl::DefaultHashContainerEq<T>>
using AbslFlatHashSet = absl::flat_hash_set<T, Hash, Eq, AbslAllocator<T>>;

}
