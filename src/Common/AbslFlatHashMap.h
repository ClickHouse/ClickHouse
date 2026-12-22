#pragma once

#include <Common/AbslAllocator.h>

#include <absl/container/flat_hash_map.h>

namespace DB
{

template <typename K, typename V, typename Hash = absl::DefaultHashContainerHash<K>, typename Eq = absl::DefaultHashContainerEq<K>>
using AbslFlatHashMap = absl::flat_hash_map<K, V, Hash, Eq, AbslAllocator<std::pair<const K, V>>>;

}
