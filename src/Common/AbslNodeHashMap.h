#pragma once

#include <Common/AbslAllocator.h>

#include <absl/container/node_hash_map.h>

namespace DB
{

template <typename K, typename V, typename Hash = absl::DefaultHashContainerHash<K>, typename Eq = absl::DefaultHashContainerEq<K>>
using AbslNodeHashMap = absl::node_hash_map<K, V, Hash, Eq, AbslAllocator<std::pair<const K, V>>>;

}
