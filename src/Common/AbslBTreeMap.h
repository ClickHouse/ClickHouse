#pragma once

#include <Common/AbslAllocator.h>

#include <absl/container/btree_map.h>

namespace DB
{

template <typename K, typename V, typename Compare = std::less<K>>
using AbslBTreeMap = absl::btree_map<K, V, Compare, AbslAllocator<std::pair<const K, V>>>;

}
