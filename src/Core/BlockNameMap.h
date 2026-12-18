#pragma once

#include <string_view>

#include <absl/container/flat_hash_map.h>

namespace DB
{

class Block;

/// The positions of the columns by their names. The names are not owned by the map.
using BlockNameMap = absl::flat_hash_map<std::string_view, size_t>;

BlockNameMap getNamesToIndexesMap(const Block & block);

}
