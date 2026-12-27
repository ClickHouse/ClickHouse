#pragma once

#include <string_view>

#include <Common/AbslFlatHashMap.h>

namespace DB
{

class Block;

/// The positions of the columns by their names. The names are not owned by the map.
using BlockNameMap = AbslFlatHashMap<std::string_view, size_t>;

BlockNameMap getNamesToIndexesMap(const Block & block);

}
