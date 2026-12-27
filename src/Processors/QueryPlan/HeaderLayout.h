#pragma once

#include <string_view>

namespace DB
{

class Block;

/// Throws unless `actual` has the layout of `expected`: the same number of columns, and at each position the same
/// name and type. A column can differ in representation, for example a constant in place of a full column.
void checkHeaderLayout(const Block & actual, const Block & expected, std::string_view description);

}
