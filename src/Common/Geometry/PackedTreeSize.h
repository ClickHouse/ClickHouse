#pragma once

#include <base/types.h>

namespace DB::Geo
{

/// The number of the nodes of all levels of a tree that is packed bottom-up: `count` nodes of the lowest level,
/// and every next level has one node for `fanout` nodes of the previous one, up to the level of one node.
///
/// It is the memory that such a tree takes before it is built. `count + count / (fanout - 1)` is less than that
/// by the nodes that the levels round up to, and an array that has the memory for a few elements less
/// is copied as a whole to a new memory when the last of them are added: the arrays of the tree
/// of a geometry of tens of millions of points are gigabytes.
inline size_t packedTreeNodeCount(size_t count, size_t fanout)
{
    size_t total = count;
    while (count > 1)
    {
        count = (count + fanout - 1) / fanout;
        total += count;
    }
    return total;
}

}
