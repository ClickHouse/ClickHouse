#pragma once

#include <Core/SortDescription.h>
#include <Core/Types.h>

namespace DB
{

/// The rows of every key that the consumer of a `RecentKeysFilter` keeps: the first `rows` rows in the order of
/// arrival, or in the sort order `order` when it is not empty.
struct RecentKeysFilterWindow
{
    UInt64 rows = 1;
    SortDescription order = {};
};

}
