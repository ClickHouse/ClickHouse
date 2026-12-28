#pragma once

#include <Columns/IColumn_fwd.h>

namespace DB
{

/// What the query paid for a newly admitted column, including its subcolumns.
size_t chargedBytesOfColumn(const IColumn & column);

/// Called under `ServerOwnedMemoryScope` by the unique cache owner. A reader can still
/// hold the column after eviction, so defer the last release until it has finished.
void releaseCachedColumn(ColumnPtr & column);

/// Call outside the cache lock, e.g. after publishing a batch.
void releaseUnusedCachedColumns();

}
