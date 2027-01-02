#pragma once

#include <Interpreters/HashJoin/gatherJoinOutputColumns.h>

namespace DB
{

class ColumnLowCardinality;

/// Appends to `dst` the row of each ref word of `words`, the default row for a zero word.
void gatherLowCardinalityRows(ColumnLowCardinality & dst, const GatherNode & node, const UInt64 * words, size_t count);

/// Appends to `dst` the rows of `ranges`.
void gatherLowCardinalityRanges(ColumnLowCardinality & dst, const GatherNode & node, const GatherRanges & ranges, size_t total_rows);

}
