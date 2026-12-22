#pragma once

#include <Core/ColumnsWithTypeAndName.h>
#include <base/types.h>

namespace DB
{

struct BM25Params
{
    Float64 k1 = 1.2;
    Float64 b = 0.75;
};

/// Validates the arguments of `bm25([k1[, b]])` (constant numbers, `k1 >= 0`, `0 <= b <= 1`)
/// and returns the parameters with the defaults filled in. Shared by the function's type
/// resolution and by the query planner rewrite that replaces the function.
BM25Params parseBM25FunctionArguments(const ColumnsWithTypeAndName & arguments);

}
