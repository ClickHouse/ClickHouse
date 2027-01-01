#pragma once

#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/IDataType.h>
#include <Functions/IFunction.h>


namespace DB
{

/// Whether `LIKE` matches the elements of values of this type instead of their text as a whole.
inline bool isLikeMatchedByElements(const IDataType & type)
{
    return isArray(type) || isTuple(type) || isMap(type) || isObject(type);
}

/// Runs `function`, which is one of `like`, `ilike`, `notLike`, `notILike`, on the elements of its first argument, whose type
/// satisfies `isLikeMatchedByElements`. A row has a match if any of its elements has; `negate` tells that `function` returns 0
/// for a match. Nested values are searched down to the leaves. A NULL element does not match.
ColumnPtr executeLikeOverElements(FunctionPtr function, bool negate, ColumnsWithTypeAndName arguments, size_t input_rows_count);

}
