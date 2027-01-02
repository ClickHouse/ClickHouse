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

/// Runs `function` (`like`, `ilike`, `notLike` or `notILike`) on the leaves of its first argument. A row matches if any leaf does,
/// and NULL does not match. `negate` tells that `function` returns 0 for a match.
ColumnPtr executeLikeOverElements(FunctionPtr function, bool negate, ColumnsWithTypeAndName arguments, size_t input_rows_count);

}
