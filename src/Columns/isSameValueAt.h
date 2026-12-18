#pragma once

#include <Columns/IColumn.h>

namespace DB
{

/** Whether row `n` of `lhs` and row `m` of `rhs` have the same value. The columns must be of the same type.
  *
  * The values are compared by the bytes of `IColumn::serializeValueIntoArena`, not as `Field`: a `Field` loses the type of a
  * `Dynamic` or `Variant` value, e.g. `CAST(toDateTime(0), 'Dynamic')` and `CAST(toUInt32(0), 'Dynamic')` are both `UInt64(0)`,
  * and `Field::operator==` finds `0.` and `-0.` equal, and also NaNs with different payloads. The bytes identify the value,
  * because the value can be deserialized from them. One value can have different bytes, e.g. a `JSON` object, so the result can
  * be false for the same value, but it is never true for different values.
  */
bool isSameValueAt(const IColumn & lhs, size_t n, const IColumn & rhs, size_t m);

}
