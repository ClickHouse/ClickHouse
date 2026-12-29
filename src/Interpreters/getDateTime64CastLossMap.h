#pragma once

#include <Core/ColumnWithTypeAndName.h>


namespace DB
{

struct InternalCastFunctionCache;

/// Mark non-NULL values with a `DateTime64`, `Time64` or `Decimal` component that the converted value does not convert back to: the
/// destination drops fractional seconds, digits below its scale, the time of day or the date, or saturates a value outside its range.
/// Also mark values with a number or `Decimal` component other than 0 and 1 that a `Bool` destination turns into `true`. With
/// `source_is_unchanged` the cast returned the source itself, so arrays and maps still hold the numbers and are not marked.
/// Also mark values with a `DateTime` component that a date or a time destination does not hold (the time of day
/// or the date).
/// A floating-point destination converts back to the timestamp nearest to it. Follow the cast's structural
/// element mapping, including the active alternative of a `Variant`, and return no column when no check is
/// needed. The mapping is not validated again, so call it after the cast of the same column, which throws on
/// a structure it cannot convert. The exception is a `Variant` alternative that `accurateCastOrNull` cannot
/// convert: the cast leaves its rows NULL, and they may be marked or not. SQL NULLs are never marked. An
/// all-NULL column and a `Variant` alternative without rows are not visited, so their conversion may have
/// been skipped.
ColumnPtr getDateTime64CastLossMap(
    const ColumnWithTypeAndName & source, const DataTypePtr & target_type, InternalCastFunctionCache * cache = nullptr,
    bool source_is_unchanged = false);

}
