#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKAvg.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/RadixSort.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/DecimalFunctions.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveMissBatch.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>

namespace DB
{

bool AdaptiveTopKAvg::supports(TypeIndex type)
{
    const WhichDataType which(type);
    return which.isNativeInteger() || which.isFloat() || which.isDecimal32() || which.isDecimal64()
        || which.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64() || which.isInterval();
}

void AdaptiveTopKAvg::addBlock(TypeIndex type, const IColumn & column, size_t begin, size_t end)
{
    rows += end - begin;

    /// Narrow integers fit a 64-bit numerator for at least 2^32 - 1 rows. The 64-bit decimals and times
    /// have a 128-bit numerator. Only a 64-bit integer or `Float64` needs the actual range of the block.
    const WhichDataType which(type);
    if (!which.isInt64() && !which.isUInt64() && !which.isInterval() && !which.isFloat64())
        return;

    Field low;
    Field high;
    const auto full = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    removeNullable(full)->getExtremes(low, high, begin, end);
    if (which.isFloat64())
    {
        /// Leaves room for the rounding of up to 2^50 additions. A NaN can only make its group a NaN.
        constexpr Float64 safe_value = std::numeric_limits<Float64>::max() / (2 * max_rows_for_rounding);
        if (std::max(std::abs(low.safeGet<Float64>()), std::abs(high.safeGet<Float64>())) > safe_value)
            max_rows = 0;
        return;
    }

    const UInt64 magnitude = which.isUInt64()
        ? high.safeGet<UInt64>()
        : std::max(adaptiveSumMagnitude(low.safeGet<Int64>()), adaptiveSumMagnitude(high.safeGet<Int64>()));
    const UInt64 limit = which.isUInt64() ? std::numeric_limits<UInt64>::max() : std::numeric_limits<Int64>::max();
    if (magnitude)
        max_rows = std::min(max_rows, limit / magnitude);
}

void AdaptiveTopKAvg::merge(const AdaptiveTopKAvg & other)
{
    rows += other.rows;
    max_rows = std::min(max_rows, other.max_rows);
}

std::optional<UInt64> AdaptiveTopKAvg::roundingAllowance(TypeIndex type) const
{
    const WhichDataType which(type);
    const bool narrow_32 = which.isInt32() || which.isUInt32() || which.isDateTime() || which.isDate32() || which.isTime();
    const bool narrow_16 = which.isInt16() || which.isUInt16() || which.isDate();
    if (rows > max_rows || (narrow_32 && rows >= (1ULL << 32)) || (narrow_16 && rows >= (1ULL << 48)))
        return std::nullopt;

    /// Dates, times and intervals round monotonically to the nearest tick.
    if (which.isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64() || which.isInterval())
        return 0;

    /// Converting the numerator to `Float64`, rescaling a decimal and dividing by the count can
    /// each round once, for both the partial and final averages. Sixteen rank steps cover these
    /// roundings even across a power of two, where the spacing of adjacent values doubles.
    constexpr UInt64 division_allowance = 16;

    /// Floating-point addition is monotone. Replacing every partial average by the best one bounds
    /// the result even with cancellation. For n <= 2^50 additions the relative error of that sum is
    /// at most n * 2^-53 / (1 - n * 2^-53). Eight rank steps per addition cover this error across a
    /// power of two. Subnormal sums are exact.
    return division_allowance + (which.isFloat() ? 8 * rows : 0);
}

/// With `NULLS LAST`, NaN follows every number but precedes NULL (key zero).
/// The two representations of zero compare equal.
UInt64 AdaptiveTopKAvg::rankKey(Float64 value, bool inverted)
{
    const UInt64 key = RadixSortFloatTransform<UInt64>::forward(std::bit_cast<UInt64>(value == 0 ? 0.0 : value));
    return std::isnan(value) ? 1 : (inverted ? ~key : key);
}

void AdaptiveTopKAvg::fillResultKeys(const IColumn & values, size_t size, UInt64 * keys, bool inverted)
{
    const auto & data = assert_cast<const ColumnFloat64 &>(values).getData();
    for (size_t i = 0; i < size; ++i)
        keys[i] = rankKey(data[i], inverted);
}

void AdaptiveTopKAvg::addToBins(
    TypeIndex type, const IColumn & column, const AdaptiveMissBatch & misses, AdaptiveTopKBins & bins, bool inverted)
{
    const auto full = column.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    const auto * nullable = typeid_cast<const ColumnNullable *>(full.get());
    const auto * null_map = nullable ? nullable->tryGetNullMapColumn() : nullptr;
    chassert(!misses.hasMultiplicities());
    const auto & rows = misses.getSourceRows();
    const auto & hashes = misses.getHashes();
    const bool supported = callOnBasicType<void, true, true, true, false>(type, [&](auto types)
    {
        using T = typename decltype(types)::RightType;
        if constexpr (sizeof(T) <= sizeof(UInt64))
        {
            const auto & values = assert_cast<const ColumnVectorOrDecimal<T> &>(nullable ? nullable->getNestedColumn() : *full);
            const auto value = [&](size_t row) -> Float64
            {
                if constexpr (is_decimal<T>)
                    return DecimalUtils::convertTo<Float64>(values.getData()[row], values.getScale());
                else
                    return static_cast<Float64>(values.getData()[row]);
            };
            for (size_t i = 0; i < rows.size(); ++i)
                if (!null_map || !null_map->getData()[rows[i]])
                    bins.addExtreme(hashes[i], rankKey(value(rows[i]), inverted));
            return true;
        }
        return false;
    });
    chassert(supported);
}

}
