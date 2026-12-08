#include <Functions/FunctionDateOrDateTimeAddInterval.h>

#include <Common/NaNUtils.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Core/AccurateComparison.h>
#include <Functions/castTypeToEither.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_COLUMN;
}

namespace
{

template <typename Value>
Int64 intervalDeltaToInt64(Value value)
{
    if constexpr (is_floating_point<Value>)
        if (isNaN(value))
            throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");

    Int64 result = 0;
    if (accurate::convertNumeric<Value, Int64, false>(value, result))
        return result;
    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
}

/// For a type of the interval that is narrower than `Delta`: `Delta` represents all its values.
template <typename ColumnType, typename Delta>
const Delta * widenIntervalDeltas(const IColumn & column, size_t offset, size_t count, Delta * buffer)
{
    const auto & data = assert_cast<const ColumnType &>(column).getData();
    for (size_t i = 0; i < count; ++i)
        buffer[i] = static_cast<Delta>(data[offset + i]);
    return buffer;
}

/// For the floating point types: the conversion is checked.
template <typename ColumnType>
const Int64 * convertIntervalDeltasChecked(const IColumn & column, size_t offset, size_t count, Int64 * buffer)
{
    const auto & data = assert_cast<const ColumnType &>(column).getData();
    for (size_t i = 0; i < count; ++i)
        buffer[i] = intervalDeltaToInt64(data[offset + i]);
    return buffer;
}

/// `UInt64` is the type of `number`, so it is frequent in expressions like `toDate('2020-01-01') + number`.
/// The values that fit into `Int64` have the same representation in both types, so they are checked and not copied.
const Int64 * checkIntervalDeltasOfUInt64(const IColumn & column, size_t offset, size_t count, Int64 *)
{
    const UInt64 * data = assert_cast<const ColumnUInt64 &>(column).getData().data() + offset;

    UInt64 bits_of_all_values = 0;
    for (size_t i = 0; i < count; ++i)
        bits_of_all_values |= data[i];

    if (bits_of_all_values > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
        throwIntervalDoesNotFitIntoInt64();

    return reinterpret_cast<const Int64 *>(data);
}

[[noreturn]] void throwIllegalIntervalColumn(const IColumn & column)
{
    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of the interval argument, it must be a number", column.getName());
}

}

void throwIntervalDoesNotFitIntoInt64()
{
    throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow");
}

Int64 getConstantIntervalDelta(const IColumn & column)
{
    Int64 delta = 0;
    const bool is_native_number = castTypeToEither<
        ColumnUInt8, ColumnUInt16, ColumnUInt32, ColumnUInt64,
        ColumnInt8, ColumnInt16, ColumnInt32, ColumnInt64,
        ColumnFloat32, ColumnFloat64>(
        &column, [&](const auto & typed_column) { delta = intervalDeltaToInt64(typed_column.getData()[0]); return true; });

    if (!is_native_number)
        throwIllegalIntervalColumn(column);
    return delta;
}

template <typename Delta>
IntervalDeltas<Delta>::IntervalDeltas(const IColumn & column_)
    : column(column_)
{
    if (const auto * column_of_deltas = typeid_cast<const ColumnVector<Delta> *>(&column))
    {
        column_data = column_of_deltas->getData().data();
        return;
    }

    auto widen = [&](const auto & typed_column)
    {
        get_chunk = &widenIntervalDeltas<std::decay_t<decltype(typed_column)>, Delta>;
        return true;
    };

    if constexpr (std::is_same_v<Delta, Int32>)
    {
        /// The unsigned types that are narrower than `Int32` have `IntervalDeltas` of their own, see `withIntervalDeltas`.
        if (castTypeToEither<ColumnInt8, ColumnInt16>(&column, widen))
            return;
    }
    else if constexpr (std::is_same_v<Delta, Int64>)
    {
        if (typeid_cast<const ColumnUInt64 *>(&column))
        {
            get_chunk = &checkIntervalDeltasOfUInt64;
            return;
        }

        if (castTypeToEither<ColumnUInt8, ColumnUInt16, ColumnUInt32, ColumnInt8, ColumnInt16, ColumnInt32>(&column, widen))
            return;

        const bool is_floating_point = castTypeToEither<ColumnFloat32, ColumnFloat64>(&column, [&](const auto & typed_column)
        {
            get_chunk = &convertIntervalDeltasChecked<std::decay_t<decltype(typed_column)>>;
            return true;
        });

        if (is_floating_point)
            return;
    }

    throwIllegalIntervalColumn(column);
}

template <typename Delta>
typename IntervalDeltas<Delta>::Chunk IntervalDeltas<Delta>::get(size_t offset, size_t max_count)
{
    if (column_data)
        return {column_data + offset, max_count};

    const size_t count = std::min(max_count, chunk_size);
    return {get_chunk(column, offset, count, buffer), count};
}

template class IntervalDeltas<UInt8>;
template class IntervalDeltas<UInt16>;
template class IntervalDeltas<UInt32>;
template class IntervalDeltas<UInt64>;
template class IntervalDeltas<Int32>;
template class IntervalDeltas<Int64>;

}
