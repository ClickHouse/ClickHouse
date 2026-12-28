#pragma once

#include <algorithm>
#include <limits>
#include <optional>

#include <base/types.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesConstantArgument.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesQuantileHelpers.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

/// The struct holds the state of `timeSeriesQuantile` for one group: its values and the level they came with.
struct AggregateFunctionTimeSeriesQuantileData
{
    /// The size of the whole state in bytes.
    static constexpr size_t STATE_SIZE = 64;

    /// The first values are kept inside the state, in the bytes that the other members leave free.
    /// The level takes 8 bytes, and the flag takes 8 with its padding.
    static constexpr size_t bytes_in_arena = STATE_SIZE - sizeof(PODArray<Float64>) - 2 * sizeof(Float64);
    using Values = PODArrayWithStackMemory<Float64, bytes_in_arena>;

    /// The values to calculate the quantile of.
    /// NaN values are kept, because Prometheus counts them as the smallest values.
    Values values;

    /// The level to calculate the quantile at.
    /// It is taken from the first row and is the same in every row of the group.
    Float64 level = 0;

    /// False until the first row is added: such a state has no values.
    bool has_level = false;
};

static_assert(sizeof(AggregateFunctionTimeSeriesQuantileData) == AggregateFunctionTimeSeriesQuantileData::STATE_SIZE);

/// The aggregate function `timeSeriesQuantile(value, level)` returns the quantile of the values at the level, counted
/// like the PromQL aggregation `quantile`.
/// The level is an argument and not a parameter, so that `timeSeriesQuantileForEach(values, levels)` can use another
/// level at every point of the time grid.
template <typename ValueType>
class AggregateFunctionTimeSeriesQuantile final : public IAggregateFunctionDataHelper<AggregateFunctionTimeSeriesQuantileData, AggregateFunctionTimeSeriesQuantile<ValueType>>
{
public:
    [[nodiscard]] String getName() const override
    {
        return "timeSeriesQuantile";
    }

    explicit AggregateFunctionTimeSeriesQuantile(const DataTypes & arguments)
        : IAggregateFunctionDataHelper<AggregateFunctionTimeSeriesQuantileData, AggregateFunctionTimeSeriesQuantile<ValueType>>(arguments, {}, make_intrusive<DataTypeFloat64>())
        , level_is_float64(arguments.at(1)->getTypeId() == TypeIndex::Float64)
    {
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, const size_t row_num, Arena *) const override
    {
        auto & state = this->data(place);

        /// PromQL always passes a `Float64` level, so that type is read without a virtual call.
        const Float64 level = likely(level_is_float64)
            ? assert_cast<const ColumnFloat64 &>(*columns[1]).getData()[row_num]
            : columns[1]->getFloat64(row_num);
        captureOrCheckLevel(state, level);

        const auto & value_column = assert_cast<const ColumnVector<ValueType> &>(*columns[0]);
        state.values.push_back(static_cast<Float64>(value_column.getData()[row_num]));
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        const auto & rhs_state = this->data(rhs);
        auto & state = this->data(place);

        /// A state without a level got no rows, so it has no values either.
        if (!rhs_state.has_level)
            return;

        if (!state.has_level)
        {
            state.level = rhs_state.level;
            state.has_level = true;
        }
        else if (!AggregateFunctionTimeseriesConstantArgument::sameValue(state.level, rhs_state.level))
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot merge states of aggregate function {} created with different values of the argument `level`: {} and {}",
                getName(), state.level, rhs_state.level);
        }

        state.values.insert(rhs_state.values.begin(), rhs_state.values.end());
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        const auto & state = this->data(place);

        /// The reader refuses such a state, so it is not written either.
        if (unlikely(state.values.size() > MAX_ARRAY_SIZE))
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Cannot serialize the state of aggregate function {}: too many values {}, the maximum is {}",
                getName(), state.values.size(), MAX_ARRAY_SIZE);

        writeBinaryLittleEndian(FORMAT_VERSION, buf);
        writeBinaryLittleEndian(static_cast<UInt8>(state.has_level), buf);
        writeBinaryLittleEndian(state.level, buf);
        writeBinaryLittleEndian(static_cast<UInt64>(state.values.size()), buf);
        for (const Float64 value : state.values)
            writeBinaryLittleEndian(value, buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        UInt16 format_version = 0;
        readBinaryLittleEndian(format_version, buf);

        if (format_version != FORMAT_VERSION)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize the state of aggregate function {}: expected format version {}, got {}",
                getName(), FORMAT_VERSION, format_version);

        UInt8 has_level = 0;
        readBinaryLittleEndian(has_level, buf);
        if (has_level > 1)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize the state of aggregate function {}: expected 0 or 1 as the level flag, got {}",
                getName(), static_cast<UInt32>(has_level));

        auto & state = this->data(place);
        state.has_level = has_level;
        readBinaryLittleEndian(state.level, buf);

        UInt64 values_size = 0;
        readBinaryLittleEndian(values_size, buf);
        if (unlikely(values_size > MAX_ARRAY_SIZE))
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Cannot deserialize the state of aggregate function {}: too many values {}, the maximum is {}",
                getName(), values_size, MAX_ARRAY_SIZE);

        /// The level comes with the first value, so a state has both or neither.
        if (!has_level && values_size != 0)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize the state of aggregate function {}: {} values without a level",
                getName(), values_size);
        if (has_level && values_size == 0)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize the state of aggregate function {}: a level without values",
                getName());

        /// The count is not trusted: memory grows with the values that are really there.
        state.values.reserve(std::min(values_size, MAX_VALUES_TO_RESERVE));
        for (UInt64 i = 0; i < values_size; ++i)
        {
            Float64 value = 0;
            readBinaryLittleEndian(value, buf);
            state.values.push_back(value);
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto & state = this->data(place);

        /// Without values there is no quantile: the result is NaN.
        const auto quantile = calculateTimeseriesQuantile(state.values, state.level);
        assert_cast<ColumnFloat64 &>(to).getData().push_back(quantile.value_or(std::numeric_limits<Float64>::quiet_NaN()));
    }

private:
    /// Stores the level of the first row and refuses another level in a later row: one quantile has one level.
    void captureOrCheckLevel(AggregateFunctionTimeSeriesQuantileData & state, Float64 level) const
    {
        if (!state.has_level)
        {
            state.level = level;
            state.has_level = true;
            return;
        }

        if (!AggregateFunctionTimeseriesConstantArgument::sameValue(state.level, level))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Aggregate function {} requires the same value of the argument `level` in every row, got {} and {}",
                getName(), state.level, level);
    }

    /// A state with more values is neither written nor read.
    static constexpr UInt64 MAX_ARRAY_SIZE = 1'000'000'000;

    /// The room made for the values of a stored state before they are read.
    static constexpr UInt64 MAX_VALUES_TO_RESERVE = 4096;

    /// The version written before the state. A state with another version is refused.
    static constexpr UInt16 FORMAT_VERSION = 1;

    /// Whether the level argument is `Float64` and not another number type.
    const bool level_is_float64;
};

}
