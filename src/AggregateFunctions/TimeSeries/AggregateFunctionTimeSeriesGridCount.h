#pragma once

#include <memory>
#include <optional>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

/// The state of `timeSeriesGridCount`: the number of samples at each grid point, allocated by the first non-empty array.
struct AggregateFunctionTimeSeriesGridCountData
{
    VectorWithMemoryTracking<UInt64> counts;
};


/// timeSeriesGridCount(values, histograms): the number of the time series, the rows, with a sample of either kind at each grid
/// point, each grid in the two columns of a vector grid with histograms (see StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS); PromQL's
/// aggregation operator `count`. The result is NULL at a grid point without samples.
class AggregateFunctionTimeSeriesGridCount final
    : public IAggregateFunctionDataHelper<AggregateFunctionTimeSeriesGridCountData, AggregateFunctionTimeSeriesGridCount>
{
public:
    using Data = AggregateFunctionTimeSeriesGridCountData;
    using Base = IAggregateFunctionDataHelper<Data, AggregateFunctionTimeSeriesGridCount>;
    using Counts = VectorWithMemoryTracking<UInt64>;

    static constexpr auto name = "timeSeriesGridCount";
    static constexpr UInt8 FORMAT_VERSION = 1;

    explicit AggregateFunctionTimeSeriesGridCount(const DataTypes & argument_types_)
        : Base(argument_types_, {}, make_intrusive<DataTypeArray>(makeNullable(make_intrusive<DataTypeFloat64>())))
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        Counts & counts = this->data(place).counts;
        addGrid(counts, assert_cast<const ColumnArray &>(*columns[0]), row_num);
        addGrid(counts, assert_cast<const ColumnArray &>(*columns[1]), row_num);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        const Counts & rhs_counts = this->data(rhs).counts;
        if (rhs_counts.empty())
            return;
        Counts & counts = this->data(place).counts;
        setGridSize(counts, rhs_counts.size());
        for (size_t i = 0; i != counts.size(); ++i)
            counts[i] += rhs_counts[i];
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        const Counts & counts = this->data(place).counts;
        writeBinaryLittleEndian(FORMAT_VERSION, buf);
        writeVarUInt(counts.size(), buf);
        for (const UInt64 count : counts)
            writeVarUInt(count, buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        UInt8 format_version = 0;
        readBinaryLittleEndian(format_version, buf);
        if (format_version != FORMAT_VERSION)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize the state of aggregate function {}: expected format version {}, got {}",
                getName(), UInt32{FORMAT_VERSION}, UInt32{format_version});

        Counts & counts = this->data(place).counts;
        size_t grid_size = 0;
        readVarUInt(grid_size, buf);
        /// The grid size is untrusted, so the counts are read one by one: corrupted data ends with an end-of-buffer error instead
        /// of a huge allocation.
        for (size_t i = 0; i != grid_size; ++i)
            readVarUInt(counts.emplace_back(), buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        const Counts & counts = this->data(place).counts;

        auto & to_array = assert_cast<ColumnArray &>(to);
        auto & to_nullable = assert_cast<ColumnNullable &>(to_array.getData());
        auto & to_values = assert_cast<ColumnFloat64 &>(to_nullable.getNestedColumn()).getData();
        auto & to_null_map = to_nullable.getNullMapData();

        const size_t old_size = to_values.size();
        to_values.resize(old_size + counts.size());
        to_null_map.resize(old_size + counts.size());
        for (size_t i = 0; i != counts.size(); ++i)
        {
            to_values[old_size + i] = static_cast<Float64>(counts[i]);
            to_null_map[old_size + i] = (counts[i] == 0);
        }
        to_array.getOffsets().push_back(to_values.size());
    }

private:
    /// Counts the elements of row `row_num` of `grid`, an array of a nullable type, which are not NULL.
    void addGrid(Counts & counts, const ColumnArray & grid, size_t row_num) const
    {
        const size_t begin = grid.getOffsets()[static_cast<ssize_t>(row_num) - 1];
        const size_t size = grid.getOffsets()[row_num] - begin;
        if (size == 0)
            return;
        setGridSize(counts, size);

        const UInt8 * const is_null = assert_cast<const ColumnNullable &>(grid.getData()).getNullMapRawDataOrZeros() + begin;
        UInt64 * const counts_data = counts.data();
        for (size_t i = 0; i != size; ++i)
            counts_data[i] += !is_null[i];
    }

    /// Sets the grid size of `counts` to `grid_size`, or checks that it is `grid_size` already.
    void setGridSize(Counts & counts, size_t grid_size) const
    {
        if (counts.empty())
            counts.resize(grid_size);
        else if (counts.size() != grid_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Aggregate function {} requires all non-empty `values` and `histograms` arrays to have the same size, got {} and {}",
                getName(), counts.size(), grid_size);
    }
};

}
