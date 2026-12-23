#pragma once

#include <cstddef>
#include <cstring>
#include <memory>
#include <type_traits>

#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnTuple.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <DataTypes/TimeSeries/TimeSeriesDuplicateTimestampRule.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

struct Settings;

/// Aggregate function to store last (latest by timestamp) 2 samples with distinct timestamps
template <typename TimestampType, typename ValueType>
class AggregateFunctionLast2Samples final :
    public IAggregateFunctionHelper<AggregateFunctionLast2Samples<TimestampType, ValueType>>
{
public:
    using Base = IAggregateFunctionHelper<AggregateFunctionLast2Samples<TimestampType, ValueType>>;

    using TimestampColumnType = ColumnVectorOrDecimal<TimestampType>;
    using ValueColumnType = ColumnVectorOrDecimal<ValueType>;

    [[nodiscard]] String getName() const override
    {
        return "timeSeriesLastTwoSamples";
    }

    /// Stores two samples with most recent distinct timestamps
    /// If there are two samples with the same timestamp, the one with the bigger value is stored;
    /// a NaN value is stored only if all values at this timestamp are NaN
    struct Data
    {
        ValueType values[2]{};            /// In common scenario values are Float64, so put them first as they need 8-byte alignment
        TimestampType timestamps[2]{};    /// Timestamps might be stored as DateTime64, DateTime32 or even as 16-bit delta from the base timestamp of the grid
        UInt16 filled = 0;              /// Number of samples stored: 0, 1 or 2

        void add(TimestampType timestamp, ValueType value)
        {
            if (filled == 0)
            {
                timestamps[0] = timestamp;
                values[0] = value;
                filled = 1;
            }
            else if (filled == 1)
            {
                if (timestamp > timestamps[0])
                {
                    /// Move the first sample to the second one
                    timestamps[1] = timestamps[0];
                    values[1] = values[0];
                    /// Set the first sample to the new one
                    timestamps[0] = timestamp;
                    values[0] = value;

                    filled = 2;
                }
                else if (timestamp == timestamps[0])
                {
                    /// Replace the value with the bigger one
                    values[0] = TimeSeriesDuplicateTimestampRule::floatSampleWinner(values[0], value);
                }
                else
                {
                    /// Add new sample as the second one
                    timestamps[1] = timestamp;
                    values[1] = value;

                    filled = 2;
                }
            }
            else
            {
                chassert(filled == 2);
                if (timestamp < timestamps[1])
                {
                    /// Nothing to do if the timestamp is less than the smallest one
                }
                else if (timestamp > timestamps[0])
                {
                    /// Move the first sample to the second one
                    timestamps[1] = timestamps[0];
                    values[1] = values[0];
                    /// Set the first sample to the new one
                    timestamps[0] = timestamp;
                    values[0] = value;
                }
                else if (timestamp == timestamps[0])
                {
                    /// Replace first sample value with the bigger one
                    values[0] = TimeSeriesDuplicateTimestampRule::floatSampleWinner(values[0], value);
                }
                else if (timestamp > timestamps[1])
                {
                    /// Replace the second sample
                    timestamps[1] = timestamp;
                    values[1] = value;
                }
                else if (timestamp == timestamps[1])
                {
                    /// Replace second sample value with the bigger one
                    values[1] = TimeSeriesDuplicateTimestampRule::floatSampleWinner(values[1], value);
                }
            }
        }

        /// Bulk `add`, for the batch bucketing kernel of `AggregateFunctionTimeseriesBase`.
        ALWAYS_INLINE void addMany(const TimestampType * __restrict timestamps_ptr, const ValueType * __restrict values_ptr, size_t count)
        {
            for (size_t i = 0; i < count; ++i)
                add(timestamps_ptr[i], values_ptr[i]);
        }

        void merge(const Data & rhs)
        {
            for (size_t i = 0; i < rhs.filled; ++i)
                add(rhs.timestamps[i], rhs.values[i]);
        }

        void serialize(WriteBuffer & buf) const
        {
            writeBinaryLittleEndian(filled, buf);
            for (size_t i = 0; i < filled; ++i)
                writeBinaryLittleEndian(timestamps[i], buf);
            for (size_t i = 0; i < filled; ++i)
                writeBinaryLittleEndian(values[i], buf);
        }

        void deserialize(ReadBuffer & buf)
        {
            readBinaryLittleEndian(filled, buf);
            if (filled > 2)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize data with more than 2 samples in a bucket");

            for (size_t i = 0; i < filled; ++i)
                readBinaryLittleEndian(timestamps[i], buf);
            for (size_t i = 0; i < filled; ++i)
                readBinaryLittleEndian(values[i], buf);

            if (filled == 2 && timestamps[1] >= timestamps[0])
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Timestamps must be in strictly descending order, but got {} after {}",
                    static_cast<Int64>(timestamps[1]), static_cast<Int64>(timestamps[0]));
        }

        template <typename RangeType>
        void checkTimestampsInRange(const RangeType & range) const
        {
            for (size_t i = 0; i < filled; ++i)
                if (!range.contains(timestamps[i]))
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "Cannot deserialize data: timestamp {} is outside its bucket's range",
                        static_cast<Int64>(timestamps[i]));
        }
    };

    explicit AggregateFunctionLast2Samples(const DataTypes & argument_types_)
        : Base(argument_types_, {}, createResultType(argument_types_))
    {
    }

    static DataTypePtr createResultType(const DataTypes & argument_types_)
    {
        const auto & timestamp_type = argument_types_[0];
        const auto & value_type = argument_types_[1];

        return make_intrusive<DataTypeArray>(
                make_intrusive<DataTypeTuple>(DataTypes{timestamp_type, value_type}));
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    [[nodiscard]] bool hasTrivialDestructor() const override
    {
        return std::is_trivially_destructible_v<Data>;
    }

    [[nodiscard]] size_t alignOfData() const override
    {
        return alignof(Data);
    }

    [[nodiscard]] size_t sizeOfData() const override
    {
        return sizeof(Data);
    }

    void create(AggregateDataPtr __restrict place) const override   /// NOLINT(readability-non-const-parameter)
    {
        new (place) Data{};
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        data(place).~Data();
    }

    static Data & data(AggregateDataPtr __restrict place)   /// NOLINT(readability-non-const-parameter)
    {
        return *reinterpret_cast<Data *>(place);
    }

    static const Data & data(ConstAggregateDataPtr __restrict place)
    {
        return *reinterpret_cast<const Data *>(place);
    }

    void NO_SANITIZE_UNDEFINED ALWAYS_INLINE add(AggregateDataPtr __restrict place, TimestampType timestamp, ValueType value) const
    {
        data(place).add(timestamp, value);
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        const auto & timestamp_column = typeid_cast<const TimestampColumnType &>(*columns[0]);
        const auto & value_column = typeid_cast<const ValueColumnType &>(*columns[1]);
        add(place, timestamp_column.getData()[row_num], value_column.getData()[row_num]);
    }

    void addMany(AggregateDataPtr __restrict place, const TimestampType * __restrict timestamp_ptr, const ValueType * __restrict value_ptr, size_t start, size_t end) const
    {
        for (size_t i = start; i < end; ++i)
            add(place, timestamp_ptr[i], value_ptr[i]);
    }

    void addManyNotNull(AggregateDataPtr __restrict place, const TimestampType * __restrict timestamp_ptr, const ValueType * __restrict value_ptr, const UInt8 * __restrict null_map, size_t start, size_t end) const
    {
        for (size_t i = start; i < end; ++i)
            if (!null_map[i])
                add(place, timestamp_ptr[i], value_ptr[i]);
    }

    void addManyConditional(AggregateDataPtr __restrict place, const TimestampType * __restrict timestamp_ptr, const ValueType * __restrict value_ptr, const UInt8 * __restrict condition_map, size_t start, size_t end) const
    {
        for (size_t i = start; i < end; ++i)
            if (condition_map[i])
                add(place, timestamp_ptr[i], value_ptr[i]);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena *,
        ssize_t if_argument_pos) const override
    {
        const auto & timestamp_column = typeid_cast<const TimestampColumnType &>(*columns[0]);
        const auto & value_column = typeid_cast<const ValueColumnType &>(*columns[1]);
        if (if_argument_pos >= 0)
        {
            const auto & flags = typeid_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            addManyConditional(place, timestamp_column.getData().data(), value_column.getData().data(), flags.data(), row_begin, row_end);
        }
        else
        {
            addMany(place, timestamp_column.getData().data(), value_column.getData().data(), row_begin, row_end);
        }
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *,
        ssize_t if_argument_pos)
        const override
    {
        const auto & timestamp_column = typeid_cast<const TimestampColumnType &>(*columns[0]);
        const auto & value_column = typeid_cast<const ValueColumnType &>(*columns[1]);
        if (if_argument_pos >= 0)
        {
            /// Merge the 2 sets of flags (null and if) into a single one. This allows us to use parallelizable sums when available
            const auto * if_flags = typeid_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();
            const size_t span = row_end - row_begin;
            auto final_flags = std::make_unique_for_overwrite<UInt8[]>(span);
            for (size_t i = row_begin; i < row_end; ++i)
                final_flags[i - row_begin] = (!null_map[i]) & !!if_flags[i];

            addManyConditional(
                place, timestamp_column.getData().data() + row_begin, value_column.getData().data() + row_begin, final_flags.get(), 0, span);
        }
        else
        {
            addManyNotNull(place, timestamp_column.getData().data(), value_column.getData().data(), null_map, row_begin, row_end);
        }
    }

    void addManyDefaults(
        AggregateDataPtr __restrict /*place*/,
        const IColumn ** /*columns*/,
        size_t /*length*/,
        Arena * /*arena*/) const override
    {
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        data(place).merge(data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        writeBinaryLittleEndian(FORMAT_VERSION, buf);
        data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        UInt16 format_version = 0;
        readBinaryLittleEndian(format_version, buf);

        if (format_version != FORMAT_VERSION)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize data with different format version, expected {}, got {}",
                FORMAT_VERSION, format_version);

        data(place).deserialize(buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        ColumnArray & array_to = typeid_cast<ColumnArray &>(to);
        ColumnArray::Offsets & offsets_to = array_to.getOffsets();

        ColumnTuple & tuple = typeid_cast<ColumnTuple &>(array_to.getData());

        if (tuple.tupleSize() != 2)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected tuple size 2, got {}",
                tuple.tupleSize());

        TimestampColumnType & timestamps_to = typeid_cast<TimestampColumnType &>(tuple.getColumn(0));
        ValueColumnType & values_to = typeid_cast<ValueColumnType &>(tuple.getColumn(1));

        const Data & data = this->data(place);

        offsets_to.push_back(offsets_to.back() + data.filled);

        if (!data.filled)
            return;

        for (size_t i = 0; i < data.filled; ++i)
        {
            timestamps_to.insert(data.timestamps[i]);
            values_to.insert(data.values[i]);
        }
    }

private:
    static constexpr UInt16 FORMAT_VERSION = 1;
};

}
