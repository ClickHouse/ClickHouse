#pragma once

#include <bit>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypeTuple.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnTuple.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

/// Aggregate function sorting pairs (timestamp, values) by timestamp.
/// If there are pairs with the same timestamp then the function keeps only a pair with the biggest value,
/// where a NaN value loses to any number and the stale marker to any quiet NaN
/// (see `TimeSeriesDuplicateTimestampRule::floatSampleWinner`).
/// Samples can be passed in three ways: as two scalar arguments (timestamp, value),
/// as two arrays (Array(timestamp), Array(value)), or as a single array of pairs Array(Tuple(timestamp, value)).
template <typename TimestampType, typename ValueType>
class AggregateFunctionTimeSeriesGroupArray final :
    public IAggregateFunctionHelper<AggregateFunctionTimeSeriesGroupArray<TimestampType, ValueType>>
{
public:
    using Base = IAggregateFunctionHelper<AggregateFunctionTimeSeriesGroupArray<TimestampType, ValueType>>;

    using TimestampColumnType = ColumnVectorOrDecimal<TimestampType>;
    using ValueColumnType = ColumnVectorOrDecimal<ValueType>;

    [[nodiscard]] String getName() const override
    {
        return "timeSeriesGroupArray";
    }

    /// The state keeps all the samples. It sorts them by timestamp and keeps one sample per timestamp.
    using Samples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType>;
    using Sample = typename Samples::Sample;
    using Data = Samples;

    explicit AggregateFunctionTimeSeriesGroupArray(const DataTypes & argument_types_)
        : Base(argument_types_, {}, createResultType(argument_types_))
        , array_of_pairs_argument(argument_types_.size() == 1)
        , array_arguments(!array_of_pairs_argument && (argument_types_[1]->getTypeId() == TypeIndex::Array))
    {
    }

    static DataTypePtr createResultType(const DataTypes & argument_types_)
    {
        if (argument_types_.size() == 1)
        {
            /// This function can be called with `SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp_type, value_type)))`
            /// as its only argument, in this case it should return `Array(Tuple(timestamp_type, value_type))`.
            const auto & array_type = typeid_cast<const DataTypeArray &>(*argument_types_[0]);
            const auto & tuple_type = typeid_cast<const DataTypeTuple &>(*array_type.getNestedType());
            if (tuple_type.hasExplicitNames())
                return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(tuple_type.getElements(), tuple_type.getElementNames()));
            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(tuple_type.getElements()));
        }

        const bool arrays_passed = (argument_types_[1]->getTypeId() == TypeIndex::Array);
        const auto & timestamp_type = arrays_passed ? typeid_cast<const DataTypeArray *>(argument_types_[0].get())->getNestedType() : argument_types_[0];
        const auto & value_type = arrays_passed ? typeid_cast<const DataTypeArray *>(argument_types_[1].get())->getNestedType() : argument_types_[1];
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{timestamp_type, value_type}));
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
        std::destroy_at(&data(place));
    }

    static Data & data(AggregateDataPtr __restrict place)   /// NOLINT(readability-non-const-parameter)
    {
        return *reinterpret_cast<Data *>(place);
    }

    static const Data & data(ConstAggregateDataPtr __restrict place)
    {
        return *reinterpret_cast<const Data *>(place);
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        if (array_of_pairs_argument || array_arguments)
        {
            addBatchSinglePlace(row_num, row_num + 1, place, columns, arena, -1);
        }
        else
        {
            const auto & timestamp_column = typeid_cast<const TimestampColumnType &>(*columns[0]);
            const auto & value_column = typeid_cast<const ValueColumnType &>(*columns[1]);
            data(place).add(timestamp_column.getData()[row_num], value_column.getData()[row_num]);
        }
    }

    /// Rows usually come in runs of one series (tables are sorted by series, timestamp): each run of equal `places[i]` is added at once.
    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if (array_of_pairs_argument || array_arguments)
        {
            Base::addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            return;
        }

        const UInt8 * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = typeid_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();

        const TimestampType * timestamp_data = typeid_cast<const TimestampColumnType &>(*columns[0]).getData().data();
        const ValueType * value_data = typeid_cast<const ValueColumnType &>(*columns[1]).getData().data();

        size_t i = row_begin;
        while (i < row_end)
        {
            AggregateDataPtr place = places[i];
            size_t run_end = i + 1;
            while (run_end < row_end && places[run_end] == place)
                ++run_end;

            if (place)
            {
                Samples & samples = data(place + place_offset);
                if (flags)
                {
                    for (size_t j = i; j != run_end; ++j)
                    {
                        if (flags[j])
                            samples.add(timestamp_data[j], value_data[j]);
                    }
                }
                else if (run_end == i + 1)
                {
                    samples.add(timestamp_data[i], value_data[i]);
                }
                else
                {
                    samples.addManyInGrowingChunks(timestamp_data + i, value_data + i, run_end - i);
                }
            }

            i = run_end;
        }
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if (array_of_pairs_argument || array_arguments)
            Base::addBatchWithNonNullPlaces(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        else
            addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * /*arena*/,
        ssize_t if_argument_pos) const override
    {
        const UInt8 * include_flags_data = nullptr;
        if (if_argument_pos >= 0)
        {
            const auto & flags = typeid_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            if (row_end > flags.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "row_end {} is greater than flags column size {}", row_end, flags.size());

            include_flags_data = flags.data();
        }

        addBatchSinglePlaceWithFlags<true>(row_begin, row_end, place, columns, include_flags_data);
    }

    /// `flag_value_to_include` parameter determines which rows are included into result.
    /// E.g. if we pass null_map as flags_data and then we want to include rows where null flag is false
    /// or we can pass boolean condition column and include rows where the flag is true
    template <bool flag_value_to_include>
    void addBatchSinglePlaceWithFlags(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * flags_data) const
    {
        Samples & samples = data(place);

        if (!array_of_pairs_argument && !array_arguments)
        {
            /// Each row holds a single sample.
            const TimestampType * timestamp_data = typeid_cast<const TimestampColumnType &>(*columns[0]).getData().data();
            const ValueType * value_data = typeid_cast<const ValueColumnType &>(*columns[1]).getData().data();

            if (!flags_data)
            {
                samples.addMany(timestamp_data + row_begin, value_data + row_begin, row_end - row_begin);
                return;
            }

            for (size_t i = row_begin; i < row_end; ++i)
            {
                if ((flags_data[i] != 0) == flag_value_to_include)
                    samples.add(timestamp_data[i], value_data[i]);
            }
            return;
        }

        /// Each row holds a whole series.
        const ColumnArray::Offset * timestamp_offsets = nullptr;
        const ColumnArray::Offset * value_offsets = nullptr;
        const TimestampType * timestamp_data = nullptr;
        const ValueType * value_data = nullptr;

        if (array_of_pairs_argument)
        {
            const auto & array_column = typeid_cast<const ColumnArray &>(*columns[0]);
            const auto & tuple_column = typeid_cast<const ColumnTuple &>(array_column.getData());

            /// The timestamps and the values are stored in the same array, so they share the offsets.
            timestamp_offsets = array_column.getOffsets().data();
            value_offsets = timestamp_offsets;
            timestamp_data = typeid_cast<const TimestampColumnType &>(tuple_column.getColumn(0)).getData().data();
            value_data = typeid_cast<const ValueColumnType &>(tuple_column.getColumn(1)).getData().data();
        }
        else
        {
            const auto & timestamp_array_column = typeid_cast<const ColumnArray &>(*columns[0]);
            const auto & value_array_column = typeid_cast<const ColumnArray &>(*columns[1]);

            timestamp_offsets = timestamp_array_column.getOffsets().data();
            value_offsets = value_array_column.getOffsets().data();
            timestamp_data = typeid_cast<const TimestampColumnType &>(timestamp_array_column.getData()).getData().data();
            value_data = typeid_cast<const ValueColumnType &>(value_array_column.getData()).getData().data();
        }

        size_t previous_timestamp_offset = (row_begin == 0 ? 0 : timestamp_offsets[static_cast<ssize_t>(row_begin) - 1]);
        size_t previous_value_offset = (row_begin == 0 ? 0 : value_offsets[static_cast<ssize_t>(row_begin) - 1]);

        for (size_t i = row_begin; i < row_end; ++i)
        {
            /// A flag is per row, and each row holds a whole series
            if (!flags_data || (flags_data[i] != 0) == flag_value_to_include)
            {
                const size_t timestamp_array_size = timestamp_offsets[i] - previous_timestamp_offset;
                const size_t value_array_size = value_offsets[i] - previous_value_offset;

                /// Check that timestamp and value arrays have the same size for the selected rows
                if (timestamp_array_size != value_array_size)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Timestamp and value arrays have different sizes at row {} : {} and {}",
                        i, timestamp_array_size, value_array_size);

                samples.addMany(timestamp_data + previous_timestamp_offset, value_data + previous_value_offset, timestamp_array_size);
            }

            previous_timestamp_offset = timestamp_offsets[i];
            previous_value_offset = value_offsets[i];
        }
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * /*arena*/,
        ssize_t if_argument_pos)
        const override
    {
        const UInt8 * exclude_flags_data = null_map;    /// By default exclude using null_map
        std::unique_ptr<UInt8[]> combined_exclude_flags;

        if (if_argument_pos >= 0)
        {
            /// Merge the 2 sets of flags (null and if) into a single one. This allows us to use parallelizable sums when available
            const auto * if_flags = typeid_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();
            /// Default-init: the loop below fills [row_begin, row_end) and nothing reads the rest.
            combined_exclude_flags = std::make_unique_for_overwrite<UInt8[]>(row_end);
            for (size_t i = row_begin; i < row_end; ++i)
                combined_exclude_flags[i] = (!!null_map[i]) | !if_flags[i]; /// Exclude if NULL or if condition is false
            exclude_flags_data = combined_exclude_flags.get();
        }

        addBatchSinglePlaceWithFlags<false>(row_begin, row_end, place, columns, exclude_flags_data);
    }

    void addManyDefaults(
        AggregateDataPtr __restrict /*place*/,
        const IColumn ** /*columns*/,
        size_t /*length*/,
        Arena * /*arena*/) const override
    {
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena * /*arena*/) const override
    {
        data(place).merge(data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        writeBinaryLittleEndian(FORMAT_VERSION, buf);
        data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena * /*arena*/) const override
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

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena * /*arena*/) const override
    {
        ColumnArray & array_to = typeid_cast<ColumnArray &>(to);
        ColumnArray::Offsets & offsets_to = array_to.getOffsets();

        ColumnTuple & tuple = typeid_cast<ColumnTuple &>(array_to.getData());

        if (tuple.tupleSize() != 2)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Expected tuple size 2, got {}",
                tuple.tupleSize());

        auto & timestamps_to = typeid_cast<TimestampColumnType &>(tuple.getColumn(0)).getData();
        auto & values_to = typeid_cast<ValueColumnType &>(tuple.getColumn(1)).getData();

        const auto sorted_samples = data(place).getSortedSamples();

        const size_t num_samples = sorted_samples.size();
        const size_t timestamps_offset = timestamps_to.size();
        const size_t values_offset = values_to.size();
        timestamps_to.resize(timestamps_offset + num_samples);
        values_to.resize(values_offset + num_samples);

        TimestampType * timestamps_out = timestamps_to.data() + timestamps_offset;
        ValueType * values_out = values_to.data() + values_offset;
        sorted_samples.forEachChunk([&](std::span<const Sample> samples)
        {
            for (const auto & [timestamp, value] : samples)
            {
                *timestamps_out++ = timestamp;
                *values_out++ = value;
            }
        });

        offsets_to.push_back(offsets_to.back() + num_samples);
    }

    void insertResultIntoBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        IColumn & to,
        Arena * arena) const override
    {
        /// Avoid repeatedly copying the two result arrays as they grow. Only reserve for a fresh column
        /// and when we know the exact size: overlapping chunks may contain many duplicate timestamps.
        if (to.empty())
        {
            /// Allow one partition of overshoot beyond the adaptive merge target of 4 MiB. Larger batches
            /// can peak higher if the full result is allocated before any states are destroyed.
            static constexpr size_t max_samples = (8 << 20) / (sizeof(TimestampType) + sizeof(ValueType));
            size_t num_samples = 0;
            for (size_t i = row_begin; i < row_end; ++i)
            {
                const auto size = data(places[i] + place_offset).sizeIfSorted();
                if (!size || *size > max_samples - num_samples)
                    return Base::insertResultIntoBatch(row_begin, row_end, places, place_offset, to, arena);
                num_samples += *size;
            }

            /// Reserving before any states are freed only pays off when the usual power-of-two
            /// growth leaves plenty of slack. Both element widths are powers of two.
            if (std::bit_ceil(num_samples) < num_samples + num_samples / 2)
                return Base::insertResultIntoBatch(row_begin, row_end, places, place_offset, to, arena);

            try
            {
                auto & tuple = typeid_cast<ColumnTuple &>(typeid_cast<ColumnArray &>(to).getData());
                if (tuple.tupleSize() == 2)
                {
                    typeid_cast<TimestampColumnType &>(tuple.getColumn(0)).getData().reserve_exact(num_samples);
                    typeid_cast<ValueColumnType &>(tuple.getColumn(1)).getData().reserve_exact(num_samples);
                }
            }
            catch (...)
            {
                Base::destroyBatch(row_begin, row_end, places, place_offset);
                throw;
            }
        }

        Base::insertResultIntoBatch(row_begin, row_end, places, place_offset, to, arena);
    }

private:
    /// Whether samples are passed as a single argument of type Array(Tuple(timestamp, value)).
    const bool array_of_pairs_argument;

    /// Whether timestamp/value arguments are arrays (one row holds a whole series) or scalars.
    const bool array_arguments;

    /// A serialized state is the format version, the number of samples, then the samples: a timestamp and its value.
    static constexpr UInt16 FORMAT_VERSION = 2;
};

}
