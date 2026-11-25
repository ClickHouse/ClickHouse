#pragma once

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>

#include <base/sort.h>
#include <base/sanitizer_defs.h>

#include <libdivide-config.h>
#include <libdivide.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesHistogramGridWriter.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesResultWriter.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHelpers.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHistogramSource.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesSamples.h>
#include <Common/HashTable/HashMap.h>
#include <Common/TargetSpecific.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <Core/TimeSeries/TimeSeriesTimestampLimits.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

/// Grower for the bucket maps. The stock `HashTableGrower` quadruples the buffer below `max_size_degree`,
/// which leaves the table at a load factor as low as ~0.125; with the whole `Bucket` stored in every cell that
/// wastes a lot of memory across many aggregation states. This one doubles the buffer and fills it up to 3/4:
/// bucket keys are mostly consecutive, and `TrivialHash` puts a run of them in consecutive cells without collisions.
struct TimeSeriesBucketsHashTableGrower : public HashTableGrower<4>
{
    [[nodiscard]] size_t maxFill() const { return bufSize() / 4 * 3; }
    [[nodiscard]] bool overflow(size_t elems) const { return elems > maxFill(); }

    void increaseSize()
    {
        ++size_degree;
    }

    /// `reserve` sizes the buffer here, so it follows the same 3/4 limit.
    void set(size_t num_elems)
    {
        size_degree = 4;
        while (overflow(num_elems))
            ++size_degree;
    }
};

/// The bucket map of the `timeSeries*ToGrid` aggregation states: maps a bucket index in `[0, bucket_count)` to
/// the bucket's aggregate data. Also used by the `timeseries_to_grid_range_scan_vs_std_sort` example, which
/// tunes `BUCKET_DENSITY_TO_ENABLE_RANGE_SCAN` for this exact container.
template <typename Bucket>
using TimeSeriesBucketsMap = HashMap<UInt64, Bucket, TrivialHash, TimeSeriesBucketsHashTableGrower>;

/// The aggregation state of a `timeSeries*ToGrid` function: its float samples and, for a function taking histograms, the grid
/// buckets of its histogram samples. `GridBucketsSamples` is a map of grid buckets, or all the samples of the state together for
/// a function with raw samples. `GridBucketsHistograms` is the map of the histogram grid buckets, or `void` for a function over
/// float samples only, whose state has no map of histograms.
template <typename GridBucketsSamples, typename GridBucketsHistograms>
struct AggregateFunctionTimeseriesState
{
    static_assert(GridBucketsHistograms::mapped_type::is_position_independent,
        "A histogram grid bucket must be position independent (memmove-able) to be stored in a HashMap");

    /// The float samples: a map from bucket index to the bucket, or all the samples of the state.
    GridBucketsSamples samples;

    /// Maps bucket index to its histogram samples. Null until the first histogram is added: a map allocates when it is
    /// created, and a state without histograms must not pay for it.
    std::unique_ptr<GridBucketsHistograms> histograms;
};

template <typename GridBucketsSamples>
struct AggregateFunctionTimeseriesState<GridBucketsSamples, void>
{
    /// The float samples: a map from bucket index to the bucket, or all the samples of the state.
    GridBucketsSamples samples;
};

/// Base class for time series aggregate functions that map values to a grid specified by start timestamp, end timestamp, step and window.
/// It implements the common logic for handling input data as either scalar timestamps and values or vectors of timestamps and values of
/// equal sizes and adding the data to the grid buckets. The actual aggregation logic within buckets is implemented in derived classes.
///
/// The grid uses DateTime64 timestamps and Decimal64 intervals with the scale `grid_scale`, which is not less than the scale
/// of the timestamps in the input columns (`Traits::TimestampType`). The samples in the buckets keep the type of the input
/// columns, only the timestamps compared with the grid are converted (see `column_to_grid_multiplier`).
template <class FunctionImpl, class Traits>
class AggregateFunctionTimeseriesBase :
    public IAggregateFunctionHelper<AggregateFunctionTimeseriesBase<FunctionImpl, Traits>>
{
public:
    using Base = IAggregateFunctionHelper<AggregateFunctionTimeseriesBase<FunctionImpl, Traits>>;

    /// Types of the timestamps and the values in the input columns: the timestamps are DateTime64 with any scale or UInt32
    /// (DateTime is also stored as UInt32), the values are Float64 or Float32.
    using TimestampType = typename Traits::TimestampType;
    using ValueType = typename Traits::ValueType;

    using TimestampColumnType = ColumnVectorOrDecimal<TimestampType>;
    using ValueColumnType = ColumnVectorOrDecimal<ValueType>;

    /// The result for one grid point: a number, `TimestampType` (ts_of_min, ts_of_max), a `std::pair` of numbers, or a float
    /// value or a histogram (`AggregateFunctionTimeSeriesFloatOrHistogramResult`).
    using ResultType = typename Traits::ResultType;

    using Bucket = typename Traits::Bucket;
    using Samples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType>;

    /// The grid bucket of the histogram samples of a function taking histograms, `void` for a function over float samples only.
    /// The state keeps such grid buckets in a second map.
    /// The contract is the one of `Bucket`, but for the samples it takes:
    /// - `addMany(source, run_begin, count)`: the samples `[run_begin, run_begin + count)` of `source`, the `histograms` argument;
    /// - `merge(other)`, `serialize(buf)`, `deserialize(buf)`;
    /// - `checkTimestampsInRange(range)`: throws INCORRECT_DATA if a sample is outside `range`;
    /// - `is_position_independent`: the map relocates its grid buckets with `memcpy`.
    /// `Traits::HISTOGRAMS_FORMAT_VERSION` is the version of their serialized form. `Traits::Aggregator` takes one by
    /// `add(histograms, bucket_end)`, or together with the float samples of the same grid bucket by
    /// `add(bucket, histograms, bucket_end)`.
    using GridBucketHistograms = typename Traits::GridBucketHistograms;
    static constexpr bool takes_histograms = !std::is_void_v<GridBucketHistograms>;
    using GridBucketsHistograms = TimeSeriesBucketsMap<GridBucketHistograms>;

    /// Writes the result column, one row per aggregation state.
    using ResultWriter = AggregateFunctionTimeSeriesResultWriter<ResultType>;

    /// The grid points of the function can hold histograms; its result column then depends on the form of the arguments:
    /// `ResultWriter` writes the column of the form `(samples, histograms)`, `ResultWriter::FloatFormWriter` the one of a float form.
    static constexpr bool returns_histograms = returnsTimeSeriesHistograms<ResultType>;
    static_assert(!returns_histograms || takes_histograms, "Only a function taking histograms returns them");

    using HistogramsSource = AggregateFunctionTimeseriesHistogramSource<TimestampType>;

    /// Traits whose `Bucket` is a range of samples keep all samples of a state together instead of a map of buckets:
    /// after sorting each bucket is a range of consecutive samples, and their aggregator takes these ranges.
    static constexpr bool raw_samples = std::is_same_v<Bucket, typename Samples::Bucket>;

    using GridBucketsSamples = std::conditional_t<raw_samples, Samples, TimeSeriesBucketsMap<Bucket>>;

    using State = AggregateFunctionTimeseriesState<GridBucketsSamples, std::conditional_t<takes_histograms, GridBucketsHistograms, void>>;

    /// Types of timestamps and intervals with the scale of the grid: grid points, bucket bounds, windows, cut-offs
    /// and sample timestamps converted to the scale of the grid.
    using GridScaleTimestampType = DateTime64;
    using GridScaleIntervalType = Decimal64;

    [[nodiscard]] String getName() const override
    {
        return Traits::getName();
    }

    /// The type of the result column of a function taking histograms, by the form of its arguments.
    static DataTypePtr createResultType(bool with_histograms_argument)
    {
        if constexpr (returns_histograms)
            return with_histograms_argument ? ResultWriter::createResultType() : ResultWriter::FloatFormWriter::createResultType();
        else
            return ResultWriter::createResultType();
    }

    /// `result_type_` is the type of the column `ResultWriter` writes. `arguments_` is the form of `argument_types_` as it was validated
    /// (see `ResolvedTimeseriesArguments`): the columns of the arguments after the samples go to `addExtraArguments`, except
    /// `histograms`, which goes to the histogram grid buckets.
    explicit AggregateFunctionTimeseriesBase(const DataTypes & argument_types_, const Array & parameters_, const DataTypePtr & result_type_,
        const ResolvedTimeseriesArguments & arguments_, GridScaleTimestampType grid_start_, GridScaleTimestampType grid_end_,
        GridScaleIntervalType grid_step_, GridScaleIntervalType window_, UInt32 grid_scale_, UInt32 column_timestamp_scale_)
        : Base(argument_types_, parameters_, result_type_)
        , array_of_pairs_argument(argument_types_.size() == 1 + arguments_.num_extra_arguments)
        , array_arguments(!array_of_pairs_argument && (argument_types_[1]->getTypeId() == TypeIndex::Array))
        , grid_step(checkStep(grid_start_, grid_end_, grid_step_))
        , window(checkWindow(window_))
        , grid_size(gridSize(grid_start_, grid_end_, grid_step))
        , grid_start(grid_start_)
        , grid_end(alignedGridEnd(grid_start_, grid_size, grid_step))
        , column_ticks_per_second(DecimalUtils::scaleMultiplier<Int64>(column_timestamp_scale_))
        , grid_ticks_per_second(DecimalUtils::scaleMultiplier<Int64>(grid_scale_))
        , column_to_grid_multiplier(columnToGridMultiplier(column_timestamp_scale_, grid_scale_))
        , column_to_grid_divider(column_to_grid_multiplier)
        , window_remainder(windowRemainder(grid_step, window))
        , buckets_per_step(bucketsPerStep(window, window_remainder))
        , buckets_per_window(bucketsPerWindow(grid_step, window, window_remainder))
        , buckets_per_first_window(bucketsPerFirstWindow(grid_start_, grid_step, window, window_remainder, buckets_per_step, buckets_per_window))
        , even_bucket_width(bucketWidth(false, grid_step, window, window_remainder, buckets_per_step, buckets_per_first_window))
        , odd_bucket_width(bucketWidth(true, grid_step, window, window_remainder, buckets_per_step, buckets_per_first_window))
        , even_bucket_step(bucketStep(false, grid_step, window, window_remainder, buckets_per_step, buckets_per_first_window))
        , odd_bucket_step(bucketStep(true, grid_step, window, window_remainder, buckets_per_step, buckets_per_first_window))
        , first_bucket_end(firstBucketEnd(grid_start_, grid_step, window, window_remainder, buckets_per_step, buckets_per_first_window))
        , first_bucket_width(firstBucketWidth(window, even_bucket_width, first_bucket_end))
        , all_buckets_time_range(allBucketsTimeRange(window, first_bucket_end, first_bucket_width, grid_end, column_to_grid_multiplier))
        , bucket_count(bucketCount(grid_size, buckets_per_first_window, buckets_per_step, all_buckets_time_range))
        , has_gaps_between_windows(window < grid_step && grid_size > 1)
        , grid_step_divider(grid_step > 0 ? static_cast<UInt64>(grid_step) : 1)
        , has_histograms_argument(arguments_.with_histograms)
    {
        /// Only a function declaring `Traits::GridBucketHistograms` has histogram grid buckets to put the `histograms` argument into.
        chassert(takes_histograms || !arguments_.with_histograms);
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    /// The state is `FunctionImpl::State`: this `State` or a derived class's extension of it.
    [[nodiscard]] bool hasTrivialDestructor() const override
    {
        return std::is_trivially_destructible_v<typename FunctionImpl::State>;
    }

    [[nodiscard]] size_t alignOfData() const override
    {
        return alignof(typename FunctionImpl::State);
    }

    [[nodiscard]] size_t sizeOfData() const override
    {
        return sizeof(typename FunctionImpl::State);
    }

    void create(AggregateDataPtr __restrict place) const override  /// NOLINT
    {
        new (place) typename FunctionImpl::State{};
    }

    void destroy(AggregateDataPtr __restrict place) const noexcept override
    {
        std::destroy_at(reinterpret_cast<typename FunctionImpl::State *>(place));
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        if (array_of_pairs_argument || array_arguments)
        {
            addBatchSinglePlace(row_num, row_num + 1, place, columns, arena, -1);
        }
        else
        {
            derived().addExtraArguments(row_num, row_num + 1, place, extraArgumentColumns(columns), /* flags = */ nullptr, /* flag_value_to_include = */ true);

            const auto & timestamp_column = typeid_cast<const TimestampColumnType &>(*columns[0]);
            const auto & value_column = typeid_cast<const ValueColumnType &>(*columns[1]);
            add(place, timestamp_column.getData()[row_num], value_column.getData()[row_num]);
        }
    }

    /// Batch add with a per-row aggregation state. Rows reach the aggregator in storage order, and tables with
    /// time series data are typically sorted by (series, timestamp) - so rows come in long runs of the same
    /// state. The batch is split into runs of equal `places[i]` and each run goes through the batch add path,
    /// with the column casts hoisted out of the per-row loop; the generic implementation instead pays a virtual
    /// `add` with two `typeid_cast`s per row.
    void addBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (array_of_pairs_argument || array_arguments)
        {
            /// A row of arrays holds a whole series, so the generic path's per-row overhead is amortized.
            Base::addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
            return;
        }

        const UInt8 * flags = nullptr;
        if (if_argument_pos >= 0)
            flags = typeid_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();

        const auto & timestamp_column = typeid_cast<const TimestampColumnType &>(*columns[0]);
        const auto & value_column = typeid_cast<const ValueColumnType &>(*columns[1]);
        const TimestampType * timestamp_data = timestamp_column.getData().data();
        const ValueType * value_data = value_column.getData().data();

        size_t i = row_begin;
        while (i < row_end)
        {
            AggregateDataPtr place = places[i];
            size_t run_end = i + 1;
            while (run_end < row_end && places[run_end] == place)
                ++run_end;

            if (place)
            {
                derived().addExtraArguments(i, run_end, place + place_offset, extraArgumentColumns(columns), flags, /* flag_value_to_include = */ true);

                /// A run of one row (the rows of a few series alternate) is added as a sample on its own:
                /// the batch path looks for a range of samples of one bucket, which is slower for one sample.
                if (run_end == i + 1)
                {
                    if (!flags || flags[i])
                        add(place + place_offset, timestamp_data[i], value_data[i]);
                }
                else
                {
                    addSamples<true>(place + place_offset, timestamp_data, value_data, flags, i, run_end);
                }
            }

            i = run_end;
        }
    }

    void addBatchWithNonNullPlaces(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos) const override
    {
        if (array_arguments)
            Base::addBatchWithNonNullPlaces(
                row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        else
            addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena *,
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

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        if constexpr (raw_samples)
        {
            data(place)->samples.merge(data(rhs)->samples);
        }
        else
        {
            mergeGridBuckets(data(place)->samples, data(rhs)->samples);
        }

        if constexpr (takes_histograms)
        {
            const auto & rhs_histograms = data(rhs)->histograms;
            if (rhs_histograms && !rhs_histograms->empty())
                mergeGridBuckets(getOrCreateHistograms(*data(place)), *rhs_histograms);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        writeBinaryLittleEndian(FORMAT_VERSION, buf);
        writeBinaryLittleEndian(bucket_count, buf);

        if constexpr (raw_samples)
        {
            data(place)->samples.serialize(buf);
        }
        else
        {
            writeBinaryLittleEndian(data(place)->samples.size(), buf);
            serializeGridBuckets(data(place)->samples, buf);
        }

        if constexpr (takes_histograms)
        {
            /// Only the form `(samples, histograms)` has histogram grid buckets, so the states of the float forms keep their format.
            if (has_histograms_argument)
            {
                const UInt16 histograms_format_version = Traits::HISTOGRAMS_FORMAT_VERSION;
                writeBinaryLittleEndian(histograms_format_version, buf);

                const auto & histograms = data(place)->histograms;
                const size_t histograms_size = histograms ? histograms->size() : 0;
                writeBinaryLittleEndian(histograms_size, buf);
                if (histograms_size)
                    serializeGridBuckets(*histograms, buf);
            }
        }
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        UInt16 format_version = 0;
        readBinaryLittleEndian(format_version, buf);

        if (format_version != FORMAT_VERSION)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize data with different format version");

        size_t size = 0;
        readBinaryLittleEndian(size, buf);

        if (size != bucket_count)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize data with different bucket count");

        if constexpr (raw_samples)
        {
            data(place)->samples.deserialize(buf);
            checkRawSamplesBelongToBuckets(data(place)->samples.getSortedChunks());
        }
        else
        {
            deserializeGridBuckets(data(place)->samples, readGridBucketsSize(buf), buf);
        }

        if constexpr (takes_histograms)
        {
            if (has_histograms_argument)
            {
                UInt16 histograms_format_version = 0;
                readBinaryLittleEndian(histograms_format_version, buf);

                if (histograms_format_version != Traits::HISTOGRAMS_FORMAT_VERSION)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize data with different format version of histograms");

                if (const size_t histograms_size = readGridBucketsSize(buf))
                    deserializeGridBuckets(getOrCreateHistograms(*data(place)), histograms_size, buf);
            }
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        if constexpr (returns_histograms)
        {
            if (has_histograms_argument)
            {
                ResultWriter writer(to, grid_size);
                doInsertTupleResultInto(place, writer);
            }
            else
            {
                typename ResultWriter::FloatFormWriter writer(to, grid_size);
                derived().doInsertResultInto(place, writer);
            }
        }
        else
        {
            ResultWriter writer(to, grid_size);
            derived().doInsertResultInto(place, writer);
        }
    }

    void insertResultIntoBatch(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        IColumn & to,
        Arena *) const override
    {
        if constexpr (returns_histograms)
        {
            if (has_histograms_argument)
            {
                /// An array of a row is empty unless the series has samples of its kind, so space reserved for every row
                /// would be taken for nothing: e.g. for all the arrays `values` of a batch of histogram series.
                const TupleRowsCount rows_count = countTupleRows(row_begin, row_end, places, place_offset);
                insertRowsIntoBatch<ResultWriter>(row_begin, row_end, places, place_offset, to,
                    [&](ResultWriter & writer) { writer.reserve(row_end - row_begin, rows_count.with_values, rows_count.with_histograms); },
                    [this](AggregateDataPtr place, ResultWriter & writer) { doInsertTupleResultInto(place, writer); });
            }
            else
            {
                using FloatFormWriter = typename ResultWriter::FloatFormWriter;
                insertRowsIntoBatch<FloatFormWriter>(row_begin, row_end, places, place_offset, to,
                    [&](FloatFormWriter & writer) { writer.reserve(row_end - row_begin); },
                    [this](AggregateDataPtr place, FloatFormWriter & writer) { derived().doInsertResultInto(place, writer); });
            }
        }
        else
        {
            insertRowsIntoBatch<ResultWriter>(row_begin, row_end, places, place_offset, to,
                [&](ResultWriter & writer) { writer.reserve(row_end - row_begin); },
                [this](AggregateDataPtr place, ResultWriter & writer) { derived().doInsertResultInto(place, writer); });
        }
    }

protected:
    /// `insertResultIntoBatch` with `Writer` writing the column `to`: `reserve_rows(writer)` reserves space for the rows of the
    /// batch, `insert_row(place, writer)` writes the row of a state.
    template <typename Writer, typename ReserveRows, typename InsertRow>
    void insertRowsIntoBatch(size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset,
        IColumn & to, const ReserveRows & reserve_rows, const InsertRow & insert_row) const
    {
        size_t batch_index = row_begin;

        try
        {
            Writer writer(to, grid_size);
            reserve_rows(writer);

            for (; batch_index < row_end; ++batch_index)
            {
                insert_row(places[batch_index] + place_offset, writer);
                /// For State AggregateFunction ownership of aggregate place is passed to result column after insert,
                /// so we need to destroy all states up to state of -State combinator.
                Base::destroyUpToState(places[batch_index] + place_offset);
            }
        }
        catch (...)
        {
            for (size_t destroy_index = batch_index; destroy_index < row_end; ++destroy_index)
                destroy(places[destroy_index] + place_offset);

            throw;
        }
    }

    /// How many states of a batch of the form `(samples, histograms)` can have float values in their rows, and how many histograms.
    struct TupleRowsCount
    {
        size_t with_values = 0;
        size_t with_histograms = 0;
    };

    TupleRowsCount countTupleRows(size_t row_begin, size_t row_end, AggregateDataPtr * places, size_t place_offset) const
    {
        TupleRowsCount count;
        for (size_t i = row_begin; i < row_end; ++i)
        {
            const State & state = *data(places[i] + place_offset);
            count.with_values += !state.samples.empty();
            count.with_histograms += state.histograms && !state.histograms->empty();
        }
        return count;
    }

    /// The row of a state of the form `(samples, histograms)` of a function returning histograms.
    template <typename Writer>
    void doInsertTupleResultInto(AggregateDataPtr __restrict place, Writer & writer) const
    {
        const State & state = *data(place);

        if (state.histograms && !state.histograms->empty())
        {
            derived().doInsertResultInto(place, writer);
        }
        else if (state.samples.empty() || !grid_size)
        {
            writer.addEmptyRow();
        }
        else
        {
            /// Float-only series are the common case, and their loop over the grid points is much shorter without the
            /// histograms on its way, so the array `values` of the row is written in full, also where no grid point has a
            /// value, e.g. a window of `rate` with one sample.
            derived().doInsertResultInto(place, writer.addRowWithoutHistograms());
        }
    }

    /// Constructs the result array for one grid (one aggregate state). For each grid point the window's value is
    /// computed by a per-function sliding `Aggregator` (built by `createAggregator` in the derived class): as the
    /// grid advances, buckets leaving the window are dropped by `removeBefore`, then buckets entering it are fed to
    /// `Aggregator::add` (which preaggregates them into a `Summary` where needed), and `getResult` reads off the
    /// window's value. The aggregator keeps only the window's worth of data, so there is no materialization of all
    /// buckets and no global sort in the dense case. The grid buckets of the histogram samples, if the state has any,
    /// are fed the same way, by the overloads of `add` taking them. `addRow` of `writer` opens the state's row, `store`
    /// takes every grid point, `finishRow` completes the row.
    template <typename Writer>
    void doInsertResultInto(AggregateDataPtr __restrict place, Writer & writer) const
    {
        writer.addRow();

        if (!grid_size)
        {
            writer.finishRow();
            return;
        }

        State & state = *data(place);
        if constexpr (takes_histograms)
        {
            const bool has_histograms = state.histograms && !state.histograms->empty();
            if (!has_histograms)
                insertResultFromGridBuckets(state.samples, place, writer);
            else if (state.samples.empty())
                insertResultFromGridBuckets(*state.histograms, place, writer);
            else
                insertResultFromGridBucketsOfBothKinds(state.samples, *state.histograms, place, writer);
        }
        else
        {
            insertResultFromGridBuckets(state.samples, place, writer);
        }

        writer.finishRow();
    }

    /// The grid points of one state computed from its grid buckets of one kind, `buckets`: the float ones or the histogram ones.
    template <typename GridBucket, typename Writer>
    void insertResultFromGridBuckets(const TimeSeriesBucketsMap<GridBucket> & buckets, ConstAggregateDataPtr place, Writer & writer) const
    {
        using GridBuckets = TimeSeriesBucketsMap<GridBucket>;
        auto aggregator = derived().createAggregator(getStackSizeForTwoStacks(buckets.size()));

        /// Visit the populated buckets in ascending index order, feeding each into the sliding window when its
        /// grid point's window reaches it. When most bucket slots are populated (`use_range_scan`) looking each
        /// index up in the hash map is cheaper than sorting; otherwise collect the populated buckets and sort them once.
        /// A map with fewer cells than `bucket_count` wraps the keys into clusters, and looking up an absent key walks one.
        const size_t num_cells = buckets.getBufferSizeInBytes() / sizeof(typename GridBuckets::cell_type);
        const bool use_range_scan = (buckets.size() != 0) && num_cells >= bucket_count
            && (static_cast<double>(buckets.size()) >= static_cast<double>(bucket_count) * BUCKET_DENSITY_TO_ENABLE_RANGE_SCAN);
        if (use_range_scan)
        {
            size_t next_bucket = 0;
            for (size_t grid_index = 0; grid_index < grid_size; ++grid_index)
            {
                removeOutOfWindow(aggregator, grid_index);
                const size_t window_end = bucketRangeInWindow(grid_index).second;
                for (; next_bucket < window_end; ++next_bucket)
                {
                    const auto * it = buckets.find(next_bucket);
                    if (it)
                        aggregator.add(it->getMapped(), bucketEnd(next_bucket));
                }
                writer.store(grid_index, derived().getGridPointResult(aggregator, place, grid_index));
            }
        }
        else
        {
            const auto ordered_buckets = getGridBucketsOrderedByIndex(buckets);

            size_t pos = 0;
            for (size_t grid_index = 0; grid_index < grid_size; ++grid_index)
            {
                removeOutOfWindow(aggregator, grid_index);
                const size_t window_end = bucketRangeInWindow(grid_index).second;
                for (; pos < ordered_buckets.size() && ordered_buckets[pos].first < window_end; ++pos)
                    aggregator.add(*ordered_buckets[pos].second, bucketEnd(ordered_buckets[pos].first));
                writer.store(grid_index, derived().getGridPointResult(aggregator, place, grid_index));
            }
        }
    }

    template <typename Writer>
    void insertResultFromGridBuckets(Samples & samples, ConstAggregateDataPtr place, Writer & writer) const requires raw_samples
    {
        /// A state with raw samples keeps them in sorted chunks instead of buckets: they are walked once, and each bucket's
        /// range of them is fed to the aggregator.
        const auto sorted_chunks = samples.getSortedChunks();
        auto aggregator = derived().createAggregator(getStackSizeForTwoStacksForRawSamples(sorted_chunks));

        /// The grid point whose window takes the buckets now.
        size_t grid_index = 0;

        /// The first bucket which is after the window of the grid point `grid_index`: the window of grid point #0 ends at
        /// `buckets_per_first_window`, and every next window ends `buckets_per_step` buckets later.
        size_t window_end = buckets_per_first_window;

        /// Stores the result of the grid point `grid_index` and moves to the next grid point. The buckets that left the window of
        /// the next grid point are dropped right after the result is stored, before any bucket enters that window, as in the bucket
        /// map path: a bucket that left a window is never merged with one that entered it, which `unmerge` could not undo exactly.
        auto store_result_and_move_to_next_grid_point = [&]
        {
            chassert(grid_index < grid_size);
            writer.store(grid_index, derived().getGridPointResult(aggregator, place, grid_index));
            ++grid_index;
            if (grid_index < grid_size)
                removeOutOfWindow(aggregator, grid_index);
        };

        /// The samples come in runs, one bucket's samples or one range of rejected timestamps (`NO_BUCKET`) in a row:
        /// the first sample of a run is classified, and the run goes on to the end of its time range.
        typename Samples::BucketSplitter splitter{sorted_chunks};
        while (!splitter.isFinished())
        {
            const SampleClass sample_class = classifySample(splitter.getNextTimestamp());
            const size_t bucket_index = sample_class.bucket_index;
            const Bucket bucket = splitter.nextBucket(static_cast<Int64>(sample_class.time_range.end_time));

            if (bucket_index != NO_BUCKET)
            {
                /// While the bucket is after the window of the current grid point, the aggregator already holds every sample
                /// that grid point can see: its result is stored first, and the bucket is added after.
                /// The buckets come in ascending order, so the bucket is only compared with the end of the current window.
                while (bucket_index >= window_end)
                {
                    store_result_and_move_to_next_grid_point();
                    window_end += buckets_per_step;
                }
                aggregator.add(bucket, bucketEnd(bucket_index));
            }
        }
        while (grid_index < grid_size)
            store_result_and_move_to_next_grid_point();
    }

    /// The grid points of one state having samples of both kinds. The aggregator gets the grid buckets in the order of their
    /// indices, the two kinds of one grid bucket in one call.
    template <typename Writer>
    void insertResultFromGridBucketsOfBothKinds(GridBucketsSamples & samples, const GridBucketsHistograms & histograms,
        ConstAggregateDataPtr place, Writer & writer) const
    {
        const auto ordered_buckets = getGridBucketsOrderedByIndex(samples);
        const auto ordered_histograms = getGridBucketsOrderedByIndex(histograms);

        auto aggregator = derived().createAggregator(getStackSizeForTwoStacks(ordered_buckets.size() + ordered_histograms.size()));

        size_t pos = 0;
        size_t histograms_pos = 0;
        for (size_t grid_index = 0; grid_index < grid_size; ++grid_index)
        {
            removeOutOfWindow(aggregator, grid_index);
            const size_t window_end = bucketRangeInWindow(grid_index).second;
            while (true)
            {
                /// `NO_BUCKET` is greater than any index, so an exhausted kind never comes first and ends the window when both are.
                const size_t bucket_index = (pos < ordered_buckets.size()) ? ordered_buckets[pos].first : NO_BUCKET;
                const size_t histograms_index
                    = (histograms_pos < ordered_histograms.size()) ? ordered_histograms[histograms_pos].first : NO_BUCKET;
                const size_t next_index = std::min(bucket_index, histograms_index);
                if (next_index >= window_end)
                    break;

                const GridScaleTimestampType bucket_end = bucketEnd(next_index);
                if (bucket_index == histograms_index)
                    aggregator.add(getGridBucket(ordered_buckets[pos++]), getGridBucket(ordered_histograms[histograms_pos++]), bucket_end);
                else if (bucket_index < histograms_index)
                    aggregator.add(getGridBucket(ordered_buckets[pos++]), bucket_end);
                else
                    aggregator.add(getGridBucket(ordered_histograms[histograms_pos++]), bucket_end);
            }
            writer.store(grid_index, derived().getGridPointResult(aggregator, place, grid_index));
        }
    }

    /// The populated grid buckets of `buckets` with their indices, in the order of the indices.
    template <typename GridBuckets>
    static auto getGridBucketsOrderedByIndex(const GridBuckets & buckets)
    {
        VectorWithMemoryTracking<std::pair<size_t, const typename GridBuckets::mapped_type *>> ordered_buckets;
        ordered_buckets.reserve(buckets.size());
        for (const auto & entry : buckets)
            ordered_buckets.emplace_back(entry.getKey(), &entry.getMapped());
        ::sort(ordered_buckets.begin(), ordered_buckets.end(),
            [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; });
        return ordered_buckets;
    }

    /// The same for the raw samples of a state: its populated grid buckets are ranges of the sorted samples, valid until the next
    /// change of `samples`.
    auto getGridBucketsOrderedByIndex(Samples & samples) const requires raw_samples
    {
        VectorWithMemoryTracking<std::pair<size_t, Bucket>> ordered_buckets;

        /// The samples come in runs, as in `insertResultFromGridBuckets`: the samples of one grid bucket, or one range of
        /// rejected timestamps.
        typename Samples::BucketSplitter splitter{samples.getSortedChunks()};
        while (!splitter.isFinished())
        {
            const SampleClass sample_class = classifySample(splitter.getNextTimestamp());
            const Bucket bucket = splitter.nextBucket(static_cast<Int64>(sample_class.time_range.end_time));
            if (sample_class.bucket_index != NO_BUCKET)
                ordered_buckets.emplace_back(sample_class.bucket_index, bucket);
        }
        return ordered_buckets;
    }

    /// The grid bucket of an entry of an ordered list: a list made of a map points to the grid buckets, a list made of raw
    /// samples holds them.
    template <typename GridBucket>
    static const GridBucket & getGridBucket(const std::pair<size_t, const GridBucket *> & entry) { return *entry.second; }
    static const Bucket & getGridBucket(const std::pair<size_t, Bucket> & entry) { return entry.second; }

    /// Closed range `[start_time, end_time]` of timestamps with the scale of the input columns.
    struct BucketTimeRange
    {
        TimestampType start_time;
        TimestampType end_time;

        [[nodiscard]] bool contains(TimestampType timestamp) const
        {
            return timestamp >= start_time && timestamp <= end_time;
        }

        /// The range is empty if `start_time > end_time`.
        [[nodiscard]] bool empty() const
        {
            return static_cast<Int64>(start_time) > static_cast<Int64>(end_time);
        }
    };

    const bool array_of_pairs_argument{};            /// Whether samples are passed as a single argument of type Array(Tuple(timestamp, value))
    const bool array_arguments{};                    /// Whether timestamp/value arguments are arrays (one row holds a whole series) or scalars
    const GridScaleIntervalType grid_step{};         /// Grid step (0 for a single-point grid). GridScaleIntervalType represents a time difference between timestamps
    const GridScaleIntervalType window{};            /// Window size used by derived functions (e.g. for rate and delta calculations)
    const size_t grid_size{};                        /// Number of grid points: (end - start) / step + 1
    const GridScaleTimestampType grid_start{};       /// First timestamp in the grid
    const GridScaleTimestampType grid_end{};         /// Last timestamp in the grid. NOTE: It is aligned down by step relative to grid_start
    const Int64 column_ticks_per_second{};           /// 10^column_timestamp_scale: converts a difference of two timestamps of the input columns to seconds.
    const Int64 grid_ticks_per_second{};             /// 10^grid_scale: converts intervals of the grid to seconds, e.g. to calculate rate per second
                                                     /// (it is 1000 for milliseconds or 1e6 for microseconds)
    const Int64 column_to_grid_multiplier{};         /// 10^(grid_scale - column_timestamp_scale): converts timestamps from the input columns
                                                     /// to the scale of the grid; 1 if the scales are the same.
    const libdivide::divider<Int64> column_to_grid_divider{1};   /// Precomputed for fast division by `column_to_grid_multiplier`.
    const GridScaleIntervalType window_remainder{};  /// (window % step) if (window > step)
    const size_t buckets_per_step{};                 /// 2 when window_remainder != 0 (each step is split), else 1; 0 when window == 0
    const size_t buckets_per_window{};               /// Number of buckets tiling each grid point's window (0 when window == 0)
    const size_t buckets_per_first_window{};         /// Buckets in grid point #0's window (<= buckets_per_window; leading
                                                     /// buckets that would fall below the type's minimum are dropped)

    /// Bucket #0 properties; every other bucket follows by arithmetic (see `bucketEnd`).
    const GridScaleIntervalType even_bucket_width{};   /// Width of even-indexed buckets
    const GridScaleIntervalType odd_bucket_width{};    /// Width of odd-indexed buckets (equals even_bucket_width when buckets_per_step == 1)
    const GridScaleIntervalType even_bucket_step{};    /// End-to-end spacing of even-indexed buckets (equals the width unless window < step)
    const GridScaleIntervalType odd_bucket_step{};     /// End-to-end spacing of odd-indexed buckets
    const GridScaleTimestampType first_bucket_end{};   /// End timestamp of bucket #0
    const GridScaleIntervalType first_bucket_width{};  /// Width of bucket #0: `even_bucket_width`, shortened when bucket #0
                                                       /// is clamped at the type minimum.
    const BucketTimeRange all_buckets_time_range{};    /// Timestamps of the input columns falling into the buckets: from the start of
                                                       /// bucket #0 to `grid_end`, within the range of `TimestampType`. Samples outside
                                                       /// it are out of window for every grid point. Empty when the grid has no buckets.
    const size_t bucket_count{};                       /// Number of buckets; 0 when the grid has no buckets (`window == 0`, or no
                                                       /// timestamp of the input columns falls into the buckets).
    const bool has_gaps_between_windows{};             /// `window < step` with more than one grid point: the buckets do not tile the time
                                                       /// axis, so a sample inside `all_buckets_time_range` can still fall between two windows.

    /// Reciprocal of `grid_step` for `classifySample` (`grid_step` is fixed at construction).
    const libdivide::divider<UInt64> grid_step_divider{1};

    /// Whether the function was created with the form `(samples, histograms)`: with a float form no state gets a histogram.
    const bool has_histograms_argument{};

    /// Compute the grid timestamp for a given grid index, i.e. `grid_start + grid_index * grid_step`.
    /// Uses unsigned 64-bit arithmetic internally to avoid signed overflow on extreme inputs
    /// (`grid_start` near `INT64_MIN` together with a `grid_step` near `INT64_MAX`). The final
    /// cast back to `GridScaleTimestampType` preserves the same bit pattern that the signed accumulator
    /// `grid_timestamp += step` would produce for normal inputs, but does not trigger UBSAN
    /// on the adversarial boundary values generated by the AST fuzzer.
    [[nodiscard]] NO_SANITIZE_UNSIGNED_OVERFLOW
    GridScaleTimestampType getGridPoint(size_t grid_index) const
    {
        chassert(grid_index < grid_size);
        const UInt64 start_bits = static_cast<UInt64>(toInt64(grid_start));
        const UInt64 step_bits = static_cast<UInt64>(grid_step);
        const UInt64 result_bits = start_bits + static_cast<UInt64>(grid_index) * step_bits;
        const GridScaleTimestampType grid_point = static_cast<GridScaleTimestampType>(static_cast<Int64>(result_bits));
        return grid_point;
    }

    /// The result of the sliding `aggregator` at grid point `grid_index`; a derived class passes its extra state to the aggregator here.
    /// The aggregator isn't `const`: a histogram can be computed in place in it, where the result points until the next grid point.
    /// Inlined: it only forwards, so `getResult` of the aggregator decides whether its code gets into the loop over the grid points.
    template <typename Aggregator>
    ALWAYS_INLINE std::optional<ResultType> getGridPointResult(Aggregator & aggregator, ConstAggregateDataPtr /*place*/, size_t grid_index) const
    {
        return aggregator.getResult(getGridPoint(grid_index));
    }

    /// The columns of the extra arguments, which follow the sample arguments (one array of pairs, or timestamps and values).
    const IColumn ** extraArgumentColumns(const IColumn ** columns) const
    {
        return columns + (array_of_pairs_argument ? 1 : 2);
    }

    /// Hooks for a derived class with extra arguments and state (see the constructor); `extra_columns` points to
    /// the argument columns after the samples. A row is included if its flag is non-zero and `flag_value_to_include` is
    /// true, or its flag is zero and `flag_value_to_include` is false (`flags` is nullptr when every row is included).
    void addExtraArguments(
        size_t /*row_begin*/, size_t /*row_end*/, AggregateDataPtr __restrict /*place*/, const IColumn ** /*extra_columns*/,
        const UInt8 * /*flags*/, bool /*flag_value_to_include*/) const
    {
    }

    static constexpr size_t NO_BUCKET = -1;

    /// Returns the index of the bucket a sample at `timestamp` contributes to.
    /// The function returns NO_BUCKET if the specified timestamp can't contribute to any buckets
    /// because it's too early, or too late, or already out of window.
    size_t ALWAYS_INLINE bucketIndexForTimestamp(const TimestampType timestamp) const
    {
        return classifySample<size_t>(timestamp);
    }

private:
    /// `HashMap` relocates cells with `memcpy`, so it requires trivially copyable buckets.
    static_assert(std::is_trivially_copyable_v<Bucket>, "Bucket must be trivially copyable to be stored in a HashMap");

    /// Upper bound on the number of grid points (the output array length) for a single grid.
    /// This prevents absurdly large grids (e.g. from adversarial input that passes extreme
    /// timestamps and a tiny step) from allocating huge amounts of memory or triggering
    /// undefined behaviour in downstream arithmetic. 16M is consistent with the
    /// `MAX_ARRAY_SIZE` used by other aggregate functions (`AggregateFunctionGroupArray`,
    /// `AggregateFunctionIntervalLengthSum`, etc.).
    static constexpr size_t MAX_GRID_SIZE = 0xFFFFFF;

    /// `doInsertResultInto` visits the populated buckets in index order. When the fraction of populated bucket
    /// slots (`populated / bucket_count`) is at least this, scanning the whole index range and looking each up in
    /// the hash map is cheaper than collecting and sorting the populated buckets; below it (sparse data) the
    /// collect-and-sort wins. The `timeseries_to_grid_range_scan_vs_std_sort` example measures the two strategies
    /// over the production bucket map (`HashMap` with `TrivialHash`): the range scan still wins at density 0.35
    /// (by ~6-8%) and loses at 0.30 (~9%), so the threshold is 0.35. With `TrivialHash` open addressing a cell's
    /// position is determined by the key, not the insertion order, so the crossover does not depend on how the map
    /// was filled (bulk adds or a merge). That example also shows comparison sorting beats a radix sort here, so
    /// the sparse path uses `::sort` (pdqsort).
    static constexpr double BUCKET_DENSITY_TO_ENABLE_RANGE_SCAN = 0.35;

    /// The serialized state is the set of buckets or the list of samples, so the format version is defined by the traits
    /// (which define the bucket type).
    static constexpr UInt16 FORMAT_VERSION = Traits::FORMAT_VERSION;

    /// How many buckets `deserialize` reserves before reading the data. Bigger states grow while they are read.
    static constexpr size_t MAX_BUCKETS_TO_RESERVE = 4096;

    /// The position of the `histograms` argument among the arguments after the samples (see `extraArgumentColumns`).
    static constexpr size_t HISTOGRAMS_ARGUMENT = 0;

    /// Validates and normalizes the grid step. For a single-point grid (`start == end`) the step is irrelevant, so it
    /// is normalized to 0 (making each window a single bucket); otherwise it must be positive.
    static GridScaleIntervalType checkStep(GridScaleTimestampType grid_start, GridScaleTimestampType grid_end, GridScaleIntervalType grid_step)
    {
        if (grid_start == grid_end)
            return 0;
        if (grid_step <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Step should be greater than zero");
        return grid_step;
    }

    /// Validates the window size.
    static GridScaleIntervalType checkWindow(GridScaleIntervalType window)
    {
        if (window < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Window should be non-negative");
        return window;
    }

    /// Calculates number of grid points: (end - start) / step + 1.
    static size_t gridSize(GridScaleTimestampType grid_start, GridScaleTimestampType grid_end, GridScaleIntervalType grid_step)
    {
        if (grid_end < grid_start)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "End timestamp is less than start timestamp");

        if (grid_end == grid_start)
            return 1;

        chassert(grid_step > 0);

        /// Computed in Int128 to stay overflow-safe when the [start, end] span exceeds Int64 (e.g. DateTime64 from
        /// near INT64_MIN to near INT64_MAX). Runs once per aggregator, so width is preferred over speed.
        const Int128 quotient = (static_cast<Int128>(toInt64(grid_end)) - toInt64(grid_start))
            / static_cast<Int64>(grid_step);

        if (quotient >= MAX_GRID_SIZE)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Number of grid points in the timeseries grid exceeds maximum ({}). "
                "Consider narrowing the [start, end] range or increasing the step.",
                MAX_GRID_SIZE);

        return static_cast<size_t>(quotient + 1);
    }

    /// Calculates the grid's end timestamp: `grid_start + (grid_size - 1) * grid_step`, aligned down by the step.
    static GridScaleTimestampType alignedGridEnd(GridScaleTimestampType grid_start, size_t grid_size, GridScaleIntervalType grid_step)
    {
        /// Computed in Int128 to stay overflow-safe for extreme inputs (e.g. start near INT64_MIN, large step);
        /// runs once per aggregator.
        const Int128 aligned_end = toInt64(grid_start)
            + static_cast<Int128>(grid_size - 1) * static_cast<Int64>(grid_step);
        return static_cast<GridScaleTimestampType>(static_cast<Int64>(aligned_end));
    }

    /// Returns the multiplier converting timestamps from the input columns to the scale of the grid.
    static Int64 columnToGridMultiplier(UInt32 column_timestamp_scale, UInt32 grid_scale)
    {
        if (column_timestamp_scale > grid_scale)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Scale {} of the timestamps in the input columns is greater than scale {} of the grid",
                            column_timestamp_scale, grid_scale);
        return DecimalUtils::scaleMultiplier<Int64>(grid_scale - column_timestamp_scale);
    }

    /// Calculates remainder `window % step` which determines a split point for window-aligned buckets.
    /// Returns 0 if no split is needed: when `window <= step`, or when the window is a whole multiple of the step.
    static GridScaleIntervalType windowRemainder(GridScaleIntervalType grid_step, GridScaleIntervalType window)
    {
        if (grid_step == 0 || window <= grid_step)
            return 0;
        return static_cast<GridScaleIntervalType>(window % grid_step);
    }

    /// Number of buckets that tile one step.
    /// Returns 2 when the step is split, else 1, and 0 when window == 0 (so no buckets at all).
    static size_t bucketsPerStep(GridScaleIntervalType window, GridScaleIntervalType window_remainder)
    {
        if (window == 0)
            return 0;
        return window_remainder != 0 ? 2 : 1;
    }

    /// Calculates number of buckets that tile a window.
    static size_t bucketsPerWindow(GridScaleIntervalType grid_step, GridScaleIntervalType window, GridScaleIntervalType window_remainder)
    {
        if (window == 0)
            return 0;  /// window == 0 means no buckets at all.
        if (grid_step == 0)
            return 1;

        const size_t whole_steps = static_cast<size_t>(window / grid_step);
        if (window_remainder != 0)
        {
            /// Cannot overflow `size_t`: `window_remainder != 0` implies `step >= 2`.
            return 2 * whole_steps + 1;
        }
        return whole_steps == 0 ? 1 : whole_steps;
    }

    /// Number of buckets in grid point #0's window. Usually `buckets_per_window`, but fewer when `grid_start -
    /// window` reaches below the smallest representable timestamp: those leading buckets lie entirely below the type
    /// minimum, so they can never hold a sample and are dropped (which keeps every bucket's end timestamp in range).
    static size_t bucketsPerFirstWindow(GridScaleTimestampType grid_start, GridScaleIntervalType grid_step, GridScaleIntervalType window,
        GridScaleIntervalType window_remainder, size_t buckets_per_step, size_t buckets_per_window)
    {
        if (window == 0)
            return 0;  /// window == 0 means no buckets at all.
        if (grid_step == 0)
            return 1;

        const Int128 min_timestamp = std::numeric_limits<Int64>::min();
        const Int128 step_128 = static_cast<Int64>(grid_step);
        /// How far `grid_start` sits above the smallest representable timestamp.
        const Int128 headroom = toInt64(grid_start) - min_timestamp;
        const size_t whole_steps = static_cast<size_t>(headroom / step_128);

        /// Leading buckets reaching no deeper than `headroom` stay in range; deeper ones are dropped. A split step
        /// keeps one extra (before-split) bucket when the remainder of `headroom` still covers the split point.
        const size_t reachable = (buckets_per_step == 1)
            ? whole_steps + 1
            : 2 * whole_steps + 1 + ((headroom % step_128 >= static_cast<Int64>(window_remainder)) ? 1 : 0);

        return std::min(buckets_per_window, reachable);
    }

    /// Calculates number of buckets: leading buckets related to the window of grid point #0
    /// plus 1 or 2 buckets per each step. Returns 0 if no timestamp of the input columns falls into
    /// the buckets (`all_buckets_time_range` is empty) - such a grid rejects every sample.
    static size_t bucketCount(size_t grid_size, size_t buckets_per_first_window, size_t buckets_per_step, const BucketTimeRange & all_buckets_time_range)
    {
        chassert(grid_size >= 1);
        if (all_buckets_time_range.empty())
            return 0;
        /// Cannot overflow `size_t`: `grid_size <= MAX_GRID_SIZE` (16M, enforced by `gridSize`),
        /// `buckets_per_step` is 1 or 2 (`window == 0` makes the range empty).
        return buckets_per_first_window + (grid_size - 1) * buckets_per_step;
    }

    /// Width (end - start) of even- or odd-indexed buckets. Static - used once, by the constructor.
    static GridScaleIntervalType bucketWidth(bool odd_bucket, GridScaleIntervalType grid_step, GridScaleIntervalType window,
        GridScaleIntervalType window_remainder, size_t buckets_per_step, size_t buckets_per_first_window)
    {
        if (window == 0)
        {
            /// window == 0 means no buckets at all, so this width doesn't describe a real bucket.
            return 0;
        }
        /// Every real bucket has a width of at least 1: the branches below return `window`, `grid_step`,
        /// `window_remainder` or `step - window_remainder`, all positive when `window > 0`.
        if (buckets_per_step == 1)
            return (grid_step == 0 || window < grid_step) ? window : grid_step;
        /// Even-indexed bucket #0 is "before split" iff `buckets_per_first_window` is even; odd-indexed buckets are
        /// the opposite side of the split.
        const bool before_split = (buckets_per_first_window % 2 == 0) != odd_bucket;
        return before_split ? (grid_step - window_remainder) : window_remainder;
    }

    /// End-to-end spacing of even- or odd-indexed buckets (how far a bucket's end is from the previous one's). Equals
    /// the bucket width, except for one bucket per step with `window < step`, where ends stay spaced by `grid_step` even
    /// though each bucket is narrower. Static - used once, by the constructor.
    static GridScaleIntervalType bucketStep(bool odd_bucket, GridScaleIntervalType grid_step, GridScaleIntervalType window,
        GridScaleIntervalType window_remainder, size_t buckets_per_step, size_t buckets_per_first_window)
    {
        if (window == 0)
            return 0;
        if (buckets_per_step == 1)
            return grid_step;
        const bool before_split = (buckets_per_first_window % 2 == 0) != odd_bucket;
        return before_split ? (grid_step - window_remainder) : window_remainder;
    }

    /// End timestamp of bucket #0 (the deepest in-range bucket). Static - used once, by the constructor.
    static GridScaleTimestampType firstBucketEnd(GridScaleTimestampType grid_start, GridScaleIntervalType grid_step, GridScaleIntervalType window,
        GridScaleIntervalType window_remainder, size_t buckets_per_step, size_t buckets_per_first_window)
    {
        if (window == 0)
        {
            /// window == 0 means no buckets at all, so there is no bucket #0.
            return grid_start;
        }

        /// Grid timestamp of bucket #0's step. Bucket #0's offset is `-(buckets_per_first_window - 1) <= 0`.
        /// Computed in `Int128` to avoid overflow (this runs once, at construction, so clarity beats speed).
        const Int128 offset = -(static_cast<Int128>(buckets_per_first_window) - 1);
        const Int128 grid_index = (buckets_per_step == 1) ? offset : offset / 2;
        const Int128 grid_timestamp = toInt64(grid_start)
            + grid_index * static_cast<Int64>(grid_step);

        /// For a split step, bucket #0 ends `window_remainder` before the grid timestamp ("before split") iff
        /// `buckets_per_first_window` is even.
        const bool before_split = (buckets_per_step != 1) && (buckets_per_first_window % 2 == 0);
        return static_cast<GridScaleTimestampType>(static_cast<Int64>(
            before_split ? grid_timestamp - static_cast<Int64>(window_remainder) : grid_timestamp));
    }

    /// Width of bucket #0: `even_bucket_width`, shortened when bucket #0's start falls below the smallest
    /// representable timestamp - bucket #0 then covers everything from that minimum up to its end. The
    /// shortened width fits `GridScaleIntervalType`: such clamping implies it is not greater than `window`.
    static GridScaleIntervalType firstBucketWidth(GridScaleIntervalType window, GridScaleIntervalType even_bucket_width, GridScaleTimestampType first_bucket_end)
    {
        if (window == 0)
        {
            /// window == 0 means no buckets at all, so there is no bucket #0.
            return 0;
        }
        /// Every real bucket has a width of at least 1: `even_bucket_width >= 1` (see `bucketWidth`), and
        /// `clamped_width >= 1` because bucket #0's end is always representable (`bucketsPerFirstWindow`
        /// drops the buckets lying entirely below the type minimum).
        const Int128 min_timestamp = std::numeric_limits<Int64>::min();
        const Int128 clamped_width = toInt64(first_bucket_end) - min_timestamp + 1;
        return static_cast<GridScaleIntervalType>(static_cast<Int64>(
            std::min(static_cast<Int128>(even_bucket_width), clamped_width)));
    }

    /// Calculates `all_buckets_time_range`: [start of bucket #0, `grid_end`] converted to the scale of the input columns and
    /// intersected with the range of `TimestampType`. Empty if `window == 0` or no timestamp of the input columns falls into the buckets.
    static BucketTimeRange allBucketsTimeRange(GridScaleIntervalType window, GridScaleTimestampType first_bucket_end,
        GridScaleIntervalType first_bucket_width, GridScaleTimestampType grid_end, Int64 column_to_grid_multiplier)
    {
        if (window == 0)
            return emptyBucketTimeRange();  /// window == 0 means no buckets at all.

        /// The start of bucket #0 is always representable in Int64 (the width is shortened when bucket #0 is clamped
        /// at the type minimum), so `end - (width - 1)` can't overflow.
        const Int64 grid_scale_start_time = toInt64(first_bucket_end) - (static_cast<Int64>(first_bucket_width) - 1);
        const Int64 start_time = std::max(divideRoundingUp(grid_scale_start_time, column_to_grid_multiplier), static_cast<Int64>(min_representable_time));
        const Int64 end_time = std::min(divideRoundingDown(toInt64(grid_end), column_to_grid_multiplier), static_cast<Int64>(max_representable_time));
        if (start_time > end_time)
            return emptyBucketTimeRange();
        return {static_cast<TimestampType>(start_time), static_cast<TimestampType>(end_time)};
    }

    static BucketTimeRange emptyBucketTimeRange()
    {
        return {max_representable_time, min_representable_time};
    }

    /// Integer division by a positive divisor rounding towards negative infinity.
    static constexpr Int64 divideRoundingDown(Int64 value, Int64 divisor)
    {
        const Int64 quotient = value / divisor;
        return ((value % divisor) < 0) ? quotient - 1 : quotient;
    }

    /// Integer division by a positive divisor rounding towards positive infinity.
    static constexpr Int64 divideRoundingUp(Int64 value, Int64 divisor)
    {
        const Int64 quotient = value / divisor;
        return ((value % divisor) > 0) ? quotient + 1 : quotient;
    }

    /// What the batch bucketing kernel (`addSamplesToBucketsImpl`) does with a sample: add it to bucket
    /// `bucket_index`, or skip it (`bucket_index == NO_BUCKET`). Either way `time_range` is a timestamp
    /// range whose samples all share this fate - the bucket's time range for an accepted sample, a range
    /// of rejected timestamps for a skipped one - so the kernel handles the run of consecutive samples
    /// within the range in one go. The classified sample itself is always inside the range.
    struct SampleClass
    {
        size_t bucket_index;
        BucketTimeRange time_range;
    };

    /// The same for a state with raw samples, which keeps a sample whatever its bucket: only whether the sample is accepted, and its `time_range`.
    struct SampleAcceptance
    {
        bool accepted;
        BucketTimeRange time_range;
    };

    /// Classifies a sample by its timestamp from the input columns: the bucket index to add it to (or NO_BUCKET to skip it),
    /// plus its `time_range` for run detection. `ReturnType` selects `SampleClass`, the bucket index alone, or `SampleAcceptance`.
    template <typename ReturnType = SampleClass>
    NO_SANITIZE_UNSIGNED_OVERFLOW
    ALWAYS_INLINE ReturnType classifySample(const TimestampType timestamp) const
    {
        static_assert(std::is_same_v<ReturnType, SampleClass> || std::is_same_v<ReturnType, SampleAcceptance> || std::is_same_v<ReturnType, size_t>);
        constexpr bool return_index = std::is_same_v<ReturnType, size_t>;
        constexpr bool return_acceptance = std::is_same_v<ReturnType, SampleAcceptance>;

        if constexpr (return_acceptance)
        {
            /// Without gaps between the windows every sample inside `all_buckets_time_range` is accepted, so that whole range is one run.
            if (!has_gaps_between_windows && all_buckets_time_range.contains(timestamp))
                return {true, all_buckets_time_range};
        }

        /// The result built from a bucket index (`NO_BUCKET` for a skipped sample) and the range of its run.
        auto from_bucket_index = [](size_t bucket_index, BucketTimeRange time_range)
        {
            if constexpr (return_index)
                return bucket_index;
            else if constexpr (return_acceptance)
                return SampleAcceptance{bucket_index != NO_BUCKET, time_range};
            else
                return SampleClass{bucket_index, time_range};
        };

        /// Samples outside `all_buckets_time_range` are rejected before the conversion to the scale of the grid, which could overflow.
        const Int64 column_time = static_cast<Int64>(timestamp);
        const Int64 buckets_start_time = static_cast<Int64>(all_buckets_time_range.start_time);
        const Int64 buckets_end_time = static_cast<Int64>(all_buckets_time_range.end_time);

        if (column_time > buckets_end_time)
        {
            if (bucket_count == 0)
                return from_bucket_index(NO_BUCKET, {min_representable_time, max_representable_time});  /// A grid without buckets rejects every sample.
            return from_bucket_index(NO_BUCKET, {static_cast<TimestampType>(buckets_end_time + 1), max_representable_time});  /// `buckets_end_time < column_time`, so no overflow
        }

        /// A sample before bucket #0's start is out of window for every grid point (samples older than
        /// the whole grid's windows are a common case). A start clamped to the type minimum rejects
        /// nothing - then every timestamp is in window.
        if (column_time < buckets_start_time)
        {
            if (bucket_count == 0)
                return from_bucket_index(NO_BUCKET, {min_representable_time, max_representable_time});  /// A grid without buckets rejects every sample.
            return from_bucket_index(NO_BUCKET, {min_representable_time, static_cast<TimestampType>(buckets_start_time - 1)});  /// The check passed, so no underflow
        }

        /// The sample is inside `all_buckets_time_range`, which is converted from the scale of the grid, so the multiplication can't overflow.
        const GridScaleTimestampType grid_time{column_time * column_to_grid_multiplier};

        /// All the arithmetic is 64-bit for any grid parameters: a difference of two Int64 timestamps can
        /// overflow Int64, but every value computed here is non-negative and less than 2^64, so UInt64
        /// arithmetic is exact throughout.
        const Int64 ts = toInt64(grid_time);
        const Int64 start = toInt64(grid_start);
        const UInt64 step_u64 = static_cast<UInt64>(grid_step);
        const UInt64 window_u64 = static_cast<UInt64>(window);  /// `window >= 0`, see `checkWindow`
        const UInt64 window_remainder_u64 = static_cast<UInt64>(window_remainder);
        const UInt64 leading_buckets = buckets_per_first_window;  /// >= 1 here: a grid without buckets rejected the sample above

        UInt64 bucket_index = 0;

        if (ts > start)
        {
            /// The sample's grid point is #ceil(offset / step), counted up from grid point #0.
            /// 0 < offset <= end - start, and `step > 0` because `start < end` (see `checkStep`).
            const UInt64 offset = static_cast<UInt64>(ts) - static_cast<UInt64>(start);
            const UInt64 whole_steps = offset / grid_step_divider;
            /// Distance down to the grid timestamp at or below the sample, in [0, step).
            const UInt64 distance_from_grid_point = offset - whole_steps * step_u64;
            /// Distance from the sample up to its grid point, in [0, step).
            const UInt64 distance_to_grid_point = (distance_from_grid_point == 0) ? 0 : (step_u64 - distance_from_grid_point);

            /// A sample out of its grid point's window is out of every window (windows of later grid points
            /// start even higher), and so is everything in its step down to the window's start. Possible only
            /// when `window < step` and the grid point is at or above `start + step`, so the bounds fit Int64.
            if (distance_to_grid_point >= window_u64)
            {
                const Int64 grid_point = ts + static_cast<Int64>(distance_to_grid_point);
                return from_bucket_index(NO_BUCKET, bucketTimeRangeFromGridScale(grid_point - static_cast<Int64>(grid_step) + 1, grid_point - static_cast<Int64>(window)));
            }

            const UInt64 grid_index = whole_steps + (distance_from_grid_point != 0);

            if (window_remainder == 0)
            {
                /// One bucket per step.
                bucket_index = grid_index + leading_buckets - 1;
            }
            else
            {
                /// Each step is split at (grid timestamp - window_remainder): `before_split_point` means
                /// timestamp <= grid timestamp - window_remainder.
                const bool before_split_point = distance_to_grid_point >= window_remainder_u64;
                bucket_index = 2 * grid_index + leading_buckets - 1 - (before_split_point ? 1 : 0);
            }
        }
        else
        {
            /// The sample's grid point is #0, and its bucket is one of the leading buckets: 1 or 2 buckets
            /// per whole step down from bucket #(leading_buckets - 1). The index can't go below 0: a sample
            /// within the window and above the type minimum has its bucket (see `bucketsPerFirstWindow`).
            /// 0 <= offset_below_start < window: samples at or before `start - window` were rejected by the early check.
            const UInt64 offset_below_start = static_cast<UInt64>(start) - static_cast<UInt64>(ts);

            if (step_u64 == 0)
            {
                /// A single-point grid (`start == end`, see `checkStep`) has a single bucket taking everything in window.
                chassert(leading_buckets == 1);
                bucket_index = 0;
            }
            else
            {
                const UInt64 whole_steps_below = offset_below_start / grid_step_divider;
                /// Distance from the sample up to the nearest step-aligned timestamp at or below `start`, in [0, step).
                const UInt64 distance_to_grid_point = offset_below_start - whole_steps_below * step_u64;

                if (window_remainder == 0)
                {
                    bucket_index = leading_buckets - 1 - whole_steps_below;
                }
                else
                {
                    const bool before_split_point = distance_to_grid_point >= window_remainder_u64;
                    bucket_index = leading_buckets - 1 - 2 * whole_steps_below - (before_split_point ? 1 : 0);
                }
            }
        }

        chassert(bucket_index < bucket_count);
        return from_bucket_index(static_cast<size_t>(bucket_index), bucketTimeRange(static_cast<size_t>(bucket_index)));
    }

    /// Returns whether a sample at `timestamp` contributes to some bucket, which is all a state with raw samples needs to know to keep it.
    bool ALWAYS_INLINE isTimestampAccepted(const TimestampType timestamp) const
    {
        return classifySample<SampleAcceptance>(timestamp).accepted;
    }

    /// Returns a half-open range [first, last) of bucket indices that fall in a grid point's window. The range has
    /// `buckets_per_window` buckets, except early windows that are truncated at 0 by the dropped leading buckets.
    [[nodiscard]] std::pair<size_t, size_t> bucketRangeInWindow(size_t grid_index) const
    {
        chassert(grid_index < grid_size);
        const size_t window_begin = grid_index * buckets_per_step;
        const size_t skipped_leading_buckets = buckets_per_window - buckets_per_first_window;
        return {window_begin > skipped_leading_buckets ? window_begin - skipped_leading_buckets : 0, window_begin + buckets_per_first_window};
    }

    /// End timestamp of bucket `bucket_index`: `first_bucket_end` plus the end-spacings (`even/odd_bucket_step`)
    /// of buckets 1..bucket_index. Wrapping unsigned arithmetic: the products can overflow for extreme grids, but the
    /// in-range end is recovered modulo 2^64.
    [[nodiscard]] NO_SANITIZE_UNSIGNED_OVERFLOW
    GridScaleTimestampType ALWAYS_INLINE bucketEnd(size_t bucket_index) const
    {
        chassert(bucket_index < bucket_count);
        const UInt64 num_even_buckets = bucket_index / 2;
        const UInt64 num_odd_buckets = bucket_index - num_even_buckets;
        const UInt64 bucket_end_time = static_cast<UInt64>(toInt64(first_bucket_end))
            + num_odd_buckets * odd_bucket_step + num_even_buckets * even_bucket_step;
        return static_cast<GridScaleTimestampType>(static_cast<Int64>(bucket_end_time));
    }

    /// Returns the closed timestamp range of bucket `bucket_index` with the scale of the input columns.
    ALWAYS_INLINE BucketTimeRange bucketTimeRange(size_t bucket_index) const
    {
        chassert(bucket_index < bucket_count);
        const Int64 end_time = toInt64(bucketEnd(bucket_index));
        const Int64 bucket_width = static_cast<Int64>(bucket_index == 0
            ? first_bucket_width
            : ((bucket_index % 2 != 0) ? odd_bucket_width : even_bucket_width));
        /// `end - (width - 1)` is the bucket's start, which is always representable (`width >= 1`), so the arithmetic can't overflow.
        return bucketTimeRangeFromGridScale(end_time - (bucket_width - 1), end_time);
    }

    /// The two-stacks queue size (see `getStackSizeForTwoStacks`) for a state with raw samples.
    [[nodiscard]] size_t getStackSizeForTwoStacksForRawSamples(std::span<const typename Samples::ChunkPtr> sorted_chunks) const requires raw_samples
    {
        if (sorted_chunks.empty())
            return getStackSizeForTwoStacks(0);

        /// A state with raw samples does not count its populated buckets, because that takes a pass over all the samples.
        /// There are at most as many of them as samples, and they lie between the buckets of the first and the last samples.
        /// The bound errs toward two-stacks, whose cost is bounded, while recompute's grows with the window.
        size_t num_samples = 0;
        for (const auto & chunk : sorted_chunks)
            num_samples += chunk->size();
        size_t max_populated_buckets = std::min(num_samples, bucket_count);

        const size_t first_bucket_index = bucketIndexForTimestamp(sorted_chunks.front()->front().first);
        const size_t last_bucket_index = bucketIndexForTimestamp(sorted_chunks.back()->back().first);
        chassert(first_bucket_index != NO_BUCKET && last_bucket_index != NO_BUCKET && first_bucket_index <= last_bucket_index);
        max_populated_buckets = std::min(max_populated_buckets, last_bucket_index - first_bucket_index + 1);

        return getStackSizeForTwoStacks(max_populated_buckets);
    }

    /// Throws if the sorted samples of a deserialized state are outside the buckets: `add` skips such samples, so a valid state has none.
    void checkRawSamplesBelongToBuckets(std::span<const typename Samples::ChunkPtr> sorted_chunks) const requires raw_samples
    {
        if (sorted_chunks.empty())
            return;

        auto check_sample_belongs_to_bucket = [this](TimestampType timestamp)
        {
            if (bucketIndexForTimestamp(timestamp) == NO_BUCKET)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Cannot deserialize data: timestamp {} is outside every bucket", static_cast<Int64>(timestamp));
        };

        /// Only the first and the last samples are checked, because checking the samples between them would take
        /// a pass over all the samples. A sample in a gap between windows is skipped when the state is read.
        check_sample_belongs_to_bucket(sorted_chunks.front()->front().first);
        check_sample_belongs_to_bucket(sorted_chunks.back()->back().first);
    }

    /// Chooses the two-stacks queue size for a sliding aggregator with a non-invertible `SlidingSum`, 0 for the recompute strategy.
    /// The enable threshold is compared to the average number of populated buckets per window (not the dense
    /// maximum), so sparse data stays on the cheaper recompute path; the hard cap still forces two-stacks
    /// for large windows, where a low average can hide a locally dense window.
    [[nodiscard]] size_t getStackSizeForTwoStacks(size_t num_populated_buckets) const
    {
        if constexpr (requires { Traits::AVG_POPULATED_BPW_TO_ENABLE_TWO_STACKS; Traits::BPW_TO_FORCE_TWO_STACKS; })
        {
            const size_t avg_buckets_in_window = bucket_count
                ? static_cast<size_t>(static_cast<double>(buckets_per_window) * static_cast<double>(num_populated_buckets)
                    / static_cast<double>(bucket_count))
                : 0;
            const bool use_two_stacks = avg_buckets_in_window >= Traits::AVG_POPULATED_BPW_TO_ENABLE_TWO_STACKS
                || buckets_per_window >= Traits::BPW_TO_FORCE_TWO_STACKS;
            /// Reserve at most `buckets_per_window`, but capped by `num_populated_buckets` - else a huge window
            /// (forced onto two-stacks by the hard cap) would `reserve(~INT64_MAX)` and fail to allocate.
            return use_two_stacks ? std::min(buckets_per_window, num_populated_buckets) : 0;
        }
        else
        {
            return 0;
        }
    }

    static const State * data(ConstAggregateDataPtr __restrict place)
    {
        return reinterpret_cast<const State *>(place);
    }

    static State * data(AggregateDataPtr __restrict place)
    {
        return reinterpret_cast<State *>(place);
    }

    /// The loops below serve the grid buckets of both kinds (see the contract of `GridBucketHistograms`).

    template <typename GridBuckets>
    static void mergeGridBuckets(GridBuckets & buckets, const GridBuckets & rhs_buckets)
    {
        buckets.reserve(rhs_buckets.size());
        for (const auto & rhs_bucket : rhs_buckets)
        {
            auto & bucket = buckets[rhs_bucket.getKey()];
            bucket.merge(rhs_bucket.getMapped());
        }
    }

    template <typename GridBuckets>
    static void serializeGridBuckets(const GridBuckets & buckets, WriteBuffer & buf)
    {
        for (const auto & entry : buckets)
        {
            writeBinaryLittleEndian(entry.getKey(), buf);
            entry.getMapped().serialize(buf);
        }
    }

    /// Reads the number of the grid buckets of one kind in a serialized state.
    size_t readGridBucketsSize(ReadBuffer & buf) const
    {
        size_t buckets_size = 0;
        readBinaryLittleEndian(buckets_size, buf);

        if (buckets_size > bucket_count)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize data with more buckets than expected");

        return buckets_size;
    }

    template <typename GridBuckets>
    void deserializeGridBuckets(GridBuckets & buckets, size_t buckets_size, ReadBuffer & buf) const
    {
        /// `bucket_count` is derived from the function parameters and a huge window makes it enormous, so the
        /// number of buckets is only reserved up to a bound and the map grows while the buckets are read. That way
        /// a corrupted count fails with an end-of-buffer error instead of allocating memory for the claimed number.
        buckets.reserve(std::min(buckets_size, MAX_BUCKETS_TO_RESERVE));

        for (size_t i = 0; i < buckets_size; ++i)
        {
            size_t bucket_index = 0;
            readBinaryLittleEndian(bucket_index, buf);

            if (bucket_index >= bucket_count)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot deserialize data with index {} greater than bucket count {}", bucket_index, bucket_count);

            auto & bucket = buckets[bucket_index];
            bucket.deserialize(buf);

            /// Validate that each deserialized sample falls into this bucket's timestamp range.
            bucket.checkTimestampsInRange(bucketTimeRange(bucket_index));
        }
    }

    static auto & getOrCreateHistograms(State & state)
    {
        if (!state.histograms)
            state.histograms = std::make_unique<GridBucketsHistograms>();
        return *state.histograms;
    }

    /// Adds the histogram samples of the rows `[row_begin, row_end)` of the `histograms` argument to their grid buckets. The rows
    /// are selected by the flags, as in `addExtraArguments`.
    void addHistograms(State & state, const ColumnArray & histograms, size_t row_begin, size_t row_end,
        const UInt8 * flags, bool flag_value_to_include) const
    {
        const auto & tuple = typeid_cast<const ColumnTuple &>(histograms.getData());
        const TimestampType * const timestamps = typeid_cast<const TimestampColumnType &>(
            tuple.getColumn(TimeSeriesHistogramsColumns::getTimestampPosition())).getData().data();
        /// Built at the first sample of a grid bucket: the view checks the types of the elements, needless for rows without such samples.
        std::optional<TimeSeriesHistogramPayloadColumnsView> payloads;

        for (size_t row = row_begin; row < row_end; ++row)
        {
            if (flags && ((flags[row] != 0) != flag_value_to_include))
                continue;

            const size_t samples_begin = histograms.getOffset(row);
            const size_t samples_end = histograms.getOffsets()[row];
            size_t pos = samples_begin;
            while (pos < samples_end)
            {
                const SampleClass sample_class = classifySample(timestamps[pos]);
                const size_t run = scanSamplesInRange(timestamps + pos, samples_end - pos, sample_class.time_range);
                /// The classified sample is inside its own range, so `run >= 1`; `max` only guards against an infinite loop.
                const size_t count = std::max<size_t>(run, static_cast<size_t>(1));
                if (sample_class.bucket_index != NO_BUCKET)
                {
                    if (!payloads)
                        payloads.emplace(makeTimeSeriesHistogramPayloadColumnsViewFromStoredTuple(tuple));
                    const HistogramsSource source{.payloads = *payloads, .timestamps = timestamps};
                    getOrCreateHistograms(state)[sample_class.bucket_index].addMany(source, pos, count);
                }
                pos += count;
            }
        }
    }

    void ALWAYS_INLINE add(AggregateDataPtr __restrict place, TimestampType timestamp, ValueType value) const
    {
        if constexpr (raw_samples)
        {
            if (isTimestampAccepted(timestamp))
                data(place)->samples.add(timestamp, value);
        }
        else
        {
            const size_t bucket_index = bucketIndexForTimestamp(timestamp);
            if (bucket_index != NO_BUCKET)
                data(place)->samples[bucket_index].add(timestamp, value);
        }
    }

    static constexpr ALWAYS_INLINE Int64 toInt64(GridScaleTimestampType timestamp)
    {
        return static_cast<Int64>(timestamp);
    }

    /// Converts a closed range of grid timestamps to the scale of the input columns: `ceil(min / multiplier) <= sample <= floor(max / multiplier)`,
    /// with the bounds clamped to `TimestampType`. The samples inside the range are the same.
    ALWAYS_INLINE BucketTimeRange bucketTimeRangeFromGridScale(Int64 grid_scale_min_time, Int64 grid_scale_max_time) const
    {
        Int64 min_time = grid_scale_min_time;
        Int64 max_time = grid_scale_max_time;
        if (column_to_grid_multiplier != 1)
        {
            min_time = divideByColumnToGridMultiplierRoundingUp(grid_scale_min_time);
            max_time = divideByColumnToGridMultiplierRoundingDown(grid_scale_max_time);
        }
        constexpr Int64 min_representable = static_cast<Int64>(min_representable_time);
        constexpr Int64 max_representable = static_cast<Int64>(max_representable_time);
        return {static_cast<TimestampType>(std::clamp(min_time, min_representable, max_representable)),
                static_cast<TimestampType>(std::clamp(max_time, min_representable, max_representable))};
    }

    /// Divides a timestamp of the grid by `column_to_grid_multiplier` rounding towards negative infinity.
    [[nodiscard]] ALWAYS_INLINE Int64 divideByColumnToGridMultiplierRoundingDown(Int64 value) const
    {
        const Int64 quotient = value / column_to_grid_divider;   /// Rounds towards zero.
        const Int64 remainder = value - quotient * column_to_grid_multiplier;
        return (remainder < 0) ? quotient - 1 : quotient;
    }

    /// Divides a timestamp of the grid by `column_to_grid_multiplier` rounding towards positive infinity.
    [[nodiscard]] ALWAYS_INLINE Int64 divideByColumnToGridMultiplierRoundingUp(Int64 value) const
    {
        const Int64 quotient = value / column_to_grid_divider;   /// Rounds towards zero.
        const Int64 remainder = value - quotient * column_to_grid_multiplier;
        return (remainder > 0) ? quotient + 1 : quotient;
    }

    /// The smallest and the largest timestamps representable in the input columns.
    static constexpr TimestampType min_representable_time = timeSeriesMinRepresentableTime<TimestampType>();
    static constexpr TimestampType max_representable_time = timeSeriesMaxRepresentableTime<TimestampType>();

    /// Returns the number of leading samples of `timestamps[0, count)` (timestamps from the input columns) with timestamps in `range`.
    /// Checked in blocks so that the loop vectorizes; the samples of a partial block are re-checked one by one.
    ALWAYS_INLINE size_t scanSamplesInRange(const TimestampType * __restrict timestamps, size_t count, const BucketTimeRange & range) const
    {
        /// The bounds are converted to Int64 once, outside the loops: comparing `Decimal` values per sample would call
        /// out-of-line comparison operators and prevent vectorization.
        const Int64 lo = static_cast<Int64>(range.start_time);
        const Int64 hi = static_cast<Int64>(range.end_time);

        constexpr size_t block_size = 16;
        size_t scanned = 0;
        while (scanned + block_size <= count)
        {
            UInt8 all_in_range = 1;
            for (size_t j = 0; j < block_size; ++j)
            {
                const Int64 timestamp = static_cast<Int64>(timestamps[scanned + j]);
                all_in_range &= static_cast<UInt8>(timestamp >= lo) & static_cast<UInt8>(timestamp <= hi);
            }
            if (!all_in_range)
                break;
            scanned += block_size;
        }
        while (scanned < count)
        {
            const Int64 timestamp = static_cast<Int64>(timestamps[scanned]);
            if (!(timestamp >= lo && timestamp <= hi))
                break;
            ++scanned;
        }
        return scanned;
    }

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(void NO_INLINE),
    addSamplesToBucketsImpl,
    MULTITARGET_FUNCTION_BODY((State * __restrict state,
        const TimestampType * __restrict timestamps,
        const ValueType * __restrict values,
        size_t row_begin,
        size_t row_end) const /// NOLINT
    {
        size_t i = row_begin;
        while (i < row_end)
        {
            const auto sample_class = classifySample<std::conditional_t<raw_samples, SampleAcceptance, SampleClass>>(timestamps[i]);
            const size_t run = scanSamplesInRange(timestamps + i, row_end - i, sample_class.time_range);
            /// The classified sample is inside its own range, so `run >= 1`; `max` only guards
            /// against an infinite loop.
            const size_t count = std::max<size_t>(run, static_cast<size_t>(1));
            if constexpr (raw_samples)
            {
                if (sample_class.accepted)
                    state->samples.addMany(timestamps + i, values + i, count);
            }
            else if (sample_class.bucket_index != NO_BUCKET)
                state->samples[sample_class.bucket_index].addMany(timestamps + i, values + i, count);
            i += count;
        }
    })
    )

    /// Entry point of the batch add path; `flags == nullptr` means every sample is included.
    /// Flagged samples (a NULL map of a `Nullable` value column or a `-If` condition) stay on the
    /// plain per-sample path.
    template <bool flag_value_to_include>
    void addSamples(AggregateDataPtr __restrict place,
        const TimestampType * __restrict timestamps,
        const ValueType * __restrict values,
        const UInt8 * __restrict flags,
        size_t row_begin,
        size_t row_end) const
    {
        if (flags)
        {
            for (size_t i = row_begin; i < row_end; ++i)
                if (!flags || (flags[i] != 0) == flag_value_to_include)
                    add(place, timestamps[i], values[i]);
            return;
        }

        State * state = data(place);

#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addSamplesToBucketsImpl_x86_64_v4(state, timestamps, values, row_begin, row_end);
            return;
        }
#endif
        addSamplesToBucketsImpl(state, timestamps, values, row_begin, row_end);
    }

    void addMany(AggregateDataPtr __restrict place, const TimestampType * __restrict timestamp_ptr, const ValueType * __restrict value_ptr, size_t start, size_t end) const
    {
        addSamples<true>(place, timestamp_ptr, value_ptr, nullptr, start, end);
    }

    void addManyNotNull(AggregateDataPtr __restrict place, const TimestampType * __restrict timestamp_ptr, const ValueType * __restrict value_ptr, const UInt8 * __restrict null_map, size_t start, size_t end) const
    {
        addSamples<false>(place, timestamp_ptr, value_ptr, null_map, start, end);
    }

    void addManyConditional(AggregateDataPtr __restrict place, const TimestampType * __restrict timestamp_ptr, const ValueType * __restrict value_ptr, const UInt8 * __restrict condition_map, size_t start, size_t end) const
    {
        addSamples<true>(place, timestamp_ptr, value_ptr, condition_map, start, end);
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
        derived().addExtraArguments(row_begin, row_end, place, extraArgumentColumns(columns), flags_data, flag_value_to_include);

        if constexpr (takes_histograms)
        {
            /// The form `(samples, histograms)` passes the float samples as one array of pairs, so only this add path gets histograms.
            if (has_histograms_argument)
                addHistograms(*data(place), typeid_cast<const ColumnArray &>(*extraArgumentColumns(columns)[HISTOGRAMS_ARGUMENT]),
                    row_begin, row_end, flags_data, flag_value_to_include);
        }

        if (!array_of_pairs_argument && !array_arguments)
        {
            /// Each row holds a single sample.
            const TimestampType * timestamp_data = typeid_cast<const TimestampColumnType &>(*columns[0]).getData().data();
            const ValueType * value_data = typeid_cast<const ValueColumnType &>(*columns[1]).getData().data();

            if (!flags_data)
                addMany(place, timestamp_data, value_data, row_begin, row_end);
            else if constexpr (flag_value_to_include)
                addManyConditional(place, timestamp_data, value_data, flags_data, row_begin, row_end);
            else
                addManyNotNull(place, timestamp_data, value_data, flags_data, row_begin, row_end);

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

        if (!flags_data)
        {
            checkSeriesSizes(row_begin, row_end, timestamp_offsets, value_offsets);

            /// No row is skipped, so the samples of all the rows are stored contiguously and are added
            /// in a single call, which lets the vectorized kernel work on the whole batch.
            const size_t samples_count = (row_end == 0 ? 0 : timestamp_offsets[static_cast<ssize_t>(row_end) - 1]) - previous_timestamp_offset;
            addMany(place, timestamp_data + previous_timestamp_offset, value_data + previous_value_offset, 0, samples_count);
            return;
        }

        for (size_t i = row_begin; i < row_end; ++i)
        {
            const size_t timestamp_array_size = timestamp_offsets[i] - previous_timestamp_offset;
            const size_t value_array_size = value_offsets[i] - previous_value_offset;

            /// A flag is per row, and each row holds a whole series
            if ((flags_data[i] != 0) == flag_value_to_include)
            {
                /// Check that timestamp and value arrays have the same size for the selected rows
                if (timestamp_array_size != value_array_size)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Timestamp and value arrays have different sizes at row {} : {} and {}",
                        i, timestamp_array_size, value_array_size);

                addMany(place, timestamp_data + previous_timestamp_offset, value_data + previous_value_offset, 0, timestamp_array_size);
            }

            previous_timestamp_offset = timestamp_offsets[i];
            previous_value_offset = value_offsets[i];
        }
    }

    /// Checks that the timestamp array and the value array have the same size in each row.
    static void checkSeriesSizes(size_t row_begin, size_t row_end,
        const ColumnArray::Offset * timestamp_offsets, const ColumnArray::Offset * value_offsets)
    {
        size_t previous_timestamp_offset = (row_begin == 0 ? 0 : timestamp_offsets[static_cast<ssize_t>(row_begin) - 1]);
        size_t previous_value_offset = (row_begin == 0 ? 0 : value_offsets[static_cast<ssize_t>(row_begin) - 1]);

        for (size_t i = row_begin; i < row_end; ++i)
        {
            const size_t timestamp_array_size = timestamp_offsets[i] - previous_timestamp_offset;
            const size_t value_array_size = value_offsets[i] - previous_value_offset;

            if (timestamp_array_size != value_array_size)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Timestamp and value arrays have different sizes at row {} : {} and {}",
                    i, timestamp_array_size, value_array_size);

            previous_timestamp_offset = timestamp_offsets[i];
            previous_value_offset = value_offsets[i];
        }
    }

    const FunctionImpl & derived() const
    {
        return static_cast<const FunctionImpl &>(*this);
    }

    /// Drops buckets that have left grid point `grid_index`'s window from the front of the sliding `aggregator`. A bucket
    /// is out of window once all its samples are at or before the cutoff `grid_timestamp - window`; window-aligned
    /// buckets are fully in or out, so the bucket's latest timestamp decides.
    template <typename Aggregator>
    void removeOutOfWindow(Aggregator & aggregator, size_t grid_index) const
    {
        /// A cutoff below the smallest representable timestamp can't drop anything and is skipped;
        /// the check is rearranged as `grid_timestamp >= min_timestamp + window` so that neither side can overflow.
        chassert(grid_index < grid_size);
        static constexpr Int64 min_timestamp = std::numeric_limits<Int64>::min();
        const Int64 grid_timestamp = toInt64(getGridPoint(grid_index));
        if (grid_timestamp >= min_timestamp + static_cast<Int64>(window))
            aggregator.removeBefore(static_cast<GridScaleTimestampType>(grid_timestamp - static_cast<Int64>(window)));
    }

};

}
