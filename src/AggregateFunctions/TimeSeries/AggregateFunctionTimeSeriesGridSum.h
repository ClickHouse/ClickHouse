#pragma once

#include <optional>
#include <utility>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeSeriesHistogramGridWriter.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Core/TimeSeries/TimeSeriesFloatHistogramKahanSum.h>
#include <Core/TimeSeries/TimeSeriesHistogramAccumulator.h>
#include <Core/TimeSeries/TimeSeriesHistogramBuckets.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

/// The float values at a grid point of `timeSeriesGridSum` and `timeSeriesGridAvg`: their sum and their number, as `sumForEach` and
/// `avgForEach` compute them, so that a float result doesn't depend on whether the grids have histograms.
struct TimeSeriesGridFloatSum
{
    Float64 sum = 0;
    UInt64 count = 0;

    void add(Float64 value)
    {
        sum += value;
        ++count;
    }

    void merge(const TimeSeriesGridFloatSum & other)
    {
        sum += other.sum;
        count += other.count;
    }
};


/// The native histograms at a grid point of `timeSeriesGridSum`, PromQL's `sum` of histograms: their sum by
/// TimeSeriesFloatHistogramKahanSum with the empty buckets removed. A mix of histograms with custom buckets and with exponential buckets
/// has no sum.
class TimeSeriesGridHistogramSum
{
public:
    using View = TimeSeriesHistogramPayloadColumnsView;

    [[nodiscard]] bool empty() const { return !sum; }

    void add(const View & view, size_t row)
    {
        if (incompatible)
            return;
        if (!sum)
        {
            sum.emplace(view, row);
            return;
        }
        if (sum->usesCustomBuckets() != TimeSeriesHistogramBuckets::isCustomBuckets(view.schema.getData()[row]))
        {
            incompatible = true;
            return;
        }
        sum->add(view, row);
    }

    void merge(const TimeSeriesGridHistogramSum & other)
    {
        if (!other.sum)
            return;
        if (!sum)
        {
            *this = other;
            return;
        }
        if (incompatible || other.incompatible || (sum->usesCustomBuckets() != other.sum->usesCustomBuckets()))
        {
            incompatible = true;
            return;
        }
        sum->add(*other.sum);
    }

    /// Writes the sum to `result`; returns false if there is none.
    [[nodiscard]] bool getResult(TimeSeriesHistogramAccumulator & result) const
    {
        if (!sum || incompatible)
            return false;
        sum->getResult(result);
        result.compact();
        return true;
    }

    void serialize(WriteBuffer & buf) const
    {
        writeBinaryLittleEndian(UInt8{sum.has_value()}, buf);
        if (!sum)
            return;
        writeBinaryLittleEndian(UInt8{incompatible}, buf);
        sum->serialize(buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        if (!readFlag(buf))
            return;
        incompatible = readFlag(buf);
        sum = TimeSeriesFloatHistogramKahanSum::deserialize(buf);
    }

private:
    static bool readFlag(ReadBuffer & buf)
    {
        UInt8 flag = 0;
        readBinaryLittleEndian(flag, buf);
        return flag != 0;
    }

    std::optional<TimeSeriesFloatHistogramKahanSum> sum;
    bool incompatible = false;
};


/// The native histograms at a grid point of `timeSeriesGridAvg`, PromQL's `avg` of histograms: their sum as in
/// TimeSeriesGridHistogramSum divided by their number, or, once that sum would have an infinite field (an observation of +Inf is
/// enough), their incremental mean. A merge of two means weights them by their numbers.
class TimeSeriesGridHistogramMean
{
public:
    using View = TimeSeriesHistogramPayloadColumnsView;

    [[nodiscard]] bool empty() const { return !value; }

    void add(const View & view, size_t row)
    {
        if (incompatible)
            return;
        if (!value)
        {
            value.emplace(view, row);
            count = 1;
            return;
        }
        if (value->usesCustomBuckets() != TimeSeriesHistogramBuckets::isCustomBuckets(view.schema.getData()[row]))
        {
            incompatible = true;
            return;
        }

        ++count;
        const Float64 new_count = static_cast<Float64>(count);
        if (!incremental)
        {
            /// The sum is kept as long as nothing of it overflows, so the addition goes to a copy.
            TimeSeriesFloatHistogramKahanSum sum = *value;
            sum.add(view, row);
            if (!sum.hasOverflow())
            {
                value = std::move(sum);
                return;
            }
            switchToMean(new_count - 1);
        }

        TimeSeriesFloatHistogramKahanSum added{view, row};
        added.divide(new_count);
        addToMean((new_count - 1) / new_count, added);
    }

    void merge(const TimeSeriesGridHistogramMean & other)
    {
        if (!other.value)
            return;
        if (!value)
        {
            *this = other;
            return;
        }
        if (incompatible || other.incompatible || (value->usesCustomBuckets() != other.value->usesCustomBuckets()))
        {
            incompatible = true;
            return;
        }

        const Float64 total_count = static_cast<Float64>(count + other.count);
        if (!incremental && !other.incremental)
        {
            TimeSeriesFloatHistogramKahanSum sum = *value;
            sum.add(*other.value);
            if (!sum.hasOverflow())
            {
                value = std::move(sum);
                count += other.count;
                return;
            }
        }
        if (!incremental)
            switchToMean(static_cast<Float64>(count));

        /// The share of `other` in the mean: its sum divided by the total number, as a single histogram added by `add`.
        TimeSeriesFloatHistogramKahanSum added = *other.value;
        if (other.incremental)
            added.multiply(static_cast<Float64>(other.count) / total_count);
        else
            added.divide(total_count);
        addToMean(static_cast<Float64>(count) / total_count, added);
        count += other.count;
    }

    /// Writes the mean to `result`; returns false if there is none.
    [[nodiscard]] bool getResult(TimeSeriesHistogramAccumulator & result) const
    {
        if (!value || incompatible)
            return false;
        if (incremental)
        {
            value->getResult(result);
        }
        else
        {
            /// The compensation terms are divided before they are added: dividing the compensated sum differs in the last bits.
            TimeSeriesFloatHistogramKahanSum mean = *value;
            mean.divide(static_cast<Float64>(count));
            mean.getResult(result);
        }
        result.compact();
        return true;
    }

    void serialize(WriteBuffer & buf) const
    {
        writeVarUInt(count, buf);
        if (count == 0)
            return;
        writeBinaryLittleEndian(UInt8{incompatible}, buf);
        writeBinaryLittleEndian(UInt8{incremental}, buf);
        value->serialize(buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        readVarUInt(count, buf);
        if (count == 0)
            return;
        incompatible = readFlag(buf);
        incremental = readFlag(buf);
        value = TimeSeriesFloatHistogramKahanSum::deserialize(buf);
    }

private:
    static bool readFlag(ReadBuffer & buf)
    {
        UInt8 flag = 0;
        readBinaryLittleEndian(flag, buf);
        return flag != 0;
    }

    /// Turns the sum of `summed_count` histograms into their mean.
    void switchToMean(Float64 summed_count)
    {
        incremental = true;
        value->divide(summed_count);
    }

    /// `mean = mean * weight + added`, Prometheus's step of the incremental mean.
    void addToMean(Float64 weight, const TimeSeriesFloatHistogramKahanSum & added)
    {
        value->multiply(weight);
        value->add(added);
    }

    /// The sum of the histograms, or their mean once `incremental`.
    std::optional<TimeSeriesFloatHistogramKahanSum> value;
    UInt64 count = 0;
    bool incremental = false;
    bool incompatible = false;
};


/// The state of `timeSeriesGridSum` and `timeSeriesGridAvg`: the floats and the histograms of each grid point, each array allocated by
/// the first row with a sample of its kind.
template <typename HistogramAggregate>
struct AggregateFunctionTimeSeriesGridSumData
{
    /// The number of grid points: the size of the first non-empty array added, 0 until then.
    size_t grid_size = 0;
    VectorWithMemoryTracking<TimeSeriesGridFloatSum> floats;
    VectorWithMemoryTracking<HistogramAggregate> histograms;
};


/// timeSeriesGridSum(values, histograms) and timeSeriesGridAvg(values, histograms): the element-wise sum or mean of the grids of
/// several time series, the rows, each grid in the two columns of a vector grid with histograms (see
/// StoreMethod::VECTOR_GRID_WITH_HISTOGRAMS); PromQL's aggregation operators `sum` and `avg`. The result is a grid of the same shape.
/// A grid point where the series have both floats and histograms has no result, as in PromQL. `Traits` gives the operator:
/// - `name`,
/// - `HistogramAggregate`, the histograms of a grid point: `empty()`, `add(view, row)`, `merge(other)`, `getResult(result)` returning
///   false where there is no result, `serialize(buf)` and `deserialize(buf)`,
/// - `floatResult(TimeSeriesGridFloatSum)`, the result of the floats of a grid point having some.
template <typename Traits>
class AggregateFunctionTimeSeriesGridSum final
    : public IAggregateFunctionDataHelper<
          AggregateFunctionTimeSeriesGridSumData<typename Traits::HistogramAggregate>,
          AggregateFunctionTimeSeriesGridSum<Traits>>
{
public:
    using HistogramAggregate = typename Traits::HistogramAggregate;
    using Data = AggregateFunctionTimeSeriesGridSumData<HistogramAggregate>;
    using Base = IAggregateFunctionDataHelper<Data, AggregateFunctionTimeSeriesGridSum<Traits>>;

    /// A grid point of the result is a float sum or a histogram computed here.
    using ResultType = AggregateFunctionTimeSeriesFloatOrHistogramResult<Float64>;
    using ResultWriter = AggregateFunctionTimeSeriesResultWriter<ResultType>;

    static constexpr UInt8 FORMAT_VERSION = 1;

    explicit AggregateFunctionTimeSeriesGridSum(const DataTypes & argument_types_)
        : Base(argument_types_, {}, ResultWriter::createResultType())
    {
    }

    [[nodiscard]] String getName() const override { return Traits::name; }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        auto & state = this->data(place);

        const auto & values_column = assert_cast<const ColumnArray &>(*columns[0]);
        const size_t values_begin = values_column.getOffsets()[static_cast<ssize_t>(row_num) - 1];
        const size_t num_values = values_column.getOffsets()[row_num] - values_begin;
        if (num_values != 0)
        {
            setGridSize(state, num_values);
            if (state.floats.empty())
                state.floats.resize(state.grid_size);
            const auto & values = assert_cast<const ColumnNullable &>(values_column.getData());
            const auto & values_data = assert_cast<const ColumnFloat64 &>(values.getNestedColumn()).getData();
            const UInt8 * const null_map = values.getNullMapRawDataOrZeros();
            for (size_t i = 0; i != num_values; ++i)
            {
                if (!null_map[values_begin + i])
                    state.floats[i].add(values_data[values_begin + i]);
            }
        }

        const auto & histograms_column = assert_cast<const ColumnArray &>(*columns[1]);
        const size_t histograms_begin = histograms_column.getOffsets()[static_cast<ssize_t>(row_num) - 1];
        const size_t num_histograms = histograms_column.getOffsets()[row_num] - histograms_begin;
        if (num_histograms != 0)
        {
            setGridSize(state, num_histograms);
            if (state.histograms.empty())
                state.histograms.resize(state.grid_size);
            const auto & elements = assert_cast<const ColumnNullable &>(histograms_column.getData());
            const auto histograms
                = makeTimeSeriesHistogramPayloadColumnsViewFromPayloadTuple(assert_cast<const ColumnTuple &>(elements.getNestedColumn()));
            for (size_t i = 0; i != num_histograms; ++i)
            {
                if (!elements.isNullAt(histograms_begin + i))
                    state.histograms[i].add(histograms, histograms_begin + i);
            }
        }
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        const auto & rhs_state = this->data(rhs);
        if (rhs_state.grid_size == 0)
            return;
        auto & state = this->data(place);
        setGridSize(state, rhs_state.grid_size);

        if (!rhs_state.floats.empty())
        {
            if (state.floats.empty())
                state.floats.resize(state.grid_size);
            for (size_t i = 0; i != state.grid_size; ++i)
                state.floats[i].merge(rhs_state.floats[i]);
        }
        if (!rhs_state.histograms.empty())
        {
            if (state.histograms.empty())
                state.histograms.resize(state.grid_size);
            for (size_t i = 0; i != state.grid_size; ++i)
                state.histograms[i].merge(rhs_state.histograms[i]);
        }
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        const auto & state = this->data(place);
        writeBinaryLittleEndian(FORMAT_VERSION, buf);
        writeVarUInt(state.grid_size, buf);
        writeBinaryLittleEndian(UInt8{!state.floats.empty()}, buf);
        for (const TimeSeriesGridFloatSum & point : state.floats)
        {
            writeBinaryLittleEndian(point.sum, buf);
            writeVarUInt(point.count, buf);
        }
        writeBinaryLittleEndian(UInt8{!state.histograms.empty()}, buf);
        for (const HistogramAggregate & point : state.histograms)
            point.serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        UInt8 format_version = 0;
        readBinaryLittleEndian(format_version, buf);
        if (format_version != FORMAT_VERSION)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Cannot deserialize the state of aggregate function {}: expected format version {}, got {}",
                getName(), UInt32{FORMAT_VERSION}, UInt32{format_version});

        auto & state = this->data(place);
        readVarUInt(state.grid_size, buf);
        /// The grid size is untrusted, so the points are read one by one: corrupted data ends with an end-of-buffer error instead of a
        /// huge allocation.
        if (readFlag(buf))
        {
            for (size_t i = 0; i != state.grid_size; ++i)
            {
                TimeSeriesGridFloatSum & point = state.floats.emplace_back();
                readBinaryLittleEndian(point.sum, buf);
                readVarUInt(point.count, buf);
            }
        }
        if (readFlag(buf))
        {
            for (size_t i = 0; i != state.grid_size; ++i)
                state.histograms.emplace_back().deserialize(buf);
        }
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        const auto & state = this->data(place);
        ResultWriter writer{to, state.grid_size};
        writer.addRow();
        TimeSeriesHistogramAccumulator result;
        for (size_t i = 0; i != state.grid_size; ++i)
        {
            const bool has_floats = !state.floats.empty() && (state.floats[i].count != 0);
            const bool has_histograms = !state.histograms.empty() && !state.histograms[i].empty();

            std::optional<ResultType> point_result;
            /// PromQL can't aggregate floats with histograms, the grid point gets neither.
            if (has_floats && !has_histograms)
                point_result = ResultType{Traits::floatResult(state.floats[i])};
            else if (has_histograms && !has_floats && state.histograms[i].getResult(result))
                point_result = ResultType{&std::as_const(result).get()};
            writer.store(i, point_result);
        }
        writer.finishRow();
    }

private:
    static bool readFlag(ReadBuffer & buf)
    {
        UInt8 flag = 0;
        readBinaryLittleEndian(flag, buf);
        return flag != 0;
    }

    /// Sets the grid size of `state` to `grid_size`, or checks that it is `grid_size` already.
    void setGridSize(Data & state, size_t grid_size) const
    {
        if (state.grid_size == 0)
            state.grid_size = grid_size;
        else if (state.grid_size != grid_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Aggregate function {} requires all non-empty `values` and `histograms` arrays to have the same size, got {} and {}",
                getName(), state.grid_size, grid_size);
    }
};


struct AggregateFunctionTimeSeriesGridSumTraits
{
    static constexpr auto name = "timeSeriesGridSum";
    using HistogramAggregate = TimeSeriesGridHistogramSum;
    static Float64 floatResult(const TimeSeriesGridFloatSum & point) { return point.sum; }
};

struct AggregateFunctionTimeSeriesGridAvgTraits
{
    static constexpr auto name = "timeSeriesGridAvg";
    using HistogramAggregate = TimeSeriesGridHistogramMean;
    static Float64 floatResult(const TimeSeriesGridFloatSum & point) { return point.sum / static_cast<Float64>(point.count); }
};

}
