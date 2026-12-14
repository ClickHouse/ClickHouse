#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Core/DecimalFunctions.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramCounterResetRule.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <limits>
#include <tuple>


namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
    Int64 toTicks(UInt32 timestamp) { return static_cast<Int64>(timestamp); }
    Int64 toTicks(DateTime64 timestamp) { return timestamp.value; }
}

/// `timeSeriesDownsampleSortedArray(sorted_samples, interval)` keeps the last sample of each interval
/// `(k * interval, (k + 1) * interval]` counted from the Unix epoch, as the deduplication of VictoriaMetrics does:
/// https://github.com/VictoriaMetrics/VictoriaMetrics/blob/eeff96204e1a26f5a797f8b4523fa2ec30ccfd96/lib/storage/dedup.go#L35-L41
/// The samples are passed as for `timeSeriesSliceSortedArray`.
/// The `TTL` rules generated for the `samples_downsampling_periods` setting of a `TimeSeries` table use it.
class FunctionTimeSeriesDownsampleSortedArray final : public IFunction
{
public:
    static constexpr auto name = "timeSeriesDownsampleSortedArray";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionTimeSeriesDownsampleSortedArray>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        const auto & samples_type = arguments[0].type;
        const auto * array_type = typeid_cast<const DataTypeArray *>(samples_type.get());
        const auto * tuple_type = array_type ? typeid_cast<const DataTypeTuple *>(array_type->getNestedType().get()) : nullptr;
        if (!tuple_type || tuple_type->getElements().empty())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument #1 (sorted_samples) of function {} has wrong type {}, it must be Array(Tuple(timestamp, ...))",
                name, samples_type->getName());

        const auto & timestamp_type = tuple_type->getElements()[0];
        if (!(isDateTimeOrDateTime64(timestamp_type) || isUInt32(timestamp_type)))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument #1 (sorted_samples) of function {} has wrong type {}, the type of the timestamps must be DateTime64 or DateTime or UInt32",
                name, samples_type->getName());

        if (!isNativeInteger(arguments[1].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Argument #2 (interval) of function {} has wrong type {}, it must be an integer number of seconds",
                name, arguments[1].type->getName());

        if (!arguments[1].column || !isColumnConst(*arguments[1].column))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #2 (interval) of function {} must be a constant", name);

        /// A wrong interval is reported when the query is analyzed.
        getIntervalInTicks(arguments[1], timestamp_type);

        /// The result has no `SimpleAggregateFunction` wrapper which the `samples` and `histograms` columns have.
        if (tuple_type->hasExplicitNames())
            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(tuple_type->getElements(), tuple_type->getElementNames()));
        return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(tuple_type->getElements()));
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto * samples_column = checkAndGetColumn<ColumnArray>(arguments[0].column.get());
        if (!samples_column)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #1 (sorted_samples) of function {} must be an array, got {}",
                name, arguments[0].column->getName());

        const auto * tuples_column = checkAndGetColumn<ColumnTuple>(&samples_column->getData());
        if (!tuples_column || (tuples_column->tupleSize() == 0))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #1 (sorted_samples) of function {} must be an array of tuples (timestamp, ...), got {}",
                name, arguments[0].column->getName());

        const auto & timestamp_type = typeid_cast<const DataTypeTuple &>(*typeid_cast<const DataTypeArray &>(*result_type).getNestedType()).getElement(0);
        const Int64 interval_ticks = getIntervalInTicks(arguments[1], timestamp_type);

        const IColumn & timestamps = tuples_column->getColumn(0);
        if (isDateTime64(timestamp_type))
            return executeForTimestampType<ColumnDecimal<DateTime64>>(arguments[0].column, timestamps, interval_ticks, result_type, input_rows_count);
        return executeForTimestampType<ColumnUInt32>(arguments[0].column, timestamps, interval_ticks, result_type, input_rows_count);
    }

private:
    /// Converts the interval from seconds to the units of the timestamps.
    static Int64 getIntervalInTicks(const ColumnWithTypeAndName & interval, const DataTypePtr & timestamp_type)
    {
        const Int64 seconds = isUInt64(interval.type)
            ? static_cast<Int64>(std::min<UInt64>(interval.column->getUInt(0), std::numeric_limits<Int64>::max()))
            : interval.column->getInt(0);
        if (seconds <= 0)
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Argument #2 (interval) of function {} must be positive", name);

        const UInt32 scale = isDateTime64(timestamp_type) ? getDecimalScale(*timestamp_type) : 0;
        Int64 interval_ticks = 0;
        if (common::mulOverflow(seconds, DecimalUtils::scaleMultiplier<Int64>(scale), interval_ticks))
            throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Argument #2 (interval) of function {} is too big", name);
        return interval_ticks;
    }

    /// `samples_column_ptr` is a `ColumnArray`, it's returned as is if no sample is removed.
    template <typename TimestampColumnType>
    static ColumnPtr executeForTimestampType(
        const ColumnPtr & samples_column_ptr,
        const IColumn & timestamps,
        Int64 interval_ticks,
        const DataTypePtr & result_type,
        size_t input_rows_count)
    {
        const auto & samples_column = assert_cast<const ColumnArray &>(*samples_column_ptr);
        const auto * typed_timestamps = checkAndGetColumn<TimestampColumnType>(&timestamps);
        if (!typed_timestamps)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} of timestamps in function {}", timestamps.getName(), name);

        const auto & timestamps_data = typed_timestamps->getData();
        const auto & source_tuples = samples_column.getData();
        const auto & offsets = samples_column.getOffsets();

        /// The first and the last tick of the interval of a timestamp. The division is done only when a sample leaves
        /// the interval of the previous one, as in VictoriaMetrics.
        auto interval_bounds = [interval_ticks](Int64 ticks)
        {
            /// `k + 1`: the division rounds towards zero, which is up for a negative timestamp.
            const Int64 end = ticks / interval_ticks + static_cast<Int64>((ticks > 0) && (ticks % interval_ticks != 0));
            /// The bounds are clamped to `Int64`: only the interval of a timestamp next to its limits goes beyond them.
            Int64 first = 0;
            Int64 last = 0;
            if (common::mulOverflow(end, interval_ticks, last))
            {
                last = std::numeric_limits<Int64>::max();
                first = (end - 1) * interval_ticks + 1;
            }
            else if (common::subOverflow(last, interval_ticks - 1, first))
            {
                first = std::numeric_limits<Int64>::min();
            }
            return std::pair{first, last};
        };

        /// A sample is kept if the next sample of the array belongs to another interval, or there is no next sample.
        IColumn::Filter filter(source_tuples.size());

        auto res_offsets = ColumnArray::ColumnOffsets::create();
        auto & res_offsets_data = res_offsets->getData();
        res_offsets_data.reserve(input_rows_count);

        size_t res_size = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const size_t begin = (i == 0) ? 0 : offsets[i - 1];
            const size_t end = offsets[i];
            if (begin < end)
            {
                auto [first, last] = interval_bounds(toTicks(timestamps_data[begin]));
                for (size_t j = begin; j + 1 < end; ++j)
                {
                    const Int64 next = toTicks(timestamps_data[j + 1]);
                    const bool keep = (next < first) || (next > last);
                    filter[j] = keep;
                    res_size += keep;
                    if (keep)
                        std::tie(first, last) = interval_bounds(next);
                }
                filter[end - 1] = 1;
                ++res_size;
            }
            res_offsets_data.push_back(res_size);
        }

        /// Nothing is removed: the result is the source column.
        if (res_size == source_tuples.size())
            return samples_column_ptr;

        ColumnPtr res_tuples = source_tuples.filter(filter, static_cast<ssize_t>(res_size));

        if (isHistogramsTuple(assert_cast<const DataTypeTuple &>(*assert_cast<const DataTypeArray &>(*result_type).getNestedType())))
        {
            auto mutable_tuples = IColumn::mutate(std::move(res_tuples));
            updateCounterResetHints(assert_cast<ColumnTuple &>(*mutable_tuples), filter, offsets, input_rows_count);
            res_tuples = std::move(mutable_tuples);
        }

        return ColumnArray::create(std::move(res_tuples), std::move(res_offsets));
    }

    /// Whether the samples are the histogram tuples, as `TimeSeriesHistogramsColumns::tryGetTimestampType` checks.
    /// The rules of a `TimeSeries` table call the function for every row, so the elements are compared instead of building the type.
    static bool isHistogramsTuple(const DataTypeTuple & tuple_type)
    {
        const auto & payload_type = assert_cast<const DataTypeTuple &>(*TimeSeriesHistogramsColumns::getPayloadTupleType());
        const auto & elements = tuple_type.getElements();
        const auto & payload_elements = payload_type.getElements();
        if (!tuple_type.hasExplicitNames() || (elements.size() != payload_elements.size() + 1))
            return false;

        static_assert(TimeSeriesHistogramsColumns::getTimestampPosition() == 0);
        const auto & names = tuple_type.getElementNames();
        const auto & payload_names = payload_type.getElementNames();
        if (names[0] != TimeSeriesHistogramsColumns::getTimestampName())
            return false;
        for (size_t i = 0; i < payload_elements.size(); ++i)
        {
            if ((names[i + 1] != payload_names[i]) || !elements[i + 1]->equals(*payload_elements[i]))
                return false;
        }
        return true;
    }

    /// Detects again the hint of every kept sample whose predecessor was removed, as `timeSeriesGroupArray` does for a sample
    /// whose predecessor changes. `histograms` holds the kept samples, `filter` and `offsets` describe the source arrays.
    static void updateCounterResetHints(
        ColumnTuple & histograms, const IColumn::Filter & filter, ColumnArray::OffsetsView offsets, size_t input_rows_count)
    {
        const TimeSeriesHistogramsColumnsMutableView columns{histograms};
        const TimeSeriesHistogramPayloadColumnsView payload{columns};

        size_t res_row = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const size_t begin = (i == 0) ? 0 : offsets[i - 1];
            const size_t end = offsets[i];
            const size_t res_begin = res_row;
            for (size_t j = begin; j < end; ++j)
            {
                if (!filter[j])
                    continue;

                if ((j > begin) && !filter[j - 1])
                {
                    const size_t previous = (res_row == res_begin) ? TimeSeriesHistogramCounterResetRule::NO_PREVIOUS : (res_row - 1);
                    columns.setCounterResetHintAt(res_row, TimeSeriesHistogramCounterResetRule::detectReset(payload, previous, res_row));
                }
                ++res_row;
            }
        }
    }
};


REGISTER_FUNCTION(TimeSeriesDownsampleSortedArray)
{
    FunctionDocumentation::Description description = R"(
Keeps the last sample of each interval of a time series and removes the other samples.

The intervals are `(k * interval, (k + 1) * interval]` counted from the Unix epoch, whatever the timezone of the timestamps is,
as in the deduplication of VictoriaMetrics: a sample at exactly `(k + 1) * interval` is the last sample of its interval and is kept.
A kept sample keeps its timestamp.

The samples are passed as an array of tuples sorted by timestamp whose first element is the timestamp, as for `timeSeriesSliceSortedArray`.
For the histogram tuples of the `histograms` column of a `TimeSeries` samples table, the counter reset hint of a kept sample
whose preceding sample is removed is detected again against its new preceding sample, as `timeSeriesGroupArray` does.

The function doesn't check that the array is sorted: it keeps every sample followed by a sample of another interval.

The `TTL` rules generated for the `samples_downsampling_periods` setting of a `TimeSeries` table use this function.
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesDownsampleSortedArray(sorted_samples, interval)";
    FunctionDocumentation::Arguments arguments = {
        {"sorted_samples", "Samples of a time series sorted by timestamp: tuples whose first element is the timestamp, e.g. `(timestamp, value)` pairs or histogram tuples.", {"Array(Tuple(DateTime64, ...))", "Array(Tuple(DateTime, ...))", "Array(Tuple(UInt32, ...))"}},
        {"interval", "Length of the intervals in seconds, a positive constant.", {"(U)Int8/16/32/64"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the last sample of each interval, in the same order and with the same array type as `sorted_samples`.", {"Array(Tuple(T1, ...))"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT timeSeriesDownsampleSortedArray([(100, 1.), (110, 2.), (119, 3.), (120, 4.), (130, 5.)]::Array(Tuple(UInt32, Float64)), 20) AS result
        )",
        R"(
┌─result────────────────────┐
│ [(100,1),(120,4),(130,5)] │
└───────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionTimeSeriesDownsampleSortedArray>(documentation);
}

}
