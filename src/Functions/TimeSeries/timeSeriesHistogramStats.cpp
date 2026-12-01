#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Core/TimeSeries/TimeSeriesHistogramBuckets.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <span>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}

namespace
{

/// The functions timeSeriesHistogram* take the numeric arguments named by `Traits::numeric_argument_names`, e.g. the level of a quantile,
/// then the histogram grid of the PromQL layer: `Array(Nullable(Tuple(is_float Bool, ..., custom_values Array(Float64))))` (see
/// TimeSeriesHistogramsColumns::getHistogramGridType), the `histograms` of `timeSeriesLastToGrid(samples, histograms)`, one element per
/// grid point. They return `Array(Nullable(Float64))` with the same offsets: per grid point `Traits::calculate` of the histogram there and
/// the numeric arguments of the row as `Float64`, NULL where the element is NULL. They implement PromQL's functions over native
/// histograms that the PromQL layer doesn't compute in SQL itself (see applyHistogramQuantile.cpp).
template <typename Traits>
class FunctionTimeSeriesHistogramStat final : public IFunction
{
public:
    static constexpr auto name = Traits::name;
    static constexpr size_t num_numeric_arguments = Traits::numeric_argument_names.size();

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionTimeSeriesHistogramStat>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return num_numeric_arguments + 1; }
    [[nodiscard]] bool isDeterministic() const override { return true; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        FunctionArgumentDescriptors mandatory_args;
        for (const std::string_view argument_name : Traits::numeric_argument_names)
            mandatory_args.push_back({argument_name, static_cast<FunctionArgumentDescriptor::TypeValidator>(&isNumber), nullptr, "Number"});
        mandatory_args.push_back(
            {"histograms", &isHistogramGrid, nullptr, "the histogram grid returned by timeSeriesLastToGrid(samples, histograms)"});
        validateFunctionArguments(*this, arguments, mandatory_args);

        return make_intrusive<DataTypeArray>(makeNullable(make_intrusive<DataTypeFloat64>()));
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /*result_type*/, size_t /*input_rows_count*/) const override
    {
        /// The default implementation for constants doesn't take a constant grid with a number that isn't constant.
        const ColumnPtr grid_holder = arguments[num_numeric_arguments].column->convertToFullColumnIfConst();
        const auto * grid_column = checkAndGetColumn<ColumnArray>(grid_holder.get());
        const auto * elements_column = grid_column ? checkAndGetColumn<ColumnNullable>(&grid_column->getData()) : nullptr;
        const auto * payload_tuple = elements_column ? checkAndGetColumn<ColumnTuple>(&elements_column->getNestedColumn()) : nullptr;
        if (!payload_tuple)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument #{} (histograms) of function {} must be an array of nullable tuples, got {}",
                num_numeric_arguments + 1, name, arguments[num_numeric_arguments].column->getName());

        const auto histograms = makeTimeSeriesHistogramPayloadColumnsViewFromPayloadTuple(*payload_tuple);
        const auto & offsets = grid_column->getOffsets();
        const size_t num_points = histograms.size();

        auto result_values = ColumnFloat64::create(num_points);
        auto result_null_map = ColumnUInt8::create(num_points);
        auto & result_values_data = result_values->getData();
        auto & result_null_map_data = result_null_map->getData();

        std::array<Float64, num_numeric_arguments> numeric_arguments{};
        size_t point = 0;
        for (size_t row = 0; row != offsets.size(); ++row)
        {
            for (size_t i = 0; i != num_numeric_arguments; ++i)
                numeric_arguments[i] = arguments[i].column->getFloat64(row);

            for (; point != offsets[row]; ++point)
            {
                const bool is_null = elements_column->isNullAt(point);
                result_null_map_data[point] = is_null;
                result_values_data[point] = is_null ? 0. : Traits::calculate(histograms, point, numeric_arguments);
            }
        }

        /// The result has one element per grid point, so the offsets of the argument are reused.
        return ColumnArray::create(ColumnNullable::create(std::move(result_values), std::move(result_null_map)), grid_column->getOffsetsPtr());
    }

private:
    static bool isHistogramGrid(const IDataType & type)
    {
        return type.equals(*TimeSeriesHistogramsColumns::getHistogramGridType());
    }
};


/// The quantile of the level `numeric_arguments[0]` of a native histogram, as PromQL's `histogram_quantile` computes it.
struct TimeSeriesHistogramQuantileTraits
{
    static constexpr auto name = "timeSeriesHistogramQuantile";
    static constexpr std::array<std::string_view, 1> numeric_argument_names = {"phi"};

    static Float64 calculate(
        const TimeSeriesHistogramPayloadColumnsView & histograms, size_t row, std::span<const Float64> numeric_arguments);
};

Float64 TimeSeriesHistogramQuantileTraits::calculate(
    const TimeSeriesHistogramPayloadColumnsView & histograms, size_t row, std::span<const Float64> numeric_arguments)
{
    namespace Buckets = TimeSeriesHistogramBuckets;
    static constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
    static constexpr Float64 not_a_number = std::numeric_limits<Float64>::quiet_NaN();

    const Float64 phi = numeric_arguments[0];
    if (phi < 0)
        return -infinity;
    if (phi > 1)
        return infinity;

    const Float64 total_count = histograms.countAt(row);
    if ((total_count == 0) || std::isnan(phi))
        return not_a_number;

    const Float64 sum = histograms.sum.getData()[row];
    const bool custom = Buckets::isCustomBuckets(histograms.schema.getData()[row]);
    const Buckets::BucketsView buckets{histograms, row};
    const size_t num_buckets = buckets.size();

    /// A NaN observation, which makes the sum NaN, is counted but is in no bucket: only the walk from the lowest bucket reaches the
    /// rank then. Otherwise an upper quantile is found from the highest bucket, summing fewer counts; the order of the sums decides the
    /// bits of the result.
    const bool from_lowest = std::isnan(sum) || (phi < 0.5);
    Float64 rank = from_lowest ? (phi * total_count) : ((1 - phi) * total_count);
    const auto position = [&](size_t walked) { return from_lowest ? walked : (num_buckets - 1 - walked); };

    Float64 count = 0;
    size_t step = 0;
    for (; step != num_buckets; ++step)
    {
        const Float64 bucket_count = buckets.countAt(position(step));
        if (bucket_count == 0)
            continue;
        count += bucket_count;
        if (count >= rank)
            break;
    }

    /// A walk that doesn't reach the rank ends with the last bucket in its order, even an empty one.
    TimeSeriesHistogramBucket bucket;
    if (num_buckets != 0)
        bucket = buckets.bucketAt(position(std::min(step, num_buckets - 1)));

    if (!custom && (bucket.lower < 0) && (bucket.upper > 0))
    {
        /// The zero bucket of a histogram with the buckets of one side only holds observations of that side.
        if ((buckets.numNegativeBuckets() == 0) && (buckets.numPositiveBuckets() > 0))
            bucket.lower = 0;
        else if ((buckets.numPositiveBuckets() == 0) && (buckets.numNegativeBuckets() > 0))
            bucket.upper = 0;
    }
    else if (custom)
    {
        /// Nothing is interpolated in the first and the last custom bucket, which are unbounded.
        if (bucket.lower == -infinity)
        {
            if (bucket.upper <= 0)
                return bucket.upper;
            bucket.lower = 0;
        }
        else if (bucket.upper == infinity)
        {
            return bucket.lower;
        }
    }

    /// The sum of the counts of the buckets can exceed the total count by rounding.
    count = std::min(count, total_count);

    if (count < rank)
    {
        /// The buckets can hold fewer observations than `total_count`: NaN observations are in no bucket, and a `delta` of a gauge
        /// histogram can have negative counts. Beyond the buckets the quantile is NaN if NaN observations make up the rest of the count.
        if (std::isnan(sum))
            return not_a_number;
        return bucket.upper;
    }

    if (from_lowest)
        rank -= count - bucket.count;
    else
        rank = count - rank;

    const Float64 fraction = rank / bucket.count;
    if (custom || ((bucket.lower <= 0) && (bucket.upper >= 0)))
        return bucket.lower + (bucket.upper - bucket.lower) * fraction;

    /// The exponential bounds are equidistant on a logarithmic scale. `log2` and `exp2` can differ from Prometheus's in the last bit, and
    /// so can the result; the bucket was chosen above from the counts and the exact bounds.
    const Float64 log_lower = std::log2(std::abs(bucket.lower));
    const Float64 log_upper = std::log2(std::abs(bucket.upper));
    if (bucket.lower > 0)
        return std::exp2(log_lower + (log_upper - log_lower) * fraction);
    return -std::exp2(log_upper + (log_lower - log_upper) * (1 - fraction));
}


/// The argument `histograms` of the documentation of every function, and its type as the examples cast to it.
constexpr std::string_view GRID_ARGUMENT_DESCRIPTION = "A histogram grid: `Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8('unknown' = 0, 'reset' = 1, 'not_reset' = 2, 'gauge' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))`, as returned by `timeSeriesLastToGrid(samples, histograms)`.";
constexpr std::string_view GRID_TYPE_IN_EXAMPLE = "'Array(Nullable(Tuple(is_float Bool, counter_reset_hint Enum8(''unknown'' = 0, ''reset'' = 1, ''not_reset'' = 2, ''gauge'' = 3), schema Int8, zero_threshold Float64, sum Float64, count_int Int64, zero_count_int Int64, count_float Float64, zero_count_float Float64, positive_int Array(Tuple(index Int32, count Int64)), negative_int Array(Tuple(index Int32, count Int64)), positive_float Array(Tuple(index Int32, count Float64)), negative_float Array(Tuple(index Int32, count Float64)), custom_values Array(Float64))))'";

FunctionDocumentation makeQuantileDocumentation()
{
    FunctionDocumentation::Description description = R"(
Returns the quantile of the level `phi` for every element of a histogram grid: the result of the aggregate function
`timeSeriesLastToGrid(samples, histograms)` (its element `histograms`), an array with one element per grid point, NULL or a tuple with
the payload of a native histogram as the `histograms` column of a `TimeSeries` table stores it, without the timestamp. The result is an
array of the same size: NULL for a grid point without a histogram, otherwise the quantile as the PromQL function
`histogram_quantile` computes it for a native histogram, equal to Prometheus's result up to the last digit: the observations are
taken as spread within a bucket so that the quantile is interpolated exponentially in an exponential bucket, and linearly in a custom
bucket and in the zero bucket. The result is `-inf` for a `phi` below 0, `inf` above 1, and `nan` for a `phi` of `nan` and for a histogram without
observations.

The function implements the PromQL function `histogram_quantile` over native histograms.

<Note>
This function is in private preview, enable it by setting `enable_time_series_table = 1`.
</Note>
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesHistogramQuantile(phi, histograms)";
    FunctionDocumentation::Arguments arguments = {
        {"phi", "The level of the quantile, from 0 to 1.", {"(U)Int*", "Float*", "Decimal*"}},
        {"histograms", String{GRID_ARGUMENT_DESCRIPTION}, {"Array(Nullable(Tuple(...)))"}},
    };
    FunctionDocumentation::ReturnedValue returned_value
        = {"Returns the quantile per grid point, NULL where no histogram is present.", {"Array(Nullable(Float64))"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        fmt::format(R"(
SELECT timeSeriesHistogramQuantile(0.5, CAST(
    [(false, 'unknown', 0, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], []),
     NULL,
     (false, 'unknown', -53, 0., 5., 4, 0, 0., 0., [(0, 1), (1, 2), (2, 1)], [], [], [], [5., 10.])],
    {})) AS result
        )", GRID_TYPE_IN_EXAMPLE),
        R"(
┌─result───────────────────────┐
│ [1.414213562373095,NULL,7.5] │
└──────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::TimeSeries;
    return {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
}

}


REGISTER_FUNCTION(TimeSeriesHistogramStats)
{
    factory.registerFunction<FunctionTimeSeriesHistogramStat<TimeSeriesHistogramQuantileTraits>>(makeQuantileDocumentation());
}

}
