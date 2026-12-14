#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/TimeSeries/AggregateFunctionTimeseriesHelpers.h>
#include <Columns/ColumnsNumber.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/HashTable/HashMap.h>
#include <Common/NaNUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypesNumber.h>
#include <base/sort.h>

#include <algorithm>
#include <limits>
#include <optional>


namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

/// The buckets of a classic Prometheus histogram: the cumulative count of the observations per upper bound of a bucket.
struct TimeSeriesClassicHistogramFractionData
{
    /// When creating, the hash table must be small.
    using Map = HashMapWithStackMemory<Float64, Float64, HashCRC32<Float64>, 4>;

    Map map;

    void add(Float64 upper_bound, Float64 cumulative_count)
    {
        /// A NaN has no place among the sorted bounds.
        if (!isNaN(upper_bound))
            map[upper_bound] += cumulative_count;
    }

    void merge(const TimeSeriesClassicHistogramFractionData & rhs)
    {
        for (const auto & pair : rhs.map)
            map[pair.getKey()] += pair.getMapped();
    }

    void serialize(WriteBuffer & buf) const
    {
        map.write(buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        Map::Reader reader(buf);
        while (reader.next())
        {
            const auto & pair = reader.get();
            map[pair.first] = pair.second;
        }
    }

    /// The fraction of the observations between `lower` and `upper`, as PromQL's `histogram_fraction` computes it for a classic
    /// histogram.
    [[nodiscard]] Float64 getFraction(Float64 lower, Float64 upper) const;
};

Float64 TimeSeriesClassicHistogramFractionData::getFraction(Float64 lower, Float64 upper) const
{
    static constexpr Float64 infinity = std::numeric_limits<Float64>::infinity();
    static constexpr Float64 not_a_number = std::numeric_limits<Float64>::quiet_NaN();

    struct Bucket
    {
        Float64 upper_bound;
        Float64 cumulative_count;
    };

    VectorWithMemoryTracking<Bucket> buckets;
    buckets.reserve(map.size());
    for (const auto & pair : map)
        buckets.push_back({pair.getKey(), pair.getMapped()});

    if (buckets.empty())
        return not_a_number;

    ::sort(buckets.begin(), buckets.end(), [](const Bucket & lhs, const Bucket & rhs) { return lhs.upper_bound < rhs.upper_bound; });

    /// Only the bucket of all the observations tells their number.
    if (buckets.back().upper_bound != infinity)
        return not_a_number;

    /// 0 and -0 are different keys of the map, but one bound.
    size_t last = 0;
    for (size_t i = 1; i != buckets.size(); ++i)
    {
        if (buckets[i].upper_bound == buckets[last].upper_bound)
            buckets[last].cumulative_count += buckets[i].cumulative_count;
        else
            buckets[++last] = buckets[i];
    }
    buckets.resize(last + 1);

    const Float64 count = buckets.back().cumulative_count;
    if ((count == 0) || isNaN(lower) || isNaN(upper))
        return not_a_number;
    if (lower >= upper)
        return 0;

    /// The number of the observations below `lower` and below `upper`, each known once the walk reaches the bucket where its value is.
    std::optional<Float64> lower_rank;
    std::optional<Float64> upper_rank;

    /// The first bucket has no lower bound; its observations are taken as positive if its upper bound is.
    Float64 lower_bound = (buckets.front().upper_bound <= 0) ? -infinity : 0;
    Float64 rank = 0;
    for (size_t i = 0; (i != buckets.size()) && !(lower_rank && upper_rank); ++i)
    {
        const Bucket & bucket = buckets[i];

        const auto rank_of = [&](Float64 value) -> std::optional<Float64>
        {
            if (lower_bound >= value)
                return rank;
            if (bucket.upper_bound > value)
            {
                /// Nothing is interpolated in a bucket without a lower bound: all its observations count as below `value`.
                if (lower_bound == -infinity)
                    return bucket.cumulative_count;
                return rank + (bucket.cumulative_count - rank) * (value - lower_bound) / (bucket.upper_bound - lower_bound);
            }
            return std::nullopt;
        };

        if (!lower_rank)
            lower_rank = rank_of(lower);
        if (!upper_rank)
            upper_rank = rank_of(upper);

        rank = bucket.cumulative_count;
        lower_bound = bucket.upper_bound;
    }

    /// A value above all the bounds has all the observations below it. A rank can exceed the count: the cumulative counts aren't
    /// required to grow with the bound.
    const Float64 below_lower = lower_rank ? std::min(*lower_rank, count) : count;
    const Float64 below_upper = upper_rank ? std::min(*upper_rank, count) : count;

    return (below_upper - below_lower) / count;
}


class AggregateFunctionTimeSeriesClassicHistogramFraction final
    : public IAggregateFunctionDataHelper<TimeSeriesClassicHistogramFractionData, AggregateFunctionTimeSeriesClassicHistogramFraction>
{
public:
    static constexpr auto name = "timeSeriesClassicHistogramFraction";

    AggregateFunctionTimeSeriesClassicHistogramFraction(const DataTypes & argument_types_, const Array & parameters_, Float64 lower_, Float64 upper_)
        : IAggregateFunctionDataHelper<TimeSeriesClassicHistogramFractionData, AggregateFunctionTimeSeriesClassicHistogramFraction>(
            argument_types_, parameters_, make_intrusive<DataTypeFloat64>())
        , lower(lower_)
        , upper(upper_)
    {
    }

    String getName() const override { return name; }

    bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, const size_t row_num, Arena *) const override
    {
        data(place).add(columns[0]->getFloat64(row_num), columns[1]->getFloat64(row_num));
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        data(place).merge(data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        data(place).serialize(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        data(place).deserialize(buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        assert_cast<ColumnFloat64 &>(to).getData().push_back(data(place).getFraction(lower, upper));
    }

private:
    const Float64 lower;
    const Float64 upper;
};


AggregateFunctionPtr createAggregateFunctionTimeSeriesClassicHistogramFraction(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings * settings)
{
    checkTimeseriesAggregateFunctionsEnabled(name, settings);

    assertBinary(name, argument_types);

    if (parameters.size() != 2)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Aggregate function {} requires two parameters: the lower and the upper bound of the observations, got {}",
            name, parameters.size());

    if (!isFloat(argument_types[0]))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of the first argument (the upper bound of a bucket) of aggregate function {}, expected Float32 or Float64",
            argument_types[0]->getName(), name);

    if (!isNativeNumber(argument_types[1]))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal type {} of the second argument (the cumulative count of a bucket) of aggregate function {}, expected a number",
            argument_types[1]->getName(), name);

    const Float64 lower = applyVisitor(FieldVisitorConvertToNumber<Float64>(), parameters[0]);
    const Float64 upper = applyVisitor(FieldVisitorConvertToNumber<Float64>(), parameters[1]);

    return std::make_shared<AggregateFunctionTimeSeriesClassicHistogramFraction>(argument_types, parameters, lower, upper);
}

}

void registerAggregateFunctionTimeSeriesClassicHistogramFraction(AggregateFunctionFactory & factory);
void registerAggregateFunctionTimeSeriesClassicHistogramFraction(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Computes the fraction of the observations of a classic Prometheus histogram between `lower` and `upper`, taking into account the
cumulative value and the upper bound of each histogram bucket.

All the passed values are combined into an array and sorted by their bucket upper bound; the values of equal upper bounds are summed.
The fraction is then computed as the PromQL [histogram_fraction()](https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_fraction)
function computes it for a classic histogram: the observations are taken as spread evenly within a bucket, so a bound inside a bucket
splits it linearly. The first bucket starts at 0 if its upper bound is positive. Nothing is interpolated in a bucket without a lower
bound or without an upper bound.

The result is `nan` if there are no buckets, if the highest bucket has an upper bound other than `+Inf`, if the histogram has no
observations, or if `lower` or `upper` is `nan`. Otherwise it is 0 if `lower` is not less than `upper`. Use `-inf` as `lower` for the
fraction of the observations below `upper`, and `inf` as `upper` for the fraction of the observations above `lower`. Rows with a
bucket upper bound of `nan` are ignored.

<Note>
This function is in private preview, enable it by setting `enable_time_series_aggregate_functions = 1`.
</Note>

**See Also**

- [quantilePrometheusHistogram](/reference/functions/aggregate-functions/quantilePrometheusHistogram)
    )";
    FunctionDocumentation::Syntax syntax = "timeSeriesClassicHistogramFraction(lower, upper)(bucket_upper_bound, cumulative_bucket_value)";
    FunctionDocumentation::Parameters parameters = {
        {"lower", "The lower bound of the observations. Constant number, can be `-inf`.", {"Float64"}},
        {"upper", "The upper bound of the observations. Constant number, can be `inf`.", {"Float64"}}
    };
    FunctionDocumentation::Arguments arguments = {
        {"bucket_upper_bound", "Upper bounds of the histogram buckets. The highest bucket must have an upper bound of `+Inf`.", {"Float*"}},
        {"cumulative_bucket_value", "Cumulative values of the histogram buckets.", {"(U)Int*", "Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the fraction of the observations between the bounds.", {"Float64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SET enable_time_series_aggregate_functions = 1;

SELECT timeSeriesClassicHistogramFraction(0.25, 1)(bucket_upper_bound, cumulative_bucket_value)
FROM VALUES('bucket_upper_bound Float64, cumulative_bucket_value UInt64', (0, 6), (0.5, 11), (1, 14), (inf, 19));
        )",
        R"(
┌─timeSeriesClassicHistogramFraction(0.25, 1)(bucket_upper_bound, cumulative_bucket_value)─┐
│                                                                       0.2894736842105263 │
└──────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction(
        AggregateFunctionTimeSeriesClassicHistogramFraction::name, {createAggregateFunctionTimeSeriesClassicHistogramFraction, documentation});
}

}
