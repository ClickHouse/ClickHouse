#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/Moments.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/StatCommon.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnTuple.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeTuple.h>
#include <cmath>
#include <Common/NaNUtils.h>


namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


namespace DB
{
struct Settings;

namespace
{

/// Returns tuple of (z-statistic, p-value, confidence-interval-low, confidence-interval-high)
template <typename Data>
class AggregateFunctionMeanZTest final:
    public IAggregateFunctionDataHelper<Data, AggregateFunctionMeanZTest<Data>>
{
private:
    SampleIndexReader sample_index;
    Float64 pop_var_x;
    Float64 pop_var_y;
    Float64 confidence_level;

public:
    AggregateFunctionMeanZTest(const DataTypes & arguments, const Array & params)
        : IAggregateFunctionDataHelper<Data, AggregateFunctionMeanZTest<Data>>({arguments}, params, createResultType())
        , sample_index(arguments[1])
    {
        pop_var_x = getStatisticalTestParameter(params, 0, Data::name, "population_variance_x");
        pop_var_y = getStatisticalTestParameter(params, 1, Data::name, "population_variance_y");
        confidence_level = getStatisticalTestParameter(params, 2, Data::name, "confidence_level");

        if (!std::isfinite(pop_var_x) || !std::isfinite(pop_var_y) || !std::isfinite(confidence_level))
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Aggregate function {} requires finite parameter values.", Data::name);
        }

        if (pop_var_x < 0.0 || pop_var_y < 0.0)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Population variance parameters must be larger than or equal to zero "
                            "in aggregate function {}.", Data::name);
        }

        if (confidence_level <= 0.0 || confidence_level >= 1.0)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Confidence level parameter must be between 0 and 1 in aggregate function {}.", Data::name);
        }
    }

    [[nodiscard]] String getName() const override
    {
        return Data::name;
    }

    static DataTypePtr createResultType()
    {
        DataTypes types
        {
            make_intrusive<DataTypeNumber<Float64>>(),
            make_intrusive<DataTypeNumber<Float64>>(),
            make_intrusive<DataTypeNumber<Float64>>(),
            make_intrusive<DataTypeNumber<Float64>>(),
        };

        Strings names
        {
            "z_statistic",
            "p_value",
            "confidence_interval_low",
            "confidence_interval_high"
        };

        return make_intrusive<DataTypeTuple>(
            std::move(types),
            std::move(names)
        );
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        Float64 value = columns[0]->getFloat64(row_num);
        const bool is_second = sample_index.isSecondSample(*columns[1], row_num);

        if (is_second)
            this->data(place).addY(value);
        else
            this->data(place).addX(value);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).write(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        this->data(place).read(buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto [z_stat, p_value] = this->data(place).getResult(pop_var_x, pop_var_y);
        auto [ci_low, ci_high] = this->data(place).getConfidenceIntervals(pop_var_x, pop_var_y, confidence_level);

        /// Because p-value is a probability. A NaN p-value is kept, as `std::max` would turn it into zero.
        if (!isNaN(p_value))
            p_value = std::min(1.0, std::max(0.0, p_value));

        auto & column_tuple = assert_cast<ColumnTuple &>(to);
        auto & column_stat = assert_cast<ColumnVector<Float64> &>(column_tuple.getColumn(0));
        auto & column_value = assert_cast<ColumnVector<Float64> &>(column_tuple.getColumn(1));
        auto & column_ci_low = assert_cast<ColumnVector<Float64> &>(column_tuple.getColumn(2));
        auto & column_ci_high = assert_cast<ColumnVector<Float64> &>(column_tuple.getColumn(3));

        column_stat.getData().push_back(z_stat);
        column_value.getData().push_back(p_value);
        column_ci_low.getData().push_back(ci_low);
        column_ci_high.getData().push_back(ci_high);
    }
};


struct MeanZTestData : public ZTestMoments<Float64>
{
    static constexpr auto name = "meanZTest";

    [[nodiscard]] std::pair<Float64, Float64> getResult(Float64 pop_var_x, Float64 pop_var_y) const
    {
        Float64 mean_x = getMeanX();
        Float64 mean_y = getMeanY();

        /// z = \frac{\bar{X_{1}} - \bar{X_{2}}}{\sqrt{\frac{\sigma_{1}^{2}}{n_{1}} + \frac{\sigma_{2}^{2}}{n_{2}}}}
        Float64 zstat = (mean_x - mean_y) / getStandardError(pop_var_x, pop_var_y);

        if (unlikely(!std::isfinite(zstat)))
            return {std::numeric_limits<Float64>::quiet_NaN(), std::numeric_limits<Float64>::quiet_NaN()};

        Float64 pvalue = 2.0 * boost::math::cdf(boost::math::normal(0.0, 1.0), -1.0 * std::abs(zstat));

        return {zstat, pvalue};
    }
};

AggregateFunctionPtr createAggregateFunctionMeanZTest(
    const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertBinary(name, argument_types);

    if (parameters.size() != 3)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Aggregate function {} requires three parameter.", name);

    if (!isNumber(argument_types[0]) || !isNumber(argument_types[1]))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Aggregate function {} only supports numerical types", name);

    return std::make_shared<AggregateFunctionMeanZTest<MeanZTestData>>(argument_types, parameters);
}

}

void registerAggregateFunctionMeanZTest(AggregateFunctionFactory & factory);
void registerAggregateFunctionMeanZTest(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Applies mean z-test to samples from two populations.

Values of both samples are in the `sample_data` column.
If `sample_index` equals to 0 then the value in that row belongs to the sample from the first population.
Otherwise it belongs to the sample from the second population.
The null hypothesis is that means of populations are equal.
A normal distribution is assumed.
Populations may have unequal variance and the variances are known.
    )";
    FunctionDocumentation::Syntax syntax = R"(
meanZTest(population_variance_x, population_variance_y, confidence_level)(sample_data, sample_index)
    )";
    FunctionDocumentation::Arguments arguments = {
        {"sample_data", "Sample data.", {"(U)Int*", "Float*", "Decimal"}},
        {"sample_index", "Sample index.", {"(U)Int*"}}
    };
    FunctionDocumentation::Parameters parameters = {
        {"population_variance_x", "Variance for population x.", {"Float*"}},
        {"population_variance_y", "Variance for population y.", {"Float*"}},
        {"confidence_level", "Confidence level in order to calculate confidence intervals.", {"Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a tuple with four elements: calculated z-statistic, calculated p-value, calculated confidence-interval-low, calculated confidence-interval-high.", {"Tuple(Float64, Float64, Float64, Float64)"}};
    FunctionDocumentation::Examples examples = {
    {
        "Mean Z-test example",
        R"(
CREATE TABLE mean_ztest (sample_data Float64, sample_index UInt8) ENGINE = Memory;
INSERT INTO mean_ztest VALUES (20.3, 0), (21.9, 0), (22.1, 0), (18.9, 1), (19, 1), (20.3, 1);

SELECT meanZTest(0.7, 0.45, 0.95)(sample_data, sample_index) FROM mean_ztest;
        )",
        R"(
┌─meanZTest(0.7, 0.45, 0.95)(sample_data, sample_index)───────────────────────────────────────────┐
├────────z_statistic─┬───────────────p_value─┬─confidence_interval_low─┬─confidence_interval_high─┤
│ 3.2841296025548123 │ 0.0010229786769086016 │      0.8198428246768337 │        3.246823841989836 │
└────────────────────┴───────────────────────┴─────────────────────────┴──────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {22, 2};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction("meanZTest", {createAggregateFunctionMeanZTest, documentation});
}

}
