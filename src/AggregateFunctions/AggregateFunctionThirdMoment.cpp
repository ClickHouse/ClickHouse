#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionStatisticsSimple.h>


namespace DB
{

template <typename T> using AggregateFunctionThirdMoment = AggregateFunctionVarianceSimple<StatFuncOneArg<T, 3>>;

void registerAggregateFunctionsStatisticsThirdMoment(AggregateFunctionFactory & factory);
void registerAggregateFunctionsStatisticsThirdMoment(AggregateFunctionFactory & factory)
{

    FunctionDocumentation::Description description_skewSamp = R"(
Computes the [sample skewness](https://en.wikipedia.org/wiki/Skewness) of a sequence.

It is the third central moment divided by the cube of the sample standard deviation. For the estimate with a bias correction, as in SciPy and pandas, use [`skewSampAdjusted`](/reference/functions/aggregate-functions/skewSampAdjusted).
    )";
    FunctionDocumentation::Syntax syntax_skewSamp = R"(
skewSamp(expr)
    )";
    FunctionDocumentation::Parameters parameters_skewSamp = {};
    FunctionDocumentation::Arguments arguments_skewSamp = {
        {"expr", "An expression returning a number.", {"Expression"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_skewSamp = {"Returns the skewness of the given distribution. If `n <= 1` (`n` is the size of the sample), then the function returns `nan`.", {"Float64"}};
    FunctionDocumentation::Examples examples_skewSamp = {
    {
        "Symmetric distribution",
        R"(
SELECT skewSamp(number) FROM numbers(100);
        )",
        R"(
┌─skewSamp(number)─┐
│                0 │
└──────────────────┘
        )"
    },
    {
        "Right-skewed distribution",
        R"(
SELECT skewSamp(x) FROM (SELECT pow(number, 2) AS x FROM numbers(10));
        )",
        R"(
┌────────skewSamp(x)─┐
│ 0.5751042382747413 │
└────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_skewSamp = {20, 1};
    FunctionDocumentation::Category category_skewSamp = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_skewSamp = {description_skewSamp, syntax_skewSamp, arguments_skewSamp, parameters_skewSamp, returned_value_skewSamp, examples_skewSamp, introduced_in_skewSamp, category_skewSamp};

    factory.registerFunction("skewSamp", {createAggregateFunctionStatisticsUnary<AggregateFunctionThirdMoment, StatisticsFunctionKind::skewSamp>, documentation_skewSamp, {.variant_arguments_conversion = VariantArgumentsConversion::All}});

    FunctionDocumentation::Description description_skewPop = R"(
Computes the [skewness](https://en.wikipedia.org/wiki/Skewness) of a sequence.
    )";
    FunctionDocumentation::Syntax syntax_skewPop = R"(
skewPop(expr)
    )";
    FunctionDocumentation::Parameters parameters_skewPop = {};
    FunctionDocumentation::Arguments arguments_skewPop = {
        {"expr", "An expression returning a number.", {"Expression"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_skewPop = {"Returns the skewness of the given distribution.", {"Float64"}};
    FunctionDocumentation::Examples examples_skewPop = {
    {
        "Symmetric distribution",
        R"(
SELECT skewPop(number) FROM numbers(100);
        )",
        R"(
┌─skewPop(number)─┐
│               0 │
└─────────────────┘
        )"
    },
    {
        "Right-skewed distribution",
        R"(
SELECT skewPop(x) FROM (SELECT pow(number, 2) AS x FROM numbers(10));
        )",
        R"(
┌─────────skewPop(x)─┐
│ 0.6735701055423582 │
└────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_skewPop = {20, 1};
    FunctionDocumentation::Category category_skewPop = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_skewPop = {description_skewPop, syntax_skewPop, arguments_skewPop, parameters_skewPop, returned_value_skewPop, examples_skewPop, introduced_in_skewPop, category_skewPop};

    factory.registerFunction("skewPop", {createAggregateFunctionStatisticsUnary<AggregateFunctionThirdMoment, StatisticsFunctionKind::skewPop>, documentation_skewPop, {.variant_arguments_conversion = VariantArgumentsConversion::All}});

    FunctionDocumentation::Description description_skewSampAdjusted = R"(
Computes the adjusted Fisher-Pearson [sample skewness](https://en.wikipedia.org/wiki/Skewness#Sample_skewness) of a sequence:

$$
G_1 = \frac{\sqrt{n(n-1)}}{n-2} \cdot \frac{m_3}{m_2^{3/2}}
$$

where `n` is the number of values, and `m_2` and `m_3` are the central moments with the denominator `n`.

Use it to get the same result as `scipy.stats.skew` with `bias=False`, `skew` in pandas, or `SKEW` in Excel.
The function [`skewSamp`](/reference/functions/aggregate-functions/skewSamp) uses another definition, `m_3` divided by the sample standard deviation cubed.
    )";
    FunctionDocumentation::Syntax syntax_skewSampAdjusted = "skewSampAdjusted(expr)";
    FunctionDocumentation::Arguments arguments_skewSampAdjusted = {
        {"expr", "[Expression](/reference/syntax#expressions) returning a number.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_skewSampAdjusted = {"Returns the adjusted sample skewness. If there are fewer than 3 values, or all of them are equal, returns `nan`.", {"Float64"}};
    FunctionDocumentation::Examples examples_skewSampAdjusted = {
    {
        "Comparison with `skewSamp`",
        R"(
SELECT round(skewSamp(x), 4) AS samp, round(skewSampAdjusted(x), 4) AS adjusted
FROM (SELECT pow(number, 2) AS x FROM numbers(10));
        )",
        R"(
┌───samp─┬─adjusted─┐
│ 0.5751 │   0.7988 │
└────────┴──────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_skewSampAdjusted = {27, 1};
    FunctionDocumentation::Category category_skewSampAdjusted = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_skewSampAdjusted = {description_skewSampAdjusted, syntax_skewSampAdjusted, arguments_skewSampAdjusted, {}, returned_value_skewSampAdjusted, examples_skewSampAdjusted, introduced_in_skewSampAdjusted, category_skewSampAdjusted};

    factory.registerFunction("skewSampAdjusted", {createAggregateFunctionStatisticsUnary<AggregateFunctionThirdMoment, StatisticsFunctionKind::skewSampAdjusted>, documentation_skewSampAdjusted, {.variant_arguments_conversion = VariantArgumentsConversion::All}});
}

}
