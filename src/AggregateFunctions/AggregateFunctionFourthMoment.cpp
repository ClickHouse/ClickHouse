#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionStatisticsSimple.h>


namespace DB
{

template <typename T> using AggregateFunctionFourthMoment = AggregateFunctionVarianceSimple<StatFuncOneArg<T, 4>>;

void registerAggregateFunctionsStatisticsFourthMoment(AggregateFunctionFactory & factory);
void registerAggregateFunctionsStatisticsFourthMoment(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description_samp = R"(
Computes the [sample kurtosis](https://en.wikipedia.org/wiki/Kurtosis) of a sequence.

It is the fourth central moment divided by the square of the sample variance. For the estimate with a bias correction, as in SciPy and pandas, use [`kurtSampAdjusted`](/reference/functions/aggregate-functions/kurtSampAdjusted).
    )";
    FunctionDocumentation::Syntax syntax_samp = R"(
kurtSamp(expr)
    )";
    FunctionDocumentation::Arguments arguments_samp = {
        {"expr", "[Expression](/reference/syntax#expressions) returning a number.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::Parameters parameters = {};
    FunctionDocumentation::ReturnedValue returned_value_samp = {"Returns the kurtosis of the given distribution. If `n <= 1` (`n` is a size of the sample), then the function returns `nan`.", {"Float64"}};
    FunctionDocumentation::Examples examples_samp = {
    {
        "Computing sample kurtosis",
        R"(
CREATE TABLE test_data (x Float64) ENGINE = Memory;
INSERT INTO test_data VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10);

SELECT kurtSamp(x) FROM test_data;
        )",
        R"(
┌────────kurtSamp(x)─┐
│ 1.4383636363636365 │
└────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_samp = {20, 1};
    FunctionDocumentation::Category category_samp = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_samp = {description_samp, syntax_samp, arguments_samp, {}, returned_value_samp, examples_samp, introduced_in_samp, category_samp};

    factory.registerFunction("kurtSamp", {createAggregateFunctionStatisticsUnary<AggregateFunctionFourthMoment, StatisticsFunctionKind::kurtSamp>, documentation_samp, {.variant_arguments_conversion = VariantArgumentsConversion::All}});

    FunctionDocumentation::Description description = R"(
Computes the [kurtosis](https://en.wikipedia.org/wiki/Kurtosis) of a sequence.
    )";
    FunctionDocumentation::Syntax syntax = R"(
kurtPop(expr)
    )";
    FunctionDocumentation::Arguments arguments = {
        {"expr", "[Expression](/reference/syntax#expressions) returning a number.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the kurtosis of the given distribution.", {"Float64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Computing kurtosis",
        R"(
CREATE TABLE test_data (x Float64) ENGINE = Memory;
INSERT INTO test_data VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10);

SELECT kurtPop(x) FROM test_data;
        )",
        R"(
┌─────────kurtPop(x)─┐
│ 1.7757575757575756 │
└────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction("kurtPop", {createAggregateFunctionStatisticsUnary<AggregateFunctionFourthMoment, StatisticsFunctionKind::kurtPop>, documentation, {.variant_arguments_conversion = VariantArgumentsConversion::All}});

    FunctionDocumentation::Description description_kurtSampAdjusted = R"(
Computes the adjusted Fisher-Pearson [sample excess kurtosis](https://en.wikipedia.org/wiki/Kurtosis#Sample_kurtosis) of a sequence:

$$
G_2 = \frac{n-1}{(n-2)(n-3)} \left((n+1) \left(\frac{m_4}{m_2^2} - 3\right) + 6\right)
$$

where `n` is the number of values, and `m_2` and `m_4` are the central moments with the denominator `n`.

Use it to get the same result as `scipy.stats.kurtosis` with `bias=False`, `kurt` in pandas, or `KURT` in Excel.
It is an excess kurtosis: for a normal distribution it is close to 0.
The function [`kurtSamp`](/reference/functions/aggregate-functions/kurtSamp) uses another definition, `m_4` divided by the squared sample variance, and does not subtract 3.
    )";
    FunctionDocumentation::Syntax syntax_kurtSampAdjusted = "kurtSampAdjusted(expr)";
    FunctionDocumentation::Arguments arguments_kurtSampAdjusted = {
        {"expr", "[Expression](/reference/syntax#expressions) returning a number.", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_kurtSampAdjusted = {"Returns the adjusted sample excess kurtosis. If there are fewer than 4 values, or all of them are equal, returns `nan`.", {"Float64"}};
    FunctionDocumentation::Examples examples_kurtSampAdjusted = {
    {
        "Comparison with `kurtSamp`",
        R"(
SELECT round(kurtSamp(x), 4) AS samp, round(kurtSampAdjusted(x), 4) AS adjusted
FROM (SELECT pow(number, 2) AS x FROM numbers(10));
        )",
        R"(
┌───samp─┬─adjusted─┐
│ 1.7334 │  -0.5561 │
└────────┴──────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_kurtSampAdjusted = {27, 1};
    FunctionDocumentation::Category category_kurtSampAdjusted = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_kurtSampAdjusted = {description_kurtSampAdjusted, syntax_kurtSampAdjusted, arguments_kurtSampAdjusted, {}, returned_value_kurtSampAdjusted, examples_kurtSampAdjusted, introduced_in_kurtSampAdjusted, category_kurtSampAdjusted};

    factory.registerFunction("kurtSampAdjusted", {createAggregateFunctionStatisticsUnary<AggregateFunctionFourthMoment, StatisticsFunctionKind::kurtSampAdjusted>, documentation_kurtSampAdjusted, {.variant_arguments_conversion = VariantArgumentsConversion::All}});
}

}
