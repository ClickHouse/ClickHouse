#include <memory>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionAvg.h>
#include <AggregateFunctions/Helpers.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/getLeastSupertype.h>

namespace DB
{
struct Settings;

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
bool allowType(const DataTypePtr& type) noexcept
{
    const WhichDataType t(type);
    return t.isInt()
        || t.isUInt()
        || t.isFloat()
        || t.isDecimal()
        || t.isDate()
        || t.isDate32()
        || t.isDateTime()
        || t.isTime()
        || t.isDateTime64()
        || t.isTime64()
        || t.isInterval();
}

AggregateFunctionPtr createAggregateFunctionAvg(const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertNoParameters(name, parameters);
    assertUnary(name, argument_types);

    const DataTypePtr& data_type = argument_types[0];

    if (!allowType(data_type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument for aggregate function {}{}",
            data_type->getName(), name, getNumericVariantSupertypeHint(data_type));

    AggregateFunctionPtr res;

    const WhichDataType which(data_type);

    if (which.isDateTime64())
    {
        res = std::make_shared<AggregateFunctionAvg<DateTime64>>(argument_types, data_type, getDecimalScale(*data_type));
    }
    else if (which.isTime64())
    {
        res = std::make_shared<AggregateFunctionAvg<Time64>>(argument_types, data_type, getDecimalScale(*data_type));
    }
    else if (isDecimal(data_type))
    {
        res.reset(createWithDecimalType<AggregateFunctionAvg>(*data_type, argument_types, getDecimalScale(*data_type)));
    }
    else if (which.isDate())
    {
        /// Preserve Date result type
        res = std::make_shared<AggregateFunctionAvg<UInt16>>(argument_types, data_type);
    }
    else if (which.isDate32())
    {
        /// Preserve Date32 result type: average over underlying Int32 days, rounded and returned as Date32
        res = std::make_shared<AggregateFunctionAvg<Int32>>(argument_types, data_type);
    }
    else if (which.isDateTime())
    {
        /// Preserve DateTime result type: average over underlying UInt32 seconds, rounded and returned as DateTime
        res = std::make_shared<AggregateFunctionAvg<UInt32>>(argument_types, data_type);
    }
    else if (which.isTime())
    {
        /// Preserve Time result type: average over underlying Int32 value, rounded and returned as Time
        res = std::make_shared<AggregateFunctionAvg<Int32>>(argument_types, data_type);
    }
    else if (which.isInterval())
    {
        /// Preserve the interval unit: average over the underlying Int64 number of units, rounded
        /// and returned as the same `Interval` type. Intervals of different units are not
        /// commensurable (a month is not a fixed number of days), so there is nothing to convert to.
        res = std::make_shared<AggregateFunctionAvg<Int64>>(argument_types, data_type);
    }
    else
    {
        res.reset(createWithNumericType<AggregateFunctionAvg>(*data_type, argument_types));
    }

    return res;
}
}

void registerAggregateFunctionAvg(AggregateFunctionFactory & factory);
void registerAggregateFunctionAvg(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description_avg = R"(
Calculates the arithmetic mean.

For integer arguments, the sum is accumulated in an integer of the same signedness (`Int64` for `Int8`..`Int64`, `UInt64` for `UInt8`..`UInt64`, the argument type for wider integers) and can overflow, which produces a wrong result, for example for `Int64` values close to the limits of the type.
To avoid it, cast the argument to a wider type: with `avg(toInt128(x))` the sum is accumulated exactly as long as it fits into `Int128`, with `avg(toFloat64(x))` it is accumulated approximately.
In both cases the result is a `Float64`, so the mean itself is approximate for values beyond 2^53, e.g. `avg(toInt128(9007199254740993))` returns `9007199254740992`.
    )";
    FunctionDocumentation::Syntax syntax_avg = R"(
avg(x)
    )";
    FunctionDocumentation::Parameters parameters_avg = {};
    FunctionDocumentation::Arguments arguments_avg = {
        {"x", "Input values.", {"(U)Int*", "Float*", "Decimal", "Date", "Date32", "DateTime", "DateTime64(P)", "Time", "Time64(P)", "Interval"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_avg = {"Returns the arithmetic mean. For a numeric `x` the result is a `Float64`, and `NaN` if `x` is empty. For a date, time or interval `x` the result keeps the type of `x`: the mean is rounded to the nearest representable value, and an empty `x` gives the zero value of that type. If `x` is [`Nullable`](/reference/data-types/nullable), the result type is `Nullable(T)`, where `T` is the result type for the corresponding non-`Nullable` `x` (`Float64` for numeric inputs); an empty input returns `NULL`.", {"Float64", "Date", "Date32", "DateTime", "DateTime64(P)", "Time", "Time64(P)", "Interval"}};
    FunctionDocumentation::Examples examples_avg = {
    {
        "Basic usage",
        R"(
SELECT avg(x) FROM VALUES('x Int8', 0, 1, 2, 3, 4, 5);
        )",
        R"(
┌─avg(x)─┐
│    2.5 │
└────────┘
        )"
    },
    {
        "Empty table returns NaN",
        R"(
CREATE TABLE test (t UInt8) ENGINE = Memory;

SELECT avg(t) FROM test;
        )",
        R"(
┌─avg(t)─┐
│    nan │
└────────┘
        )"
    },
    {
        "Average of an interval",
        R"(
CREATE TABLE requests (req_id Int64, duration IntervalMillisecond) ENGINE = Memory;

INSERT INTO requests VALUES (1, 100), (2, 200), (3, 300);

SELECT avg(duration) AS avg_duration, toTypeName(avg_duration) FROM requests;
        )",
        R"(
┌─avg_duration─┬─toTypeName(avg_duration)─┐
│          200 │ IntervalMillisecond      │
└──────────────┴──────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_avg = {1, 1};
    FunctionDocumentation::Category category_avg = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_avg = {description_avg, syntax_avg, arguments_avg, parameters_avg, returned_value_avg, examples_avg, introduced_in_avg, category_avg};

    factory.registerFunction("avg", {createAggregateFunctionAvg, documentation_avg, {.variant_arguments_conversion = VariantArgumentsConversion::All}}, AggregateFunctionFactory::Case::Insensitive);
}
}
