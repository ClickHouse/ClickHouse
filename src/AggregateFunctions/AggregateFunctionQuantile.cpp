#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionQuantile.h>
#include <AggregateFunctions/Helpers.h>
#include <AggregateFunctions/ReservoirSampler.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <Interpreters/GatherFunctionQuantileVisitor.h>
#include <Common/NaNUtils.h>

namespace DB
{

struct Settings;

namespace ErrorCodes
{
extern const int TOO_FEW_ARGUMENTS_FOR_FUNCTION;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
extern const int NOT_IMPLEMENTED;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int BAD_ARGUMENTS;
}

bool checkQuantileFunctionArguments(
    const char * name, bool returns_many, size_t num_levels, const DataTypes & argument_types, QuantileSecondArgument second_argument)
{
    if (!returns_many && num_levels > 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Aggregate function {} requires one level parameter or less", name);

    switch (second_argument)
    {
        case QuantileSecondArgument::None:
        {
            assertUnary(name, argument_types);
            return false;
        }
        case QuantileSecondArgument::Weight:
        case QuantileSecondArgument::Determinator:
        {
            assertBinary(name, argument_types);
            if (!isUInt(argument_types[1]))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Second argument (weight) for function {} must be unsigned integer, but it has type {}",
                    name,
                    argument_types[1]->getName());

            /// Only a weight is checked: the determinator of `quantileDeterministic` may be any value of its type.
            if (second_argument == QuantileSecondArgument::Determinator)
                return false;

            const WhichDataType which_weight(argument_types[1]);
            return which_weight.isUInt128() || which_weight.isUInt256() || which_weight.isUInt512();
        }
        case QuantileSecondArgument::Float:
        {
            assertBinary(name, argument_types);
            if (!isFloat(argument_types[1]))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Second argument for function {} must be float, but it has type {}",
                    name,
                    argument_types[1]->getName());
            return false;
        }
    }
}

Float64 getQuantileRelativeAccuracyParameter(const char * name, const Array & params)
{
    if (params.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Aggregate function {} requires at least one param", name);

    const auto & relative_accuracy_field = params[0];
    if (relative_accuracy_field.getType() != Field::Types::Float64)
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Aggregate function {} requires relative accuracy parameter with Float64 type", name);

    const Float64 relative_accuracy = relative_accuracy_field.safeGet<Float64>();

    if (relative_accuracy <= 0 || relative_accuracy >= 1 || isNaN(relative_accuracy))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Aggregate function {} requires relative accuracy parameter with value between 0 and 1 but is {}",
            name,
            relative_accuracy);

    /// Throw exception if the relative accuracy is too small.
    /// This is to avoid the case where the user specifies a relative accuracy that is too small
    /// and the sketch is not able to allocate enough memory to satisfy the accuracy requirement.
    if (relative_accuracy < 1e-6)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Aggregate function {} requires relative accuracy parameter with value greater than 1e-6 but is {}",
            name,
            relative_accuracy);

    return relative_accuracy;
}

ssize_t getQuantileAccuracyParameter(const char * name, const Array & params)
{
    if (params.empty())
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Aggregate function {} requires at least one param", name);

    const auto & accuracy_field = params[0];
    if (!isInt64OrUInt64FieldType(accuracy_field.getType()))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Aggregate function {} requires accuracy parameter with integer type", name);

    const ssize_t accuracy = accuracy_field.getType() == Field::Types::Int64
        ? accuracy_field.safeGet<Int64>()
        : static_cast<ssize_t>(accuracy_field.safeGet<UInt64>());

    if (accuracy <= 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Aggregate function {} requires accuracy parameter with positive value but is {}", name, accuracy);

    return accuracy;
}

void checkQuantileWeightFitsInUInt64(const IColumn & column, size_t row_num, const char * name)
{
    const Field weight = column[row_num];
    bool fits = false;
    if (weight.getType() == Field::Types::UInt128)
        fits = weight.safeGet<UInt128>() <= std::numeric_limits<UInt64>::max();
    else if (weight.getType() == Field::Types::UInt256)
        fits = weight.safeGet<UInt256>() <= std::numeric_limits<UInt64>::max();
    else
        fits = weight.safeGet<UInt512>() <= std::numeric_limits<UInt64>::max();
    if (!fits)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The weight {} of function {} is too large: weights are at most the maximum of UInt64",
            weight.dump(), name);
}

bool haveSameQuantileStateRepresentation(const IAggregateFunction & lhs, const IAggregateFunction & rhs)
{
    return GatherFunctionQuantileData::toFusedNameOrSelf(lhs.getName()) == GatherFunctionQuantileData::toFusedNameOrSelf(rhs.getName())
        && lhs.haveEqualArgumentTypes(rhs);
}

static DataTypePtr getNormalizedQuantileStateTypeWithParams(const char * name, const DataTypes & argument_types, const Array & params)
{
    AggregateFunctionProperties properties;
    return make_intrusive<DataTypeAggregateFunction>(
        AggregateFunctionFactory::instance().get(
            GatherFunctionQuantileData::toFusedNameOrSelf(name), NullsAction::EMPTY, argument_types, params, properties),
        argument_types,
        params);
}

DataTypePtr getNormalizedQuantileStateType(const char * name, const DataTypes & argument_types)
{
    return getNormalizedQuantileStateTypeWithParams(name, argument_types, Array{1});
}

DataTypePtr getNormalizedQuantileDDStateType(const char * name, const DataTypes & argument_types, Float64 relative_accuracy)
{
    return getNormalizedQuantileStateTypeWithParams(name, argument_types, Array{relative_accuracy, 1});
}

DataTypePtr getNormalizedQuantileGKStateType(const char * name, const DataTypes & argument_types, ssize_t accuracy)
{
    return getNormalizedQuantileStateTypeWithParams(name, argument_types, Array{accuracy, 1});
}

namespace
{

/** Quantile calculation with "reservoir sample" algorithm.
  * It collects pseudorandom subset of limited size from a stream of values,
  *  and approximate quantile from it.
  * The result is non-deterministic. Also look at QuantileReservoirSamplerDeterministic.
  *
  * This algorithm is quite inefficient in terms of precision for memory usage,
  *  but very efficient in CPU (though less efficient than QuantileTiming and than QuantileExact for small sets).
  */
template <typename Value>
struct QuantileReservoirSampler
{
    using Data = ReservoirSampler<Value, ReservoirSamplerOnEmpty::RETURN_NAN_OR_ZERO>;
    Data data;

    void add(const Value & x) { data.insert(x); }

    void addMany(const Value * __restrict values, size_t count) { data.insertMany(values, count); }

    void addManySame(const Value & value, size_t count) { data.insertManySame(value, count); }

    template <bool keep_nonzero>
    void addManyFiltered(const Value * __restrict values, size_t count, const UInt8 * __restrict mask)
    {
        data.template insertManyFiltered<keep_nonzero>(values, count, mask);
    }

    template <typename Weight>
    void add(const Value &, const Weight &)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method add with weight is not implemented for ReservoirSampler");
    }

    void merge(const QuantileReservoirSampler & rhs) { data.merge(rhs.data); }

    void serialize(WriteBuffer & buf) const { data.write(buf); }

    void deserialize(ReadBuffer & buf) { data.read(buf); }

    /// Get the value of the `level` quantile. The level must be between 0 and 1.
    Value get(Float64 level)
    {
        if (data.empty())
            return {};

        if constexpr (is_decimal<Value>)
            return data.quantileInterpolatedDecimal(level);
        else
            return static_cast<Value>(data.quantileInterpolated(level));
    }

    /// Get the `size` values of `levels` quantiles. Write `size` results starting with `result` address.
    /// indices - an array of index levels such that the corresponding elements will go in ascending order.
    void getMany(const Float64 * levels, const size_t * indices, size_t size, Value * result)
    {
        bool is_empty = data.empty();

        for (size_t i = 0; i < size; ++i)
        {
            if (is_empty)
            {
                result[i] = Value{};
            }
            else
            {
                if constexpr (is_decimal<Value>)
                    result[indices[i]] = data.quantileInterpolatedDecimal(levels[indices[i]]);
                else
                    result[indices[i]] = Value(data.quantileInterpolated(levels[indices[i]]));
            }
        }
    }

    /// The same, but in the case of an empty state, NaN is returned.
    Float64 getFloat(Float64 level) { return data.quantileInterpolated(level); }

    void getManyFloat(const Float64 * levels, const size_t * indices, size_t size, Float64 * result)
    {
        for (size_t i = 0; i < size; ++i)
            result[indices[i]] = data.quantileInterpolated(levels[indices[i]]);
    }
};


template <typename Value, bool float_return>
using FuncQuantile = AggregateFunctionQuantileCreator<
    Value,
    QuantileReservoirSampler<Value>,
    NameQuantile,
    void,
    std::conditional_t<float_return, Float64, void>,
    false,
    false>;
template <typename Value, bool float_return>
using FuncQuantiles = AggregateFunctionQuantileCreator<
    Value,
    QuantileReservoirSampler<Value>,
    NameQuantiles,
    void,
    std::conditional_t<float_return, Float64, void>,
    true,
    false>;

template <template <typename, bool> class Function>
AggregateFunctionPtr
createAggregateFunctionQuantile(const std::string & name, const DataTypes & argument_types, const Array & params, const Settings *)
{
    if (argument_types.empty())
        throw Exception(ErrorCodes::TOO_FEW_ARGUMENTS_FOR_FUNCTION, "Aggregate function {} requires at least one argument", name);

    const DataTypePtr & argument_type = argument_types[0];
    WhichDataType which(argument_type);

#define DISPATCH(TYPE) \
    if (which.idx == TypeIndex::TYPE) \
        return Function<TYPE, true>::create(argument_types, params);
    FOR_BASIC_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH
    if (which.idx == TypeIndex::Date)
        return Function<DataTypeDate::FieldType, false>::create(argument_types, params);
    if (which.idx == TypeIndex::DateTime)
        return Function<DataTypeDateTime::FieldType, false>::create(argument_types, params);

    if (which.idx == TypeIndex::Decimal32)
        return Function<Decimal32, false>::create(argument_types, params);
    if (which.idx == TypeIndex::Decimal64)
        return Function<Decimal64, false>::create(argument_types, params);
    if (which.idx == TypeIndex::Decimal128)
        return Function<Decimal128, false>::create(argument_types, params);
    if (which.idx == TypeIndex::Decimal256)
        return Function<Decimal256, false>::create(argument_types, params);
    if (which.idx == TypeIndex::Decimal512)
        return Function<Decimal512, false>::create(argument_types, params);
    if (which.idx == TypeIndex::DateTime64)
        return Function<DateTime64, false>::create(argument_types, params);

    if (which.idx == TypeIndex::Int128)
        return Function<Int128, true>::create(argument_types, params);
    if (which.idx == TypeIndex::UInt128)
        return Function<UInt128, true>::create(argument_types, params);
    if (which.idx == TypeIndex::Int256)
        return Function<Int256, true>::create(argument_types, params);
    if (which.idx == TypeIndex::UInt256)
        return Function<UInt256, true>::create(argument_types, params);
    if (which.idx == TypeIndex::Int512)
        return Function<Int512, true>::create(argument_types, params);
    if (which.idx == TypeIndex::UInt512)
        return Function<UInt512, true>::create(argument_types, params);

    throw Exception(
        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument for aggregate function {}", argument_type->getName(), name);
}

}

void registerAggregateFunctionsQuantile(AggregateFunctionFactory & factory);
void registerAggregateFunctionsQuantile(AggregateFunctionFactory & factory)
{
    /// For aggregate functions returning array we cannot return NULL on empty set.
    AggregateFunctionProperties properties = {.returns_default_when_only_null = true, .variant_arguments_conversion = VariantArgumentsConversion::All};

    FunctionDocumentation::Description description = R"(
Computes an approximate [`quantile`](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

This function applies [reservoir sampling](https://en.wikipedia.org/wiki/Reservoir_sampling) with a reservoir size up to 8192 and a random number generator for sampling.
The result is non-deterministic.
To get an exact quantile, use the [`quantileExact`](/reference/functions/aggregate-functions/quantileExact#quantileExact) function.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

Note that for an empty numeric sequence, `quantile` will return NaN, but its `quantile*` variants will return either NaN or a default value for the sequence type, depending on the variant.
    )";
    FunctionDocumentation::Syntax syntax = R"(
quantile(level)(expr)
    )";
    FunctionDocumentation::Arguments arguments
        = {{"expr",
            "Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`.",
            {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}}};
    FunctionDocumentation::Parameters parameters
        = {{"level",
            "Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of "
            "`[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median.",
            {"Float"}}};
    FunctionDocumentation::ReturnedValue returned_value
        = {"Approximate quantile of the specified level. Numeric arguments produce `Float64`, while `Decimal`, `Date`, `DateTime` and "
           "`DateTime64` arguments keep their input format.",
           {"Float64", "Decimal*", "Date", "DateTime", "DateTime64"}};
    FunctionDocumentation::Examples examples
        = {{"Computing quantile",
            R"(
CREATE TABLE t (val UInt32) ENGINE = Memory;
INSERT INTO t VALUES (1), (1), (2), (3);

SELECT quantile(val) FROM t;
        )",
            R"(
┌─quantile(val)─┐
│           1.5 │
└───────────────┘
        )"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction(NameQuantile::name, {createAggregateFunctionQuantile<FuncQuantile>, documentation, {.variant_arguments_conversion = VariantArgumentsConversion::All}});

    FunctionDocumentation::Description description_quantiles = R"(
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously.

This function applies [reservoir sampling](https://en.wikipedia.org/wiki/Reservoir_sampling) with a reservoir size up to 8192 and a random number generator for sampling.
The result is non-deterministic.

Using `quantiles` is more efficient than calling multiple individual `quantile` functions when you need multiple quantile values, as all quantiles are calculated in a single pass through the data.
    )";
    FunctionDocumentation::Syntax syntax_quantiles = R"(
quantiles(level1, level2, ...)(expr)
    )";
    FunctionDocumentation::Arguments arguments_quantiles
        = {{"expr",
            "Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`.",
            {"(U)Int*", "Int128", "UInt128", "Int256", "UInt256", "Float*", "Decimal*", "Date", "DateTime", "DateTime64"}}};
    FunctionDocumentation::Parameters parameters_quantiles
        = {{"level",
            "Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range "
            "of `[0.01, 0.99]`.",
            {"Float*"}}};
    FunctionDocumentation::ReturnedValue returned_value_quantiles
        = {"Array of approximate quantiles of the specified levels in the same order as the levels were specified. Numeric arguments "
           "produce `Float64`, while `Decimal`, `Date`, `DateTime` and `DateTime64` arguments keep their input format.",
           {"Array(Float64)", "Array(Decimal*)", "Array(Date)", "Array(DateTime)", "Array(DateTime64)"}};
    FunctionDocumentation::Examples examples_quantiles
        = {{"Computing multiple quantiles efficiently",
            R"(
CREATE TABLE t (val UInt32) ENGINE = Memory;
INSERT INTO t VALUES (1), (1), (2), (3), (4), (5), (6), (7), (8), (9), (10);

SELECT quantiles(0.25, 0.5, 0.75, 0.9)(val) FROM t;
        )",
            R"(
┌─quantiles(0.25, 0.5, 0.75, 0.9)(val)─┐
│ [2.5,5,7.5,9]                        │
└──────────────────────────────────────┘
        )"}};
    FunctionDocumentation::IntroducedIn introduced_in_quantiles = {1, 1};
    FunctionDocumentation::Category category_quantiles = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_quantiles
        = {description_quantiles,
           syntax_quantiles,
           arguments_quantiles,
           parameters_quantiles,
           returned_value_quantiles,
           examples_quantiles,
           introduced_in_quantiles,
           category_quantiles};

    factory.registerFunction(NameQuantiles::name, {createAggregateFunctionQuantile<FuncQuantiles>, documentation_quantiles, properties});

    /// 'median' is an alias for 'quantile'
    factory.registerAlias("median", NameQuantile::name);
}

}
