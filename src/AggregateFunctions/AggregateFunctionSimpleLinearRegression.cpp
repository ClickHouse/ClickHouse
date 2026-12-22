#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnTuple.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeTuple.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/arithmeticOverflow.h>
#include <limits>


namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

struct AggregateFunctionSimpleLinearRegressionData final
{
    size_t count = 0;
    Float64 sum_x = 0;
    Float64 sum_y = 0;
    Float64 sum_xx = 0;
    Float64 sum_xy = 0;

    void add(Float64 x, Float64 y)
    {
        count += 1;
        sum_x += x;
        sum_y += y;
        sum_xx += x * x;
        sum_xy += x * y;
    }

    void merge(const AggregateFunctionSimpleLinearRegressionData & other)
    {
        size_t merged_count = 0;
        if (common::addOverflow(count, other.count, merged_count))
            throw Exception(
                ErrorCodes::ARGUMENT_OUT_OF_BOUND,
                "Cannot merge states of aggregate function simpleLinearRegression: the number of rows ({} + {}) does not fit into UInt64",
                count,
                other.count);

        count = merged_count;
        sum_x += other.sum_x;
        sum_y += other.sum_y;
        sum_xx += other.sum_xx;
        sum_xy += other.sum_xy;
    }

    void serialize(WriteBuffer & buf) const
    {
        writeBinaryLittleEndian(count, buf);
        writeBinaryLittleEndian(sum_x, buf);
        writeBinaryLittleEndian(sum_y, buf);
        writeBinaryLittleEndian(sum_xx, buf);
        writeBinaryLittleEndian(sum_xy, buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        readBinaryLittleEndian(count, buf);
        readBinaryLittleEndian(sum_x, buf);
        readBinaryLittleEndian(sum_y, buf);
        readBinaryLittleEndian(sum_xx, buf);
        readBinaryLittleEndian(sum_xy, buf);
    }

    [[nodiscard]] Float64 getK() const
    {
        Float64 divisor = sum_xx * static_cast<Float64>(count) - sum_x * sum_x;

        if (divisor == 0)
            return std::numeric_limits<Float64>::quiet_NaN();

        return (sum_xy * static_cast<Float64>(count) - sum_x * sum_y) / divisor;
    }

    [[nodiscard]] Float64 getB(Float64 k) const
    {
        if (count == 0)
            return std::numeric_limits<Float64>::quiet_NaN();

        return (sum_y - k * sum_x) / static_cast<Float64>(count);
    }
};

/// Calculates simple linear regression parameters.
/// Result is a tuple (k, b) for y = k * x + b equation, solved by least squares approximation.
class AggregateFunctionSimpleLinearRegression final : public IAggregateFunctionDataHelper<
    AggregateFunctionSimpleLinearRegressionData,
    AggregateFunctionSimpleLinearRegression>
{
public:
    AggregateFunctionSimpleLinearRegression(
        const DataTypes & arguments,
        const Array & params
    ):
        IAggregateFunctionDataHelper<
            AggregateFunctionSimpleLinearRegressionData,
            AggregateFunctionSimpleLinearRegression
        > {arguments, params, createResultType()}
    {
        // notice: arguments has been checked before
    }

    String getName() const override
    {
        return "simpleLinearRegression";
    }

    void add(
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        size_t row_num,
        Arena *
    ) const override
    {
        Float64 x = columns[0]->getFloat64(row_num);
        Float64 y = columns[1]->getFloat64(row_num);

        data(place).add(x, y);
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

    static DataTypePtr createResultType()
    {
        DataTypes types
        {
            make_intrusive<DataTypeNumber<Float64>>(),
            make_intrusive<DataTypeNumber<Float64>>(),
        };

        Strings names
        {
            "k",
            "b",
        };

        return make_intrusive<DataTypeTuple>(
            std::move(types),
            std::move(names)
        );
    }

    bool allocatesMemoryInArena() const override { return false; }

    void insertResultInto(
        AggregateDataPtr __restrict place,
        IColumn & to,
        Arena *) const override
    {
        Float64 k = data(place).getK();
        Float64 b = data(place).getB(k);

        auto & col_tuple = assert_cast<ColumnTuple &>(to);
        auto & col_k = assert_cast<ColumnVector<Float64> &>(col_tuple.getColumn(0));
        auto & col_b = assert_cast<ColumnVector<Float64> &>(col_tuple.getColumn(1));

        col_k.getData().push_back(k);
        col_b.getData().push_back(b);
    }
};


AggregateFunctionPtr createAggregateFunctionSimpleLinearRegression(
    const String & name,
    const DataTypes & arguments,
    const Array & params,
    const Settings *)
{
    assertNoParameters(name, params);
    assertBinary(name, arguments);

    if (!isNumber(arguments[0]) || !isNumber(arguments[1]))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Illegal types ({}, {}) of arguments of aggregate function {}, must "
            "be Native Ints, Native UInts or Floats", arguments[0]->getName(), arguments[1]->getName(), name);

    return std::make_shared<AggregateFunctionSimpleLinearRegression>(arguments, params);
}

}

void registerAggregateFunctionSimpleLinearRegression(AggregateFunctionFactory & factory);
void registerAggregateFunctionSimpleLinearRegression(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description_simpleLinearRegression = R"(
Performs simple (unidimensional) linear regression.
    )";
    FunctionDocumentation::Syntax syntax_simpleLinearRegression = R"(
simpleLinearRegression(x, y)
    )";
    FunctionDocumentation::Parameters parameters_simpleLinearRegression = {};
    FunctionDocumentation::Arguments arguments_simpleLinearRegression = {
        {"x", "Column with explanatory variable values.", {"Float64"}},
        {"y", "Column with dependent variable values.", {"Float64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value_simpleLinearRegression = {"Returns constants `(k, b)` of the resulting line `y = k*x + b`.", {"Tuple(Float64, Float64)"}};
    FunctionDocumentation::Examples examples_simpleLinearRegression = {
    {
        "Perfect linear fit",
        R"(
SELECT arrayReduce('simpleLinearRegression', [0, 1, 2, 3], [0, 1, 2, 3]);
        )",
        R"(
┌─arrayReduce('simpleLinearRegression', [0, 1, 2, 3], [0, 1, 2, 3])─┐
├───────────────────────────────k─┬───────────────────────────────b─┤
│                               1 │                               0 │
└─────────────────────────────────┴─────────────────────────────────┘
        )"
    },
    {
        "Linear fit with offset",
        R"(
SELECT arrayReduce('simpleLinearRegression', [0, 1, 2, 3], [3, 4, 5, 6]);
        )",
        R"(
┌─arrayReduce('simpleLinearRegression', [0, 1, 2, 3], [3, 4, 5, 6])─┐
├───────────────────────────────k─┬───────────────────────────────b─┤
│                               1 │                               3 │
└─────────────────────────────────┴─────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_simpleLinearRegression = {20, 1};
    FunctionDocumentation::Category category_simpleLinearRegression = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_simpleLinearRegression = {description_simpleLinearRegression, syntax_simpleLinearRegression, arguments_simpleLinearRegression, parameters_simpleLinearRegression, returned_value_simpleLinearRegression, examples_simpleLinearRegression, introduced_in_simpleLinearRegression, category_simpleLinearRegression};

    factory.registerFunction("simpleLinearRegression", {createAggregateFunctionSimpleLinearRegression, documentation_simpleLinearRegression, {.variant_arguments_conversion = VariantArgumentsConversion::All}});
}

}
