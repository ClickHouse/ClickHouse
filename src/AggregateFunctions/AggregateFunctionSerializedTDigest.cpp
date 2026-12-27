#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>
#include <AggregateFunctions/Helpers.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/IDataType.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/TDigestSketchData.h>
#include <Columns/ColumnString.h>

#if USE_DATASKETCHES

namespace DB
{

namespace ErrorCodes
{
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{
template <typename T>
class AggregationFunctionSerializedTDigest final
    : public IAggregateFunctionDataHelper<TDigestSketchData<T>, AggregationFunctionSerializedTDigest<T>>
{
public:
    AggregationFunctionSerializedTDigest(const DataTypes & arguments, const Array & params)
        : IAggregateFunctionDataHelper<TDigestSketchData<T>, AggregationFunctionSerializedTDigest<T>>{arguments, params, createResultType()}
    {}

    AggregationFunctionSerializedTDigest()
        : IAggregateFunctionDataHelper<TDigestSketchData<T>, AggregationFunctionSerializedTDigest<T>>{}
    {}

    [[nodiscard]] String getName() const override { return "serializedTDigest"; }

    static DataTypePtr createResultType()
    {
        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void NO_SANITIZE_UNDEFINED ALWAYS_INLINE add(AggregateDataPtr place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        const auto & column = *columns[0];
        this->data(place).insertOriginal(column.getFloat64(row_num));
    }

    void NO_SANITIZE_UNDEFINED ALWAYS_INLINE mergeImpl(AggregateDataPtr place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).write(buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        this->data(place).read(buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        auto serialized_data = this->data(place).getSerializedData();
        assert_cast<ColumnString &>(to).insertData(reinterpret_cast<const char*>(serialized_data.data()), serialized_data.size());
    }
};

AggregateFunctionPtr createAggregateFunctionSerializedTDigest(
    const String & name,
    const DataTypes & argument_types,
    const Array & params,
    const Settings *)
{
    assertNoParameters(name, params);

    if (argument_types.size() != 1)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Incorrect number of arguments for aggregate function {}", name);

    const DataTypePtr & data_type = argument_types[0];

    /// The sketch stores `Float64` values. 128-bit and 256-bit integers are rejected, because adjacent values
    /// far outside of the `Float64` integer range would silently collapse into the same sketch item.
    WhichDataType which(*data_type);
    if (which.isNativeInteger() || which.isFloat())
    {
        /// createWithNumericType returns nullptr for numeric types outside FOR_NUMERIC_TYPES (e.g. Decimal).
        if (auto * function = createWithNumericType<AggregationFunctionSerializedTDigest>(*data_type, argument_types, params))
            return AggregateFunctionPtr(function);
    }

    throw Exception(
        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument for aggregate function {}", argument_types[0]->getName(), name);
}

}

void registerAggregateFunctionSerializedTDigest(AggregateFunctionFactory & factory);
void registerAggregateFunctionSerializedTDigest(AggregateFunctionFactory & factory)
{
    /// The Apache DataSketches state depends on the order of the input rows (and of the merged sketches),
    /// so the returned sketch bytes and the estimates derived from them are order-dependent.
    AggregateFunctionProperties properties = { .returns_default_when_only_null = true, .is_order_dependent = true };

    FunctionDocumentation::Description description = R"(
Creates a serialized TDigest sketch for approximate percentile estimation.

`NaN` values are skipped. Infinite values (`inf`, `-inf`) cannot be stored in a TDigest sketch, and the function throws an exception for them.
)";
    FunctionDocumentation::Syntax syntax = "serializedTDigest(expression)";
    FunctionDocumentation::Arguments arguments = {
        {"expression", "Numeric expression of an integer type of at most 64 bits or of a floating-point type. The values are stored in the sketch as `Float64`. 128-bit and 256-bit integers are not supported: convert them explicitly, e.g. with `toFloat64`.", {"Int*", "UInt*", "Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {
        "Serialized binary TDigest sketch.", {"String"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, {}, introduced_in, category};

    factory.registerFunction("serializedTDigest", {createAggregateFunctionSerializedTDigest, documentation, properties});
}

}

#endif
