#include <memory>
#include <type_traits>
#include <AggregateFunctions/AggregateFunctionAvg.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/FactoryHelpers.h>


namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

template <typename T>
using AvgWeightedFieldType = std::conditional_t<DecimalOrExtendedInt<T>,
        Float64, // no way to do UInt128 * UInt128, better cast to Float64
        NearestFieldType<T>>;

template <typename T, typename U>
using MaxFieldType = std::conditional_t<(sizeof(AvgWeightedFieldType<T>) > sizeof(AvgWeightedFieldType<U>)),
    AvgWeightedFieldType<T>, AvgWeightedFieldType<U>>;

template <typename Value, typename Weight>
class AggregateFunctionAvgWeighted final :
    public AggregateFunctionAvgBase<
        MaxFieldType<Value, Weight>, AvgWeightedFieldType<Weight>, AggregateFunctionAvgWeighted<Value, Weight>>
{
public:
    using Base = AggregateFunctionAvgBase<
        MaxFieldType<Value, Weight>, AvgWeightedFieldType<Weight>, AggregateFunctionAvgWeighted<Value, Weight>>;
    using Base::Base;

    using Numerator = typename Base::Numerator;
    using Denominator = typename Base::Denominator;
    using Fraction = typename Base::Fraction;

    void NO_SANITIZE_UNDEFINED add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        const auto & weights = static_cast<const ColumnVector<Weight> &>(*columns[1]);

        this->data(place).numerator += static_cast<Numerator>(
            static_cast<const ColumnVector<Value> &>(*columns[0]).getData()[row_num])
            * static_cast<Numerator>(weights.getData()[row_num]);

        this->data(place).denominator += static_cast<Denominator>(weights.getData()[row_num]);
    }

    void NO_SANITIZE_UNDEFINED addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena *,
        ssize_t if_argument_pos) const override
    {
        const auto * values = static_cast<const ColumnVector<Value> &>(*columns[0]).getData().data();
        const auto * weights = static_cast<const ColumnVector<Weight> &>(*columns[1]).getData().data();

        Numerator local_numerator{};
        Denominator local_denominator{};

        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            for (size_t i = row_begin; i < row_end; ++i)
            {
                if (flags[i])
                {
                    local_numerator += static_cast<Numerator>(values[i]) * static_cast<Numerator>(weights[i]);
                    local_denominator += static_cast<Denominator>(weights[i]);
                }
            }
        }
        else
        {
            for (size_t i = row_begin; i < row_end; ++i)
            {
                local_numerator += static_cast<Numerator>(values[i]) * static_cast<Numerator>(weights[i]);
                local_denominator += static_cast<Denominator>(weights[i]);
            }
        }

        this->data(place).numerator += local_numerator;
        this->data(place).denominator += local_denominator;
    }

    void NO_SANITIZE_UNDEFINED addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *,
        ssize_t if_argument_pos) const override
    {
        const auto * values = static_cast<const ColumnVector<Value> &>(*columns[0]).getData().data();
        const auto * weights = static_cast<const ColumnVector<Weight> &>(*columns[1]).getData().data();

        Numerator local_numerator{};
        Denominator local_denominator{};

        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            for (size_t i = row_begin; i < row_end; ++i)
            {
                if (!null_map[i] && flags[i])
                {
                    local_numerator += static_cast<Numerator>(values[i]) * static_cast<Numerator>(weights[i]);
                    local_denominator += static_cast<Denominator>(weights[i]);
                }
            }
        }
        else
        {
            for (size_t i = row_begin; i < row_end; ++i)
            {
                if (!null_map[i])
                {
                    local_numerator += static_cast<Numerator>(values[i]) * static_cast<Numerator>(weights[i]);
                    local_denominator += static_cast<Denominator>(weights[i]);
                }
            }
        }

        this->data(place).numerator += local_numerator;
        this->data(place).denominator += local_denominator;
    }

    [[nodiscard]] String getName() const override { return "avgWeighted"; }

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isCompilable() const override
    {
        if constexpr (!canBeNativeType<Weight>() || !canBeNativeType<Numerator>() || !canBeNativeType<Denominator>())
            return false;
        return Base::isCompilable();
    }

    void compileAddImpl(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const
    requires(canBeNativeType<Weight>() && canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * numerator_type = toNativeType<Numerator>(b);
        auto * numerator_ptr = aggregate_data_ptr;
        auto * numerator_value = b.CreateLoad(numerator_type, numerator_ptr);
        numerator_value->setAlignment(llvm::Align(alignof(Numerator)));

        auto numerator_data_type = toNativeDataType<Numerator>();
        auto * argument = nativeCast(b, arguments[0], numerator_data_type);
        auto * weight = nativeCast(b, arguments[1], numerator_data_type);

        llvm::Value * value_weight_multiplication = argument->getType()->isIntegerTy() ? b.CreateMul(argument, weight) : b.CreateFMul(argument, weight);
        auto * numerator_result_value = numerator_type->isIntegerTy() ? b.CreateAdd(numerator_value, value_weight_multiplication) : b.CreateFAdd(numerator_value, value_weight_multiplication);
        b.CreateStore(numerator_result_value, numerator_ptr)->setAlignment(llvm::Align(alignof(Numerator)));

        auto * denominator_type = toNativeType<Denominator>(b);

        static constexpr size_t denominator_offset = offsetof(Fraction, denominator);
        auto * denominator_ptr = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, denominator_offset);

        auto * weight_cast_to_denominator = nativeCast(b, arguments[1], toNativeDataType<Denominator>());

        auto * denominator_value = b.CreateLoad(denominator_type, denominator_ptr);
        denominator_value->setAlignment(llvm::Align(alignof(Denominator)));
        auto * denominator_value_updated = denominator_type->isIntegerTy() ? b.CreateAdd(denominator_value, weight_cast_to_denominator) : b.CreateFAdd(denominator_value, weight_cast_to_denominator);

        b.CreateStore(denominator_value_updated, denominator_ptr)->setAlignment(llvm::Align(alignof(Denominator)));
    }

    void
    compileMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr) const override
    {
        if constexpr (canBeNativeType<Weight>() && canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
            Base::compileMergeImpl(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
    }

    llvm::Value * compileGetResult(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        if constexpr (canBeNativeType<Weight>() && canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
            return Base::compileGetResultImpl(builder, aggregate_data_ptr);
        return nullptr;
    }

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        if constexpr (canBeNativeType<Weight>() && canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
            compileAddImpl(builder, aggregate_data_ptr, arguments);
    }

#endif

};

bool allowTypes(const DataTypePtr& left, const DataTypePtr& right) noexcept
{
    const WhichDataType l_dt(left);
    const WhichDataType r_dt(right);

    constexpr auto allow = [](WhichDataType t)
    {
        /// The 512-bit integers are not supported: the function has a kernel for every pair of the types of its arguments.
        return (t.isInt() || t.isUInt() || t.isNativeFloat()) && !t.isInt512() && !t.isUInt512();
    };

    return allow(l_dt) && allow(r_dt);
}

#define AT_SWITCH(LINE) \
    switch (which.idx) \
    { \
        LINE(Int8); LINE(Int16); LINE(Int32); LINE(Int64); LINE(Int128); LINE(Int256); \
        LINE(UInt8); LINE(UInt16); LINE(UInt32); LINE(UInt64); LINE(UInt128); LINE(UInt256); \
        LINE(Float32); LINE(Float64); \
        default: return nullptr; \
    }

template <class First, class ... TArgs>
IAggregateFunction * create(const IDataType & second_type, TArgs && ... args)
{
    const WhichDataType which(second_type);

#define LINE(Type) \
    case TypeIndex::Type:       return new AggregateFunctionAvgWeighted<First, Type>(std::forward<TArgs>(args)...)
    AT_SWITCH(LINE)
#undef LINE
}

// Not using helper functions because there are no templates for binary decimal/numeric function.
template <class... TArgs>
IAggregateFunction * create(const IDataType & first_type, const IDataType & second_type, TArgs && ... args)
{
    const WhichDataType which(first_type);

#define LINE(Type) \
    case TypeIndex::Type:       return create<Type, TArgs...>(second_type, std::forward<TArgs>(args)...)
    AT_SWITCH(LINE)
#undef LINE
}

AggregateFunctionPtr
createAggregateFunctionAvgWeighted(const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertNoParameters(name, parameters);
    assertBinary(name, argument_types);

    const auto data_type = static_cast<const DataTypePtr>(argument_types[0]);
    const auto data_type_weight = static_cast<const DataTypePtr>(argument_types[1]);

    if (!allowTypes(data_type, data_type_weight))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Types {} and {} are non-conforming as arguments for aggregate function {}",
                        data_type->getName(), data_type_weight->getName(), name);

    return AggregateFunctionPtr(create(*data_type, *data_type_weight, argument_types));
}

}

void registerAggregateFunctionAvgWeighted(AggregateFunctionFactory & factory);
void registerAggregateFunctionAvgWeighted(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description = R"(
Calculates the [weighted arithmetic mean](https://en.wikipedia.org/wiki/Weighted_arithmetic_mean).
    )";
    FunctionDocumentation::Syntax syntax = "avgWeighted(x, weight)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "Values.", {"(U)Int*", "Float*"}},
        {"weight", "Weights of the values.", {"(U)Int*", "Float*"}}
    };
    FunctionDocumentation::Parameters parameters = {};
    FunctionDocumentation::ReturnedValue returned_value = {"Returns `NaN` if all the weights are equal to 0 or the supplied weights parameter is empty, or the weighted mean otherwise.", {"Float64"}};
    FunctionDocumentation::Examples examples = {
    {
        "Usage example",
        R"(
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Int8', (4, 1), (1, 0), (10, 2))
        )",
        R"(
┌─avgWeighted(x, w)─┐
│                 8 │
└───────────────────┘
        )"
    },
    {
        "Mixed integer and float weights",
        R"(
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Float64', (4, 1), (1, 0), (10, 2))
        )",
        R"(
┌─avgWeighted(x, w)─┐
│                 8 │
└───────────────────┘
        )"
    },
    {
        "All weights are zero returns NaN",
        R"(
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Int8', (0, 0), (1, 0), (10, 0))
        )",
        R"(
┌─avgWeighted(x, w)─┐
│               nan │
└───────────────────┘
        )"
    },
    {
        "Empty table returns NaN",
        R"(
CREATE TABLE test (t UInt8) ENGINE = Memory;
SELECT avgWeighted(t, t) FROM test
        )",
        R"(
┌─avgWeighted(t, t)─┐
│               nan │
└───────────────────┘
        )"
    }
    };
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation::IntroducedIn introduced_in = {20, 1};
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};
    factory.registerFunction("avgWeighted", {createAggregateFunctionAvgWeighted, documentation, {.variant_arguments_conversion = VariantArgumentsConversion::All}});
}

}
