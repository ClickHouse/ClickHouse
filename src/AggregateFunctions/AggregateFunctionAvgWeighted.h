#pragma once

#include <type_traits>
#include <AggregateFunctions/AggregateFunctionAvg.h>


namespace DB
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

#define FOR_AVG_WEIGHTED_SIGNED_VALUE_TYPES(M) M(Int8) M(Int16) M(Int32) M(Int64) M(Int128) M(Int256)
#define FOR_AVG_WEIGHTED_UNSIGNED_VALUE_TYPES(M) M(UInt8) M(UInt16) M(UInt32) M(UInt64) M(UInt128) M(UInt256) M(Float32) M(Float64)

/// `avgWeighted` with values of type `Value` and weights of type `weight_type`, null if `weight_type` is not supported.
template <typename Value>
IAggregateFunction * createAggregateFunctionAvgWeightedOfValues(const IDataType & weight_type, const DataTypes & argument_types)
{
    switch (WhichDataType(weight_type).idx)
    {
#define M(Weight) \
        case TypeIndex::Weight: \
            return new AggregateFunctionAvgWeighted<Value, Weight>(argument_types);
        FOR_AVG_WEIGHTED_SIGNED_VALUE_TYPES(M)
        FOR_AVG_WEIGHTED_UNSIGNED_VALUE_TYPES(M)
#undef M
        default:
            return nullptr;
    }
}

#define M(Value) \
    extern template IAggregateFunction * createAggregateFunctionAvgWeightedOfValues<Value>(const IDataType &, const DataTypes &);
FOR_AVG_WEIGHTED_SIGNED_VALUE_TYPES(M)
FOR_AVG_WEIGHTED_UNSIGNED_VALUE_TYPES(M)
#undef M

}
