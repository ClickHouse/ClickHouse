#pragma once

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnVector.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Interpreters/Context_fwd.h>
#include <base/TypeLists.h>
#include <base/range.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int PARAMETER_OUT_OF_BOUND;
}


template <typename Impl, typename Name>
struct FunctionBitTestMany final : public IFunction
{
public:
    static constexpr auto name = Name::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionBitTestMany>(); }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return true; }
    /// A non-constant bit position out of range throws for some rows only. Wide bit positions are rejected for every row.
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & arguments) const override
    {
        if (arguments.empty() || !isInteger(removeNullable(recursiveRemoveLowCardinality(arguments[0].type))))
            return false;

        bool has_non_const_position = false;
        for (size_t i = 1; i < arguments.size(); ++i)
        {
            if (!isNativeUInt(removeNullable(recursiveRemoveLowCardinality(arguments[i].type))))
                return false;
            has_non_const_position |= !arguments[i].is_const;
        }
        return has_non_const_position;
    }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }

    [[nodiscard]] String getSignatureString() const override
    {
        /// The value can be a wide integer (up to 512 bits, see `executeImpl`),
        /// but a bit position must be a native unsigned integer.
        return "(Integer, NativeUInt, ...) -> UInt8";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto * value_col = arguments.front().column.get();

        ColumnPtr res;
        TypeListUtils::forEach(TypeListConcat<TypeListNativeInt, TypeList<UInt128, UInt256, UInt512, Int128, Int256, Int512>>{}, [&]<typename T>(TypeList<T>)
        {
            if (!res)
                res = execute<T>(arguments, result_type, value_col, input_rows_count);
        });
        if (!res)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}", value_col->getName(), getName());

        return res;
    }

private:
    template <typename T>
    ColumnPtr execute(
            const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type,
            const IColumn * const value_col_untyped,
            size_t input_rows_count) const
    {
        if (const auto value_col = checkAndGetColumn<ColumnVector<T>>(value_col_untyped))
        {
            bool is_const = false;
            const auto const_mask = createConstMaskIfConst<T>(arguments, is_const);
            const auto & val = value_col->getData();

            auto out_col = ColumnVector<UInt8>::create(input_rows_count);
            auto & out = out_col->getData();

            if (is_const)
            {
                for (size_t i = 0; i < input_rows_count; ++i)
                    out[i] = Impl::apply(val[i], const_mask);
            }
            else
            {
                const auto mask = createMask<T>(input_rows_count, arguments);

                for (size_t i = 0; i < input_rows_count; ++i)
                    out[i] = Impl::apply(val[i], mask[i]);
            }

            return out_col;
        }
        if (const auto value_col_const = checkAndGetColumnConst<ColumnVector<T>>(value_col_untyped))
        {
            bool is_const = false;
            const auto const_mask = createConstMaskIfConst<T>(arguments, is_const);
            const auto val = value_col_const->template getValue<T>();

            if (is_const)
            {
                return result_type->createColumnConst(input_rows_count, toField(Impl::apply(val, const_mask)));
            }

            const auto mask = createMask<T>(input_rows_count, arguments);
            auto out_col = ColumnVector<UInt8>::create(input_rows_count);

            auto & out = out_col->getData();

            for (size_t i = 0; i < input_rows_count; ++i)
                out[i] = Impl::apply(val, mask[i]);

            return out_col;
        }

        return nullptr;
    }

    template <typename ValueType>
    ValueType createConstMaskIfConst(const ColumnsWithTypeAndName & arguments, bool & out_is_const) const
    {
        out_is_const = true;
        ValueType mask = 0;

        for (size_t i = 1; i < arguments.size(); ++i)
        {
            if (addToConstMaskImpl<UInt8>(mask, arguments[i].column.get())
                || addToConstMaskImpl<UInt16>(mask, arguments[i].column.get())
                || addToConstMaskImpl<UInt32>(mask, arguments[i].column.get())
                || addToConstMaskImpl<UInt64>(mask, arguments[i].column.get()))
                continue;

            out_is_const = false;
            return {};
        }

        return mask;
    }

    template <typename PosType, typename ValueType>
    bool NO_SANITIZE_UNDEFINED addToConstMaskImpl(ValueType & mask, const IColumn * const pos_col_untyped) const
    {
        if (const auto pos_col_const = checkAndGetColumnConst<ColumnVector<PosType>>(pos_col_untyped))
        {
            const auto pos = pos_col_const->template getValue<PosType>();
            if (pos >= 8 * sizeof(ValueType))
                throw Exception(
                    ErrorCodes::PARAMETER_OUT_OF_BOUND,
                    "The bit position argument {} is out of bounds for number",
                    static_cast<UInt64>(pos));

            mask = static_cast<ValueType>(mask | (static_cast<ValueType>(1) << pos));
            return true;
        }

        return false;
    }

    template <typename ValueType>
    [[nodiscard]] PaddedPODArray<ValueType> createMask(const size_t size, const ColumnsWithTypeAndName & arguments) const
    {
        PaddedPODArray<ValueType> mask(size, ValueType{});

        for (size_t i = 1; i < arguments.size(); ++i)
        {
            const auto * pos_col = arguments[i].column.get();

            if (!addToMaskImpl<UInt8>(mask, pos_col)
                && !addToMaskImpl<UInt16>(mask, pos_col)
                && !addToMaskImpl<UInt32>(mask, pos_col)
                && !addToMaskImpl<UInt64>(mask, pos_col))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}", pos_col->getName(), getName());
        }

        return mask;
    }

    template <typename PosType, typename ValueType>
    bool NO_SANITIZE_UNDEFINED addToMaskImpl(PaddedPODArray<ValueType> & mask, const IColumn * const pos_col_untyped) const
    {
        if (const auto pos_col = checkAndGetColumn<ColumnVector<PosType>>(pos_col_untyped))
        {
            const auto & pos = pos_col->getData();

            for (size_t i = 0; i < mask.size(); ++i)
                if (pos[i] < 8 * sizeof(ValueType))
                    mask[i] = static_cast<ValueType>(mask[i] | (static_cast<ValueType>(1) << pos[i]));
                else
                    throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
                                    "The bit position argument {} is out of bounds for number", static_cast<UInt64>(pos[i]));

            return true;
        }
        if (const auto pos_col_const = checkAndGetColumnConst<ColumnVector<PosType>>(pos_col_untyped))
        {
            const auto & pos = pos_col_const->template getValue<PosType>();
            if (pos >= 8 * sizeof(ValueType))
                throw Exception(
                    ErrorCodes::PARAMETER_OUT_OF_BOUND,
                    "The bit position argument {} is out of bounds for number",
                    static_cast<UInt64>(pos));

            const auto new_mask = ValueType(1) << pos;

            for (size_t i = 0; i < mask.size(); ++i)
                mask[i] = static_cast<ValueType>(mask[i] | new_mask);

            return true;
        }

        return false;
    }
};

}
