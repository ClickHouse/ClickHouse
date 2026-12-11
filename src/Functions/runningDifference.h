#pragma once
#include <Columns/ColumnNullable.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/NumberTraits.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Common/assert_cast.h>

#include <optional>

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_deprecated_error_prone_window_functions;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int DEPRECATED_FUNCTION;
}


template <bool is_first_line_zero>
struct FunctionRunningDifferenceName;

template <>
struct FunctionRunningDifferenceName<true>
{
    static constexpr auto name = "runningDifference";
};

template <>
struct FunctionRunningDifferenceName<false>
{
    static constexpr auto name = "runningDifferenceStartingWithFirstValue";
};

/** Calculate difference of consecutive values in columns.
  * So, result of function depends on partition of data to columns and on order of data in columns.
  */
template <bool is_first_line_zero>
class FunctionRunningDifferenceImpl final : public IFunction
{
private:
    /// It is possible to track value from previous columns, to calculate continuously across all columns. Not implemented.

    template <typename Src, typename Dst>
    static NO_SANITIZE_UNDEFINED void process(PaddedSpan<const Src> src, PaddedPODArray<Dst> & dst, std::optional<NullMapView> null_map)
    {
        size_t size = src.size();
        dst.resize(size);

        if (size == 0)
            return;

        /// It is possible to SIMD optimize this loop. By no need for that in practice.

        Src prev{};
        bool has_prev_value = false;

        for (size_t i = 0; i < size; ++i)
        {
            if (null_map && (*null_map)[i])
            {
                dst[i] = Dst{};
                continue;
            }

            Src cur = src[i];
            if (!has_prev_value)
            {
                dst[i] = is_first_line_zero ? Dst{} : static_cast<Dst>(cur);
                prev = cur;
                has_prev_value = true;
            }
            else
            {
                if constexpr (is_integer<Src> && is_unsigned_v<Src> && sizeof(Src) >= sizeof(Dst))
                {
                    /// `Src` is unsigned and `Dst` is no wider than `Src`
                    /// (e.g. `UInt64 -> Int64`, `UInt128 -> Int128`,
                    /// `UInt256 -> Int256`). Subtract in the source domain
                    /// where wrapping is well defined, then reinterpret the
                    /// result into `Dst`. This preserves the historical
                    /// behaviour (which relied on usual arithmetic
                    /// conversions promoting both operands to `Src`) and
                    /// avoids signed-overflow undefined behaviour for
                    /// values near the boundary of the signed range.
                    Src diff = cur - prev;
                    dst[i] = static_cast<Dst>(diff);
                }
                else
                {
                    /// `Dst` is strictly wider than `Src` (e.g. `UInt32 -> Int64`,
                    /// `Int32 -> Int64`), or the types match (floating point,
                    /// same-width signed integers). Subtraction in `Dst`
                    /// preserves the mathematical result for widened cases
                    /// and matches the pre-existing behaviour otherwise.
                    /// Same-width signed overflow (e.g. `Int64 -> Int64`)
                    /// remains tolerated under `NO_SANITIZE_UNDEFINED`. The
                    /// explicit casts on both operands avoid the
                    /// `-Wdouble-promotion` warning for floating sources.
                    dst[i] = static_cast<Dst>(cur) - static_cast<Dst>(prev);
                }
                prev = cur;
            }
        }
    }

    /// Result type is same as result of subtraction of argument types.
    template <typename SrcFieldType>
    using DstFieldType = typename NumberTraits::ResultOfSubtraction<SrcFieldType, SrcFieldType>::Type;

    /// Call polymorphic lambda with tag argument of concrete field type of src_type.
    template <typename F>
    void dispatchForSourceType(const IDataType & src_type, F && f) const
    {
        WhichDataType which(src_type);

        if (which.isUInt8())
            f(UInt8());
        else if (which.isUInt16())
            f(UInt16());
        else if (which.isUInt32())
            f(UInt32());
        else if (which.isUInt64())
            f(UInt64());
        else if (which.isUInt128())
            f(UInt128());
        else if (which.isUInt256())
            f(UInt256());
        else if (which.isUInt512())
            f(UInt512());
        else if (which.isInt8())
            f(Int8());
        else if (which.isInt16())
            f(Int16());
        else if (which.isInt32())
            f(Int32());
        else if (which.isInt64())
            f(Int64());
        else if (which.isInt128())
            f(Int128());
        else if (which.isInt256())
            f(Int256());
        else if (which.isInt512())
            f(Int512());
        else if (which.isFloat32())
            f(Float32());
        else if (which.isFloat64())
            f(Float64());
        else if (which.isDate())
            f(DataTypeDate::FieldType());
        else if (which.isDate32())
            f(DataTypeDate32::FieldType());
        else if (which.isDateTime())
            f(DataTypeDateTime::FieldType());
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument for function {} must have numeric type.", getName());
    }

public:
    static constexpr auto name = FunctionRunningDifferenceName<is_first_line_zero>::name;

    static FunctionPtr create(ContextPtr context)
    {
        if (!context->getSettingsRef()[Setting::allow_deprecated_error_prone_window_functions])
            throw Exception(
                ErrorCodes::DEPRECATED_FUNCTION,
                "Function {} is deprecated since its usage is error-prone (see docs). "
                "Please use proper window function or set `allow_deprecated_error_prone_window_functions` setting to enable it",
                name);

        return std::make_shared<FunctionRunningDifferenceImpl<is_first_line_zero>>();
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isStateful() const override
    {
        return true;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] bool isDeterministic() const override
    {
        return false;
    }

    [[nodiscard]] bool isDeterministicInScopeOfQuery() const override
    {
        return false;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// Documentation-only — pairwise difference of consecutive rows; result
    /// widens to fit a signed difference (`UInt8` → `Int16`, `Date` → `Int32`,
    /// `Float*` → `Float64`, …). The widening rule isn't expressible in the DSL.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(MaybeNullable(Number | Date | DateTime)) -> MaybeNullable(Number)";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        DataTypes data_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            data_types[i] = arguments[i].type;
        return getReturnTypeImpl(data_types);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        DataTypePtr res;
        dispatchForSourceType(*removeNullable(arguments[0]), [&](auto field_type_tag)
        {
            res = std::make_shared<DataTypeNumber<DstFieldType<decltype(field_type_tag)>>>();
        });

        if (arguments[0]->isNullable())
            res = makeNullable(res);

        return res;
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto & src = arguments.at(0);

        /// When column is constant, its difference is zero.
        if (isColumnConst(*src.column))
            return result_type->createColumnConstWithDefaultValue(input_rows_count);

        auto res_column = removeNullable(result_type)->createColumn();
        const auto * src_column = src.column.get();
        ColumnPtr null_map_column = nullptr;
        std::optional<NullMapView> null_map;
        if (const auto * nullable_column = checkAndGetColumn<ColumnNullable>(src_column))
        {
            src_column = &nullable_column->getNestedColumn();
            null_map_column = nullable_column->getNullMapColumnPtr();
            null_map = nullable_column->getNullMapData();
        }

        dispatchForSourceType(*removeNullable(src.type), [&](auto field_type_tag)
        {
            using SrcFieldType = decltype(field_type_tag);

            process(assert_cast<const ColumnVector<SrcFieldType> &>(*src_column).getData(),
                assert_cast<ColumnVector<DstFieldType<SrcFieldType>> &>(*res_column).getData(), null_map);
        });

        if (null_map_column)
            return ColumnNullable::create(std::move(res_column), null_map_column);
        return res_column;
    }
};

}
