#pragma once

#include <base/memcmpSmall.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>
#include <Core/Field.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


template <bool negative = false>
struct EmptyImpl
{
    /// If the function will return constant value for FixedString data type.
    static constexpr auto is_fixed_to_constant = false;
    static constexpr auto is_volume_reducing = true;
    static constexpr auto is_boolean_valued = true;

    /// The declared settings are those of `JSON`, which `FunctionEmptyJSON` handles. Here only a `Dynamic` or `Variant` value can
    /// hold `JSON`, at runtime.
    static bool resultDependsOnSetting(const DataTypes & arguments)
    {
        return std::ranges::any_of(arguments, [](const DataTypePtr & type)
        {
            const auto nested = removeLowCardinalityAndNullable(type);
            return isDynamic(nested) || isVariant(nested);
        });
    }

    static constexpr bool has_information_about_monotonicity = true;

    /// Only the sizes or the bytes of these values are read.
    static std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & arguments)
    {
        if (arguments.size() != 1)
            return {};
        const WhichDataType which(removeLowCardinalityAndNullable(arguments[0].type));
        if (which.isStringOrFixedString() || which.isArray() || which.isMap() || which.isUUID() || which.isIPv4() || which.isIPv6())
            return false;
        return {};
    }

    /// For String type, the empty string '' is the minimum value in lexicographic order.
    /// empty(s) = 1 iff s == ''. The function is constant (and thus monotone) on any
    /// range that does not include '', i.e. where the left boundary is non-empty, or on
    /// the degenerate range ['', ''].
    static IFunction::Monotonicity getMonotonicityForRange(const IDataType & type, const Field & left, const Field & right)
    {
        if (!isString(type))
            return {};

        if (!left.isNull() && left.getType() == Field::Types::String)
        {
            const String & left_str = left.safeGet<String>();
            if (!left_str.empty())
            {
                /// All values in [left, right] are non-empty strings.
                /// empty(s) = 0 everywhere, notEmpty(s) = 1 everywhere → constant.
                return {.is_monotonic = true, .is_positive = true};
            }

            /// left == ''
            if (!right.isNull() && right.getType() == Field::Types::String && right.safeGet<String>().empty())
            {
                /// Range is exactly ['', ''] → empty(s) = 1 everywhere, constant.
                return {.is_monotonic = true, .is_positive = true};
            }
        }

        return {};
    }

    static void vector(ColumnString::CharsView /*data*/, ColumnString::OffsetsView offsets, PaddedPODArray<UInt8> & res, size_t input_rows_count)
    {
        ColumnString::Offset prev_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            ColumnString::Offset next_offset = offsets[i];
            res[i] = negative ^ (next_offset == prev_offset);
            prev_offset = next_offset;
        }
    }

    /// Only make sense if is_fixed_to_constant.
    static void vectorFixedToConstant(ColumnString::CharsView, size_t, UInt8 &, size_t)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "'vectorFixedToConstant method' is called");
    }

    static void vectorFixedToVector(ColumnString::CharsView data, size_t n, PaddedPODArray<UInt8> & res, size_t input_rows_count)
    {
        for (size_t i = 0; i < input_rows_count; ++i)
            res[i] = negative ^ memoryIsZeroSmallAllowOverflow15(data.data() + i * n, n);
    }

    static void array(ColumnString::OffsetsView offsets, PaddedPODArray<UInt8> & res, size_t input_rows_count)
    {
        ColumnString::Offset prev_offset = 0;
        for (size_t i = 0; i < input_rows_count; ++i)
        {
            res[i] = negative ^ (offsets[i] == prev_offset);
            prev_offset = offsets[i];
        }
    }

    static void uuid(ColumnUUID::ContainerView container, size_t n, PaddedPODArray<UInt8> & res, size_t)
    {
        for (size_t i = 0; i < n; ++i)
            res[i] = negative ^ (container[i].toUnderType() == 0);
    }

    static void ipv6(ColumnIPv6::ContainerView container, size_t n, PaddedPODArray<UInt8> & res, size_t)
    {
        for (size_t i = 0; i < n; ++i)
            res[i] = negative ^ (container[i].toUnderType() == 0);
    }

    static void ipv4(ColumnIPv4::ContainerView container, size_t n, PaddedPODArray<UInt8> & res, size_t)
    {
        for (size_t i = 0; i < n; ++i)
            res[i] = negative ^ (container[i].toUnderType() == 0);
    }
};

}
