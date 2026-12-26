#pragma once

#include <AggregateFunctions/AggregateFunctionGroupBloomFilterData.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnDecimal.h>
#include <Core/AccurateComparison.h>
#include <Core/DecimalFunctions.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Interpreters/castColumn.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>
#include <base/wide_integer.h>
#include <base/UUID.h>
#include <base/types.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

class FunctionBloomFilterContains : public IFunction
{
public:
    static constexpr auto name = "bloomFilterContains";

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionBloomFilterContains>(); }

    String getName() const override { return name; }

    bool isVariadic() const override { return false; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    size_t getNumberOfArguments() const override { return 2; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const DataTypePtr value_type = getBloomFilterValueType(arguments[0]);
        if (!value_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be a compatible Bloom filter aggregate state "
                "but it has type {}",
                getName(), arguments[0]->getName());

        DataTypePtr dispatch_value_type = removeLowCardinalityAndNullable(value_type);

        if (!canCastProbeType(arguments[1], dispatch_value_type))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Conversion from {} to Bloom filter value type {} is not supported for function {}",
                arguments[1]->getName(), value_type->getName(), getName());

        return make_intrusive<DataTypeNumber<UInt8>>();
    }

    bool useDefaultImplementationForConstants() const override { return true; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        auto col_to = ColumnVector<UInt8>::create(input_rows_count);
        typename ColumnVector<UInt8>::Container & vec_to = col_to->getData();

        DataTypePtr value_type = getBloomFilterValueType(arguments[0].type);
        if (!value_type)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be a compatible Bloom filter aggregate state "
                "but it has type {}",
                getName(), arguments[0].type->getName());

        DataTypePtr dispatch_value_type = removeLowCardinalityAndNullable(value_type);
        DataTypePtr dispatch_probe_type = removeLowCardinalityAndNullable(arguments[1].type);

        /// Preserve numeric identity instead of converting every nonzero probe to `true`.
        const bool bloom_value_is_bool = isBool(dispatch_value_type);
        if (bloom_value_is_bool)
            dispatch_value_type = make_intrusive<DataTypeUInt8>();

        if (!canCastProbeType(arguments[1].type, dispatch_value_type))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Conversion from {} to Bloom filter value type {} is not supported for function {}",
                arguments[1].type->getName(), value_type->getName(), getName());

        /// Use an accurate cast so a narrowing probe (e.g. toUInt16(300) against a UInt8 filter) does
        /// not wrap/truncate before hashing and report a false positive; non-representable values
        /// become NULL and their result is forced to 0 below.
        WhichDataType which(dispatch_value_type);
        WhichDataType probe_which(dispatch_probe_type);
        ColumnPtr casted_value = probe_which.isDecimal() && which.isInteger()
            ? castDecimalProbeToInteger(arguments[1], dispatch_probe_type, dispatch_value_type)
            : castColumnAccurateOrNull(arguments[1], dispatch_value_type)->convertToFullColumnIfConst();
        const auto & nullable_value = assert_cast<const ColumnNullable &>(*casted_value);
        const UInt8 * null_map = nullable_value.getNullMapRawDataOrZeros();
        NullMap adjusted_null_map;

        ColumnsWithTypeAndName casted_arguments = arguments;
        casted_arguments[1].column = nullable_value.getNestedColumnPtr();
        casted_arguments[1].type = dispatch_value_type;

        /// `Decimal` to `Float` casts can lose precision without being rejected by the accurate cast.
        /// Only values which survive a round trip to the original `Decimal` type can be hashed safely.
        if (probe_which.isDecimal() && which.isFloat())
        {
            adjusted_null_map.resize(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
                adjusted_null_map[i] = null_map[i];
            null_map = adjusted_null_map.data();

            ColumnPtr restored_value = castColumnAccurateOrNull(
                {nullable_value.getNestedColumnPtr(), dispatch_value_type, arguments[1].name},
                dispatch_probe_type)->convertToFullColumnIfConst();
            const auto & nullable_restored_value = assert_cast<const ColumnNullable &>(*restored_value);

            ColumnPtr original_value = castColumnAccurateOrNull(
                arguments[1], dispatch_probe_type)->convertToFullColumnIfConst();
            const auto & nullable_original_value = assert_cast<const ColumnNullable &>(*original_value);

            const IColumn & restored_nested_column = nullable_restored_value.getNestedColumn();
            const IColumn & original_nested_column = nullable_original_value.getNestedColumn();

            for (size_t i = 0; i < input_rows_count; ++i)
            {
                if (nullable_restored_value.isNullAt(i)
                    || nullable_original_value.isNullAt(i)
                    || restored_nested_column.compareAt(i, i, original_nested_column, 1) != 0)
                    adjusted_null_map[i] = 1;
            }
        }

        if (which.isUInt8())
            executeNumericType<UInt8>(casted_arguments, input_rows_count, vec_to);
        else if (which.isUInt16())
            executeNumericType<UInt16>(casted_arguments, input_rows_count, vec_to);
        else if (which.isUInt32())
            executeNumericType<UInt32>(casted_arguments, input_rows_count, vec_to);
        else if (which.isUInt64())
            executeNumericType<UInt64>(casted_arguments, input_rows_count, vec_to);
        else if (which.isUInt128())
            executeNumericType<UInt128>(casted_arguments, input_rows_count, vec_to);
        else if (which.isUInt256())
            executeNumericType<UInt256>(casted_arguments, input_rows_count, vec_to);
        else if (which.isInt8())
            executeNumericType<Int8>(casted_arguments, input_rows_count, vec_to);
        else if (which.isInt16())
            executeNumericType<Int16>(casted_arguments, input_rows_count, vec_to);
        else if (which.isInt32())
            executeNumericType<Int32>(casted_arguments, input_rows_count, vec_to);
        else if (which.isInt64())
            executeNumericType<Int64>(casted_arguments, input_rows_count, vec_to);
        else if (which.isInt128())
            executeNumericType<Int128>(casted_arguments, input_rows_count, vec_to);
        else if (which.isInt256())
            executeNumericType<Int256>(casted_arguments, input_rows_count, vec_to);
        else if (which.isFloat32())
            executeNumericType<Float32>(casted_arguments, input_rows_count, vec_to);
        else if (which.isFloat64())
            executeNumericType<Float64>(casted_arguments, input_rows_count, vec_to);
        else if (which.isDate())
            executeNumericType<UInt16>(casted_arguments, input_rows_count, vec_to);
        else if (which.isDate32())
            executeNumericType<Int32>(casted_arguments, input_rows_count, vec_to);
        else if (which.isDateTime())
            executeNumericType<UInt32>(casted_arguments, input_rows_count, vec_to);
        else if (which.isDateTime64())
            executeDecimalType<DateTime64>(casted_arguments, input_rows_count, vec_to);
        else if (which.isString() || which.isFixedString())
            executeStringType(casted_arguments, input_rows_count, vec_to);
        else if (which.isUUID())
            executeNumericType<UUID>(casted_arguments, input_rows_count, vec_to);
        else if (which.isIPv4())
            executeNumericType<IPv4>(casted_arguments, input_rows_count, vec_to);
        else if (which.isIPv6())
            executeNumericType<IPv6>(casted_arguments, input_rows_count, vec_to);
        else if (which.isEnum8())
            executeNumericType<Int8>(casted_arguments, input_rows_count, vec_to);
        else if (which.isEnum16())
            executeNumericType<Int16>(casted_arguments, input_rows_count, vec_to);
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unexpected value type {} for function {}",
                value_type->getName(), getName());

        if (bloom_value_is_bool)
        {
            const auto & values = assert_cast<const ColumnUInt8 &>(*casted_arguments[1].column).getData();
            for (size_t i = 0; i < input_rows_count; ++i)
                if (values[i] > 1)
                    vec_to[i] = 0;
        }

        for (size_t i = 0; i < input_rows_count; ++i)
            if (null_map[i])
                vec_to[i] = 0;

        return col_to;
    }

private:
    static ColumnPtr castDecimalProbeToInteger(
        const ColumnWithTypeAndName & probe,
        const DataTypePtr & probe_type,
        const DataTypePtr & value_type)
    {
        /// The general `Decimal` to integer cast can throw on overflow even in `accurateCastOrNull`.
        /// Convert the whole part only when it is exact and fits the destination type.
        const auto original = castColumnAccurateOrNull(probe, probe_type)->convertToFullColumnIfConst();
        const auto & nullable_original = assert_cast<const ColumnNullable &>(*original);
        const size_t rows = original->size();
        ColumnPtr result;

        auto convert_decimal = [&](const auto & decimal_types)
        {
            using DecimalType = typename std::decay_t<decltype(decimal_types)>::RightType;
            const auto & decimal_column = assert_cast<const ColumnDecimal<DecimalType> &>(nullable_original.getNestedColumn());
            const auto & values = decimal_column.getData();
            const UInt32 scale = decimal_column.getScale();

            auto convert_integer = [&](const auto & integer_types)
            {
                using IntegerType = typename std::decay_t<decltype(integer_types)>::RightType;
                auto converted = ColumnVector<IntegerType>::create(rows);
                auto nulls = ColumnUInt8::create(rows, UInt8{0});
                auto & converted_values = converted->getData();
                auto & null_map = nulls->getData();

                for (size_t i = 0; i < rows; ++i)
                {
                    if (nullable_original.isNullAt(i)
                        || DecimalUtils::getFractionalPart(values[i], scale) != 0
                        || !accurate::convertNumeric(DecimalUtils::getWholePart(values[i], scale), converted_values[i]))
                    {
                        converted_values[i] = 0;
                        null_map[i] = 1;
                    }
                }

                result = ColumnNullable::create(std::move(converted), std::move(nulls));
                return true;
            };

            return callOnBasicType<void, true, false, false, false>(value_type->getTypeId(), convert_integer);
        };

        if (!callOnBasicType<void, false, false, true, false>(probe_type->getTypeId(), convert_decimal))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Unexpected conversion from {} to {} for function {}", probe_type->getName(), value_type->getName(), name);

        return result;
    }

    struct BloomFilterStateInfo
    {
        DataTypePtr value_type;
        size_t data_offset = 0;
    };

    static std::optional<size_t> getNestedStateOffset(
        const IAggregateFunction & function,
        const IAggregateFunction & nested_function)
    {
        const size_t function_size = function.sizeOfData();
        const size_t nested_function_size = nested_function.sizeOfData();
        const String function_name = function.getName();
        const String nested_function_name = nested_function.getName();

        if (function_size == nested_function_size)
        {
            if (function_name == nested_function_name
                || function_name == nested_function_name + "Array"
                || function_name == nested_function_name + "If"
                || function_name == nested_function_name + "Merge"
                || function_name == nested_function_name + "SimpleState"
                || function_name == nested_function_name + "State")
                return 0;

            return {};
        }

        if (function_size < nested_function_size)
            return {};

        /// Nullable aggregate function wrappers keep a small prefix before the nested state.
        if (function_name == nested_function_name)
            return function_size - nested_function_size;

        return {};
    }

    static BloomFilterStateInfo getBloomFilterStateInfo(const IAggregateFunction & function)
    {
        AggregateFunctionPtr nested_function = function.getNestedFunction();
        if (nested_function)
        {
            BloomFilterStateInfo nested_info = getBloomFilterStateInfo(*nested_function);
            if (!nested_info.value_type)
                return {};

            std::optional<size_t> nested_offset = getNestedStateOffset(function, *nested_function);
            if (!nested_offset)
                return {};

            nested_info.data_offset += *nested_offset;
            return nested_info;
        }

        if (function.getName() != AggregateFunctionGroupBloomFilterData::name)
            return {};

        const DataTypes & arg_data_types = function.getArgumentTypes();
        if (arg_data_types.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Bloom filter aggregate function {} has no value argument",
                function.getName());

        return {arg_data_types[0], 0};
    }

    static BloomFilterStateInfo getBloomFilterStateInfo(const DataTypePtr & type)
    {
        const auto * bloom_type = typeid_cast<const DataTypeAggregateFunction *>(type.get());
        if (!bloom_type)
            return {};

        return getBloomFilterStateInfo(*bloom_type->getFunction());
    }

    static DataTypePtr getBloomFilterValueType(const DataTypePtr & type)
    {
        return getBloomFilterStateInfo(type).value_type;
    }

    static bool canCastProbeType(const DataTypePtr & probe_type, const DataTypePtr & bloom_value_type)
    {
        DataTypePtr dispatch_probe_type = removeLowCardinalityAndNullable(probe_type);

        if (dispatch_probe_type->equals(*bloom_value_type))
            return true;

        WhichDataType probe_which(dispatch_probe_type);
        WhichDataType bloom_value_which(bloom_value_type);

        /// Numeric probes are intentionally allowed to use a different numeric type. The accurate
        /// cast below preserves correct values and turns non-representable values into NULL, which
        /// are then reported as definitely absent from the Bloom filter.
        return probe_which.isNumber()
            && (bloom_value_which.isInteger() || bloom_value_which.isFloat());
    }

    static size_t getBloomFilterDataOffset(const ColumnAggregateFunction & bloom_col)
    {
        BloomFilterStateInfo info = getBloomFilterStateInfo(*bloom_col.getAggregateFunction());
        if (!info.value_type)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Expected a Bloom filter aggregate state column in function {}",
                name);

        return info.data_offset;
    }

    static const AggregateFunctionGroupBloomFilterData & getBloomFilterData(
        const ColumnAggregateFunction & bloom_col,
        size_t row,
        size_t data_offset)
    {
        return *reinterpret_cast<const AggregateFunctionGroupBloomFilterData *>(bloom_col.getData()[row] + data_offset);
    }

    template <typename T>
    void executeNumericType(
        const ColumnsWithTypeAndName & arguments,
        size_t input_rows_count,
        typename ColumnVector<UInt8>::Container & vec_to) const
    {
        const ColumnAggregateFunction * bloom_col = nullptr;
        const ColumnAggregateFunction * bloom_col_const = nullptr;
        bool bloom_is_const = false;

        if (const auto * col_const = checkAndGetColumnConst<ColumnAggregateFunction>(arguments[0].column.get()))
        {
            bloom_col_const = typeid_cast<const ColumnAggregateFunction *>(&col_const->getDataColumn());
            bloom_is_const = true;
        }
        else
        {
            bloom_col = typeid_cast<const ColumnAggregateFunction *>(arguments[0].column.get());
        }

        if (!bloom_is_const && !bloom_col)
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be a Bloom filter state column, got {}",
                getName(), arguments[0].column->getName());
        }

        const ColumnVector<T> * value_col = checkAndGetColumn<ColumnVector<T>>(arguments[1].column.get());
        if (!value_col)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Second argument for function {} must be a column of type {}, got {}",
                getName(), arguments[1].type->getName(), arguments[1].column->getName());

        const size_t bloom_data_offset = getBloomFilterDataOffset(bloom_is_const ? *bloom_col_const : *bloom_col);

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const AggregateFunctionGroupBloomFilterData & bloom_data = bloom_is_const
                ? getBloomFilterData(*bloom_col_const, 0, bloom_data_offset)
                : getBloomFilterData(*bloom_col, i, bloom_data_offset);

            T value = canonicalizeGroupBloomFilterValue(value_col->getData()[i]);

            vec_to[i] = bloom_data.contains(reinterpret_cast<const char *>(&value), sizeof(T)) ? 1 : 0;
        }
    }

    void executeStringType(
        const ColumnsWithTypeAndName & arguments,
        size_t input_rows_count,
        typename ColumnVector<UInt8>::Container & vec_to) const
    {
        const ColumnAggregateFunction * bloom_col = nullptr;
        const ColumnAggregateFunction * bloom_col_const = nullptr;
        bool bloom_is_const = false;

        if (const auto * col_const = checkAndGetColumnConst<ColumnAggregateFunction>(arguments[0].column.get()))
        {
            bloom_col_const = typeid_cast<const ColumnAggregateFunction *>(&col_const->getDataColumn());
            bloom_is_const = true;
        }
        else
        {
            bloom_col = typeid_cast<const ColumnAggregateFunction *>(arguments[0].column.get());
        }

        if (!bloom_is_const && !bloom_col)
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be a Bloom filter state column, got {}",
                getName(), arguments[0].column->getName());
        }

        const size_t bloom_data_offset = getBloomFilterDataOffset(bloom_is_const ? *bloom_col_const : *bloom_col);

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const AggregateFunctionGroupBloomFilterData & bloom_data = bloom_is_const
                ? getBloomFilterData(*bloom_col_const, 0, bloom_data_offset)
                : getBloomFilterData(*bloom_col, i, bloom_data_offset);

            std::string_view value = arguments[1].column->getDataAt(i);
            vec_to[i] = bloom_data.contains(value.data(), value.size()) ? 1 : 0;
        }
    }

    template <typename T>
    void executeDecimalType(
        const ColumnsWithTypeAndName & arguments,
        size_t input_rows_count,
        typename ColumnVector<UInt8>::Container & vec_to) const
    {
        const ColumnAggregateFunction * bloom_col = nullptr;
        const ColumnAggregateFunction * bloom_col_const = nullptr;
        bool bloom_is_const = false;

        if (const auto * col_const = checkAndGetColumnConst<ColumnAggregateFunction>(arguments[0].column.get()))
        {
            bloom_col_const = typeid_cast<const ColumnAggregateFunction *>(&col_const->getDataColumn());
            bloom_is_const = true;
        }
        else
        {
            bloom_col = typeid_cast<const ColumnAggregateFunction *>(arguments[0].column.get());
        }

        if (!bloom_is_const && !bloom_col)
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "First argument for function {} must be a Bloom filter state column, got {}",
                getName(), arguments[0].column->getName());
        }

        const ColumnDecimal<T> * value_col = checkAndGetColumn<ColumnDecimal<T>>(arguments[1].column.get());
        if (!value_col)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Second argument for function {} must be a column of type {}, got {}",
                getName(), arguments[1].type->getName(), arguments[1].column->getName());

        const size_t bloom_data_offset = getBloomFilterDataOffset(bloom_is_const ? *bloom_col_const : *bloom_col);

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            const AggregateFunctionGroupBloomFilterData & bloom_data = bloom_is_const
                ? getBloomFilterData(*bloom_col_const, 0, bloom_data_offset)
                : getBloomFilterData(*bloom_col, i, bloom_data_offset);

            T value = value_col->getData()[i];

            vec_to[i] = bloom_data.contains(reinterpret_cast<const char *>(&value), sizeof(T)) ? 1 : 0;
        }
    }
};

}
