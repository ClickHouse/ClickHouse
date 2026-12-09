#pragma once

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnString.h>
#include <Common/Volnitsky.h>
#include <Core/AccurateComparison.h>
#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>
#include <Formats/FormatSettings.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/castTypeToEither.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>


/** Functions for retrieving "visit parameters".
 * Visit parameters in Metrica web analytics system are a special kind of JSONs.
 * These functions are applicable to almost any JSONs.
 * Implemented via templates from FunctionsStringSearch.h.
 *
 * Check if there is a parameter
 *         visitParamHas
 *
 * Retrieve the numeric value of the parameter
 *         visitParamExtractUInt
 *         visitParamExtractInt
 *         visitParamExtractFloat
 *         visitParamExtractBool
 *
 * Retrieve the string value of the parameter
 *         visitParamExtractString - unescape value
 *         visitParamExtractRaw
 */

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace Setting
{
    extern const SettingsBool json_type_escape_dots_in_keys;
    extern const SettingsBool type_json_skip_null_typed_paths;
}


template <typename NumericType>
struct ExtractNumericType
{
    using ResultType = NumericType;

    static ResultType extract(const UInt8 * begin, const UInt8 * end)
    {
        /// Read numbers in double quotes
        if (begin != end && *begin == '"')
            ++begin;

        return extractFromString(begin, end);
    }

    static ResultType extractFromString(const UInt8 * begin, const UInt8 * end)
    {
        ReadBufferFromMemory in(begin, end - begin);

        ResultType x = 0;
        if (!in.eof())
        {
            if constexpr (is_floating_point<NumericType>)
                /// This generic extractor has no access to precise_float_parsing, so it stays on the
                /// imprecise parser: that matches the pre-26.7 behavior of visitParamExtractFloat /
                /// simpleJSONExtractFloat and keeps them reproducible without the setting.
                tryReadFloatImpreciseForCompatibility(x, in);
            else
                tryReadIntText(x, in);
        }
        return x;
    }
};


/** Searches for occurrences of a field in the visit parameter and calls ParamExtractor
 * for each occurrence of the field, passing it a pointer to the part of the string,
 * where the occurrence of the field value begins.
 * ParamExtractor must parse and return the value of the desired type.
 *
 * If a field was not found or an incorrect value is associated with the field,
 * then the default value used - 0.
 */
template <typename Name, typename ParamExtractor>
struct ExtractParamImpl
{
    using ResultType = typename ParamExtractor::ResultType;

    static constexpr bool use_default_implementation_for_constants = true;
    static constexpr bool supports_start_pos = false;
    static constexpr auto name = Name::name;

    static ColumnNumbers getArgumentsThatAreAlwaysConstant() { return {1, 2};}

    /// It is assumed that `res` is the correct size and initialized with zeros.
    static void vectorConstant(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        std::string needle,
        const ColumnPtr & start_pos,
        PaddedPODArray<ResultType> & res,
        [[maybe_unused]] ColumnUInt8 * res_null,
        size_t /*input_rows_count*/)
    {
        /// `res_null` serves as an output parameter for implementing an XYZOrNull variant.
        chassert(!res_null);

        if (start_pos != nullptr)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Function '{}' doesn't support start_pos argument", name);

        /// We are looking for a parameter simply as a substring of the form "name"
        needle = "\"" + needle + "\":";

        const UInt8 * const begin = haystack_data.data();
        const UInt8 * const end = haystack_data.data() + haystack_data.size();
        const UInt8 * pos = begin;

        /// The current index in the string array.
        size_t i = 0;

        Volnitsky searcher(needle.data(), needle.size(), end - pos);

        /// We will search for the next occurrence in all strings at once.
        while (pos < end && end != (pos = searcher.search(pos, end - pos)))
        {
            /// Let's determine which index it belongs to.
            while (begin + haystack_offsets[i] <= pos)
            {
                res[i] = 0;
                ++i;
            }

            /// We check that the entry does not pass through the boundaries of strings.
            if (pos + needle.size() <= begin + haystack_offsets[i])
                res[i] = ParamExtractor::extract(pos + needle.size(), begin + haystack_offsets[i]);
            else
                res[i] = 0;

            pos = begin + haystack_offsets[i];
            ++i;
        }

        if (res.size() > i)
            memset(&res[i], 0, (res.size() - i) * sizeof(res[0]));
    }

    template <typename... Args> static void vectorVector(Args &&...)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Function '{}' doesn't support non-constant needle argument", name);
    }

    template <typename... Args> static void constantVector(Args &&...)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Function '{}' doesn't support non-constant needle argument", name);
    }

    template <typename... Args>
    static void vectorFixedConstant(Args &&...)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Function '{}' doesn't support FixedString haystack argument", name);
    }

    template <typename... Args>
    static void vectorFixedVector(Args &&...)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Function '{}' doesn't support FixedString haystack argument", name);
    }
};


/** For the case where the type of field to extract is a string.
 */
template <typename ParamExtractor>
struct ExtractParamToStringImpl
{
    static void vector(ColumnString::CharsView haystack_data, ColumnString::OffsetsView haystack_offsets,
                       std::string needle,
                       ColumnString::Chars & res_data, ColumnString::Offsets & res_offsets,
                       size_t input_rows_count)
    {
        /// Constant 5 is taken from a function that performs a similar task FunctionsStringSearch.h::ExtractImpl
        res_data.reserve(haystack_data.size() / 5);
        res_offsets.resize(input_rows_count);

        /// We are looking for a parameter simply as a substring of the form "name"
        needle = "\"" + needle + "\":";

        const UInt8 * const begin = haystack_data.data();
        const UInt8 * const end = haystack_data.data() + haystack_data.size();
        const UInt8 * pos = begin;

        /// The current index in the string array.
        size_t i = 0;

        Volnitsky searcher(needle.data(), needle.size(), end - pos);

        /// Owned here, not inside the per-row `extract`: a buffer local to it would get a
        /// `-fstack-protector-strong` canary, and reusing one buffer across rows is cheaper anyway.
        typename ParamExtractor::Scratch scratch;

        /// We will search for the next occurrence in all strings at once.
        while (pos < end && end != (pos = searcher.search(pos, end - pos)))
        {
            /// Determine which index it belongs to.
            while (begin + haystack_offsets[i] <= pos)
            {
                res_offsets[i] = res_data.size();
                ++i;
            }

            /// We check that the entry does not pass through the boundaries of strings.
            if (pos + needle.size() <= begin + haystack_offsets[i])
                ParamExtractor::extract(pos + needle.size(), begin + haystack_offsets[i], res_data, scratch);

            pos = begin + haystack_offsets[i];

            res_offsets[i] = res_data.size();
            ++i;
        }

        while (i < res_offsets.size())
        {
            res_offsets[i] = res_data.size();
            ++i;
        }
    }
};


/** On a `JSON` value the functions act on one value, the accessor `json['field_name']` (the combined subcolumn
  * `json.@`field_name``), and read nothing else. The value rules below are also the internal functions
  * `__simpleJSONExtract*FromValue`, which `FunctionToSubcolumnsPass` applies to the subcolumn.
  */

/// A number is converted as `JSONExtract*` converts it, a string is parsed as a string field is, anything else is 0.
template <typename NumericType>
struct SimpleJSONNumberFromValue
{
    using ResultType = NumericType;

    static ColumnPtr execute(const ColumnWithTypeAndName & value, size_t input_rows_count)
    {
        auto result = ColumnVector<NumericType>::create(input_rows_count, NumericType(0));
        auto & result_data = result->getData();
        const IColumn & column = *value.column;

        /// `Bool` is a `UInt8` with a custom name, and is not a number here.
        if (isBool(value.type) || isSimpleAggregateFunctionOfBool(*value.type))
            return result;

        if (isStringOrFixedString(value.type))
        {
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                auto data = column.getDataAt(i);
                const auto * begin = reinterpret_cast<const UInt8 *>(data.data());
                result_data[i] = ExtractNumericType<NumericType>::extractFromString(begin, begin + data.size());
            }
            return result;
        }

        castTypeToEither<
            DataTypeUInt8, DataTypeUInt16, DataTypeUInt32, DataTypeUInt64, DataTypeUInt128, DataTypeUInt256, DataTypeUInt512,
            DataTypeInt8, DataTypeInt16, DataTypeInt32, DataTypeInt64, DataTypeInt128, DataTypeInt256, DataTypeInt512,
            DataTypeBFloat16, DataTypeFloat32, DataTypeFloat64,
            DataTypeDecimal32, DataTypeDecimal64, DataTypeDecimal128, DataTypeDecimal256, DataTypeDecimal512>(
            value.type.get(),
            [&](const auto & type)
            {
                using DataType = std::decay_t<decltype(type)>;
                using FieldType = typename DataType::FieldType;
                const auto & data = assert_cast<const typename DataType::ColumnType &>(column).getData();
                for (size_t i = 0; i < input_rows_count; ++i)
                {
                    if constexpr (!is_decimal<FieldType>)
                    {
                        if (!accurate::convertNumeric<FieldType, NumericType, /*strict=*/false>(data[i], result_data[i]))
                            result_data[i] = 0;
                    }
                    else if constexpr (is_floating_point<NumericType>)
                        result_data[i] = DecimalUtils::convertTo<NumericType>(data[i], type.getScale());
                    else if (!DecimalUtils::tryConvertTo<NumericType>(data[i], type.getScale(), result_data[i]))
                        result_data[i] = 0;
                }
                return true;
            });

        return result;
    }
};

/// The value of a `Bool`, anything else is 0.
struct SimpleJSONBoolFromValue
{
    using ResultType = UInt8;

    static ColumnPtr execute(const ColumnWithTypeAndName & value, size_t input_rows_count)
    {
        auto result = ColumnUInt8::create(input_rows_count, UInt8(0));
        if (isBool(value.type) || isSimpleAggregateFunctionOfBool(*value.type))
        {
            const auto & data = assert_cast<const ColumnUInt8 &>(*value.column).getData();
            auto & result_data = result->getData();
            for (size_t i = 0; i < input_rows_count; ++i)
                result_data[i] = data[i] != 0;
        }
        return result;
    }
};

/// The bytes of a `String` or `FixedString`, the text of a date, date-time, `UUID`, `IPv4`, `IPv6` or `Enum`
/// (the JSON type stores them from JSON strings), anything else is an empty string.
struct SimpleJSONStringFromValue
{
    using ResultType = String;

    static ColumnPtr execute(const ColumnWithTypeAndName & value, size_t input_rows_count)
    {
        if (isString(value.type))
            return value.column;

        auto result = ColumnString::create();
        if (isFixedString(value.type))
        {
            result->reserve(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                auto data = value.column->getDataAt(i);
                result->insertData(data.data(), data.size());
            }
        }
        else if (isDateOrDate32OrTimeOrTime64OrDateTimeOrDateTime64(value.type) || isUUID(value.type) || isIPv4(value.type)
                 || isIPv6(value.type) || isEnum(value.type))
        {
            auto serialization = value.type->getDefaultSerialization();
            FormatSettings format_settings;
            result->reserve(input_rows_count);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                WriteBufferFromOwnString buf;
                serialization->serializeText(*value.column, i, buf, format_settings);
                result->insertData(buf.str().data(), buf.str().size());
            }
        }
        else
            result->insertManyDefaults(input_rows_count);
        return result;
    }
};

/// `__simpleJSONExtract*FromValue(value)`: the value rule `ValueImpl` for one argument of any type. The default
/// implementations unwrap `Nullable`, `LowCardinality`, `Dynamic` and `Variant`, so `NULL` gives `NULL`.
template <typename ValueImpl, typename Name>
class FunctionSimpleJSONExtractFromValue : public IFunction
{
public:
    using ResultType = typename ValueImpl::ResultType;
    static constexpr auto name = Name::name;
    static constexpr bool can_throw = std::is_same_v<ResultType, String>;

    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionSimpleJSONExtractFromValue>(); }

    static DataTypePtr getResultType()
    {
        if constexpr (std::is_same_v<ResultType, String>)
            return std::make_shared<DataTypeString>();
        else
            return std::make_shared<DataTypeNumber<ResultType>>();
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] bool canBeExecutedOnLowCardinalityDictionary() const override { return false; }
    /// The text of an `Enum` throws on a value the type does not declare.
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return can_throw; }
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo &) const override { return can_throw; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes &) const override { return getResultType(); }
    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return getResultType(); }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        return ValueImpl::execute(arguments[0], input_rows_count);
    }
};

struct SimpleJSONHasOfValue {};
struct SimpleJSONRawOfValue {};

/// A `simpleJSON*` function on a `JSON` argument. `ValueFunction` is `SimpleJSONHasOfValue`, `SimpleJSONRawOfValue`
/// or a `FunctionSimpleJSONExtractFromValue`.
template <typename Name, typename ValueFunction>
class FunctionSimpleJSONOfObject : public IFunction
{
    static constexpr bool is_has = std::is_same_v<ValueFunction, SimpleJSONHasOfValue>;
    static constexpr bool is_raw = std::is_same_v<ValueFunction, SimpleJSONRawOfValue>;

public:
    static constexpr auto name = Name::name;

    static FunctionPtr create(ContextPtr context) { return std::make_shared<FunctionSimpleJSONOfObject>(context); }

    explicit FunctionSimpleJSONOfObject(ContextPtr context)
        : accessor(is_raw ? FunctionFactory::instance().get("arrayElement", context) : nullptr)
        , escape_dots_in_json_keys(context && context->getSettingsRef()[Setting::json_type_escape_dots_in_keys])
        , skip_null_typed_paths(context && context->getSettingsRef()[Setting::type_json_skip_null_typed_paths])
    {
    }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    /// Raw is the accessor `arrayElement`, which handles `Nullable(JSON)` and a `Nullable` key itself.
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return !is_raw; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {1}; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return true; }

    void updateHash(SipHash & hash) const override
    {
        hash.update(escape_dots_in_json_keys);
        hash.update(skip_null_typed_paths);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if constexpr (is_raw)
            return accessor->build(arguments)->getResultType();
        else
        {
            std::ignore = getObjectType(arguments[0]);
            if (!isString(arguments[1].type))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Second argument of function {} must be String, got {}",
                    getName(),
                    arguments[1].type->getName());

            if constexpr (is_has)
                return std::make_shared<DataTypeUInt8>();
            else
                return ValueFunction::getResultType();
        }
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if constexpr (is_raw)
        {
            auto function = accessor->build(arguments);
            auto result = function->execute(arguments, function->getResultType(), input_rows_count, /*dry_run=*/ false);
            /// The default `LowCardinality` implementation passes the declared type without the wrapper.
            if (!result_type->lowCardinality())
                result = result->convertToFullColumnIfLowCardinality();
            return result;
        }
        else
        {
            const auto & object_type = getObjectType(arguments[0]);
            const auto key = getKey(arguments[1]);
            const auto subcolumn_name = DataTypeObject::getCombinedSubcolumnName(key);
            auto object_column = arguments[0].column->convertToFullColumnIfConst();

            if constexpr (is_has)
            {
                /// A typed path is present in every row, as in `JSONAllPaths`.
                if (!skip_null_typed_paths && object_type.getTypedPaths().contains(key))
                    return ColumnUInt8::create(input_rows_count, UInt8(1));

                /// Under `type_json_skip_null_typed_paths` presence is that of `JSONHas`: a `NULL` typed value counts only through its sub-object.
                auto value = skip_null_typed_paths
                    ? object_type.extractCombinedSubcolumn(key, object_column, /*skip_null_typed_paths=*/ true)
                    : object_type.getSubcolumn(subcolumn_name, object_column);

                auto result = ColumnUInt8::create(input_rows_count);
                auto & result_data = result->getData();
                for (size_t i = 0; i < input_rows_count; ++i)
                    result_data[i] = !value->isNullAt(i);
                return result;
            }
            else
            {
                auto value = object_type.getSubcolumn(subcolumn_name, object_column);
                ColumnsWithTypeAndName value_arguments{{value, object_type.getSubcolumnType(subcolumn_name), ""}};
                auto value_function = std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<ValueFunction>())->build(value_arguments);
                auto result = value_function->execute(value_arguments, value_function->getResultType(), input_rows_count, /*dry_run=*/ false);
                return replaceNullsWithDefault(result->convertToFullColumnIfConst());
            }
        }
    }

private:
    [[nodiscard]] const DataTypeObject & getObjectType(const ColumnWithTypeAndName & argument) const
    {
        const auto * object_type = checkAndGetDataType<DataTypeObject>(argument.type.get());
        if (!object_type)
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "First argument of function {} must be JSON, got {}", getName(), argument.type->getName());
        return *object_type;
    }

    [[nodiscard]] String getKey(const ColumnWithTypeAndName & argument) const
    {
        const auto * key_column = argument.column ? checkAndGetColumnConst<ColumnString>(argument.column.get()) : nullptr;
        if (!key_column)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Second argument of function {} for JSON type must be a constant String", getName());

        auto key = key_column->getValue<String>();
        return escape_dots_in_json_keys ? escapeDotInJSONKey(key) : key;
    }

    /// `ifNull(value_function(value), <default>)`.
    static ColumnPtr replaceNullsWithDefault(const ColumnPtr & column)
    {
        const auto * nullable = checkAndGetColumn<ColumnNullable>(column.get());
        if (!nullable)
            return column;

        const auto & null_map = nullable->getNullMapData();
        if constexpr (std::is_same_v<typename ValueFunction::ResultType, String>)
        {
            const auto & nested = nullable->getNestedColumn();
            auto result = ColumnString::create();
            result->reserve(null_map.size());
            for (size_t i = 0; i < null_map.size(); ++i)
            {
                if (null_map[i])
                    result->insertDefault();
                else
                    result->insertFrom(nested, i);
            }
            return result;
        }
        else
        {
            auto result = IColumn::mutate(nullable->getNestedColumnPtr());
            auto & result_data = assert_cast<ColumnVector<typename ValueFunction::ResultType> &>(*result).getData();
            for (size_t i = 0; i < null_map.size(); ++i)
            {
                if (null_map[i])
                    result_data[i] = 0;
            }
            return result;
        }
    }

    /// `json['field_name']`, for Raw.
    const FunctionOverloadResolverPtr accessor;
    const bool escape_dots_in_json_keys;
    const bool skip_null_typed_paths;
};

/// Resolves a `simpleJSON*` function to `ObjectFunction` when the first argument is `JSON` or `Nullable(JSON)`, else to
/// `TextFunction`, whose `Dynamic` and `Variant` adaptors build `TextFunction` for each stored type.
template <typename TextFunction, typename ObjectFunction>
class SimpleJSONOverloadResolver final : public IFunctionOverloadResolver
{
public:
    static constexpr auto name = TextFunction::name;

    static FunctionOverloadResolverPtr create(ContextPtr context) { return std::make_unique<SimpleJSONOverloadResolver>(context); }

    explicit SimpleJSONOverloadResolver(ContextPtr context)
        : text(std::make_shared<FunctionToOverloadResolverAdaptor>(TextFunction::create(context)))
        , object(std::make_shared<FunctionToOverloadResolverAdaptor>(ObjectFunction::create(context)))
    {
    }

    FunctionBasePtr build(const ColumnsWithTypeAndName & arguments) const override
    {
        auto function = choose(!arguments.empty() ? arguments[0].type : nullptr).build(arguments);
        if (function && getFactoryHandle())
            function->setFactoryHandle(getFactoryHandle());
        return function;
    }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        return choose(!arguments.empty() ? arguments[0] : nullptr).getReturnTypeImpl(arguments);
    }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        return choose(!arguments.empty() ? arguments[0].type : nullptr).getReturnTypeImpl(arguments);
    }

    String getName() const override { return text->getName(); }
    void checkAccessOnBuild() const override { text->checkAccessOnBuild(); }
    void checkArgumentsAccessOnBuild(const ColumnsWithTypeAndName & arguments) const override { text->checkArgumentsAccessOnBuild(arguments); }
    size_t getNumberOfArguments() const override { return text->getNumberOfArguments(); }
    bool isVariadic() const override { return text->isVariadic(); }
    bool isDeterministic() const override { return text->isDeterministic(); }
    bool isDeterministicInScopeOfQuery() const override { return text->isDeterministicInScopeOfQuery(); }
    bool isInjective(const ColumnsWithTypeAndName & columns) const override { return text->isInjective(columns); }
    bool isServerConstant() const override { return text->isServerConstant(); }
    bool isVolumeReducing() const override { return text->isVolumeReducing(); }
    bool isShortCircuit(IFunctionBase::ShortCircuitSettings & settings, size_t number_of_arguments) const override
    {
        return text->isShortCircuit(settings, number_of_arguments);
    }
    bool isHigherOrderFunction() const override { return text->isHigherOrderFunction(); }
    bool isStateful() const override { return text->isStateful(); }
    bool isSpatialPredicate() const override { return text->isSpatialPredicate(); }
    bool isExpensive() const override { return text->isExpensive(); }
    bool allowsOmittingParentheses() const override { return text->allowsOmittingParentheses(); }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return text->getArgumentsThatAreAlwaysConstant(); }
    ColumnNumbers getArgumentsThatDontImplyNullableReturnType(size_t number_of_arguments) const override
    {
        return text->getArgumentsThatDontImplyNullableReturnType(number_of_arguments);
    }
    String getSignatureString() const override { return text->getSignatureString(); }
    int getWrongNumberOfArgumentsErrorCode(size_t number_of_arguments) const override
    {
        return text->getWrongNumberOfArgumentsErrorCode(number_of_arguments);
    }

    bool useDefaultImplementationForNulls() const override { return text->useDefaultImplementationForNulls(); }
    bool useDefaultImplementationForNothing() const override { return text->useDefaultImplementationForNothing(); }
    bool useDefaultImplementationForLowCardinalityColumns() const override { return text->useDefaultImplementationForLowCardinalityColumns(); }
    bool useDefaultImplementationForSparseColumns() const override { return text->useDefaultImplementationForSparseColumns(); }
    bool canBeExecutedOnLowCardinalityDictionary() const override { return text->canBeExecutedOnLowCardinalityDictionary(); }
    bool useDefaultImplementationForDynamic() const override { return text->useDefaultImplementationForDynamic(); }
    DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override { return text->getReturnTypeForDefaultImplementationForDynamic(); }
    DataTypePtr getReturnTypeForDefaultImplementationForDynamic(const DataTypes & arguments) const override
    {
        return text->getReturnTypeForDefaultImplementationForDynamic(arguments);
    }
    bool useDefaultImplementationForVariant() const override { return text->useDefaultImplementationForVariant(); }
    bool useDefaultImplementationForVariantWithCustomName(const DataTypePtr & type) const override
    {
        return text->useDefaultImplementationForVariantWithCustomName(type);
    }
    bool useDefaultImplementationForDynamicOrVariantArgument(const ColumnsWithTypeAndName & arguments, size_t argument_index) const override
    {
        return text->useDefaultImplementationForDynamicOrVariantArgument(arguments, argument_index);
    }

private:
    const FunctionToOverloadResolverAdaptor & choose(const DataTypePtr & first_argument_type) const
    {
        return first_argument_type && isObject(removeNullable(first_argument_type)) ? *object : *text;
    }

    std::shared_ptr<FunctionToOverloadResolverAdaptor> text;
    std::shared_ptr<FunctionToOverloadResolverAdaptor> object;
};

}
