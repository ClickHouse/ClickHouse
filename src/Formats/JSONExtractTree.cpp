#include "config.h"
#include <Formats/FormatSettings.h>

#include <algorithm>
#include <Formats/ColumnJSONParser.h>
#include <Formats/JSONExtractTree.h>
#include <Formats/SchemaInferenceUtils.h>

#include <Core/AccurateComparison.h>
#include <Core/DecimalFunctions.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#if USE_SIMDJSON
#include <Common/JSONParsers/SimdJSONParser.h>
#endif
#if USE_RAPIDJSON
#include <Common/JSONParsers/RapidJSONParser.h>
#else
#include <Common/JSONParsers/DummyJSONParser.h>
#endif

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnObject.h>
#include <Columns/IColumn.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/Serializations/SerializationDecimal.h>
#include <DataTypes/Serializations/SerializationVariant.h>
#include <DataTypes/Serializations/SerializationObject.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypesCache.h>


#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/parseDateTimeBestEffort.h>

#include <Interpreters/convertFieldToType.h>

#include <Common/memcpySmall.h>

#include <base/memcmpSmall.h>

#include <bit>
#include <limits>
#include <Common/ListWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

/// A stored value of such a type converts to another one of them as a number.
bool isNumberLikeType(const IDataType & type)
{
    WhichDataType which(type);
    return which.isInteger() || which.isFloat() || which.isDecimal() || which.isDateOrDate32()
        || which.isDateTime() || which.isDateTime64() || which.isTime() || which.isTime64();
}

bool isDecimalLikeType(const IDataType & type)
{
    WhichDataType which(type);
    return which.isDecimal() || which.isDateTime64() || which.isTime64();
}

/// A `Decimal`, `DateTime64` or `Time64` value as a `Float64`, or as its whole part, which `convertFieldToType` converts to a
/// type other than these. With `no_truncation`, Null instead of the whole part of a value with a fractional part.
template <typename DecimalType>
Field decimalToNumber(const Field & value, bool to_float, bool no_truncation)
{
    const auto & decimal = value.safeGet<DecimalField<DecimalType>>();
    if (to_float)
        return DecimalUtils::convertTo<Float64>(decimal.getValue(), decimal.getScale());
    if (no_truncation && DecimalUtils::getFractionalPart(decimal.getValue(), decimal.getScale()) != 0)
        return {};
    return Field(DecimalUtils::getWholePart(decimal.getValue(), decimal.getScale()));
}

/// The stored value of a `ColumnJSONParser` element converted to `to_type`, Null if the conversion does not apply or the value
/// is out of range. A stored type that is not a number nor a string converts only to the same type, or `IPv4` to `IPv6`
/// (the IPv4-mapped address). A float value converts to a type other than a float or a decimal by its whole part, as a
/// `Decimal` does. With `no_truncation`, a value with a fractional part does not convert to an integer type.
Field convertStoredValue(const IColumn & column, size_t row, const IDataType & type, const IDataType & to_type, bool no_truncation = false)
{
    WhichDataType which(type);
    WhichDataType which_to(to_type);
    bool number_like = (isNumberLikeType(type) || which.isEnum()) && isNumberLikeType(to_type);
    bool ipv4_to_ipv6 = which.isIPv4() && which_to.isIPv6();
    if (!number_like && !ipv4_to_ipv6)
        return {};

    Field value = column[row];
    if (ipv4_to_ipv6)
    {
        UInt32 ipv4 = value.safeGet<IPv4>().toUnderType();
        IPv6 ipv6{UInt128(0)};
        auto * bytes = reinterpret_cast<UInt8 *>(&ipv6.toUnderType());
        bytes[10] = 0xff;
        bytes[11] = 0xff;
        for (size_t i = 0; i < 4; ++i)
            bytes[12 + i] = static_cast<UInt8>(ipv4 >> (24 - 8 * i));
        return Field(ipv6);
    }

    const IDataType * value_type = &type;
    if (isDecimalLikeType(type) && !isDecimalLikeType(to_type))
    {
        static const DataTypePtr date_time_type = std::make_shared<DataTypeDateTime>();
        static const DataTypePtr time_type = std::make_shared<DataTypeTime>();
        bool to_float = which_to.isFloat();
        switch (value.getType())
        {
            case Field::Types::Decimal32: value = decimalToNumber<Decimal32>(value, to_float, no_truncation); break;
            case Field::Types::Decimal64: value = decimalToNumber<Decimal64>(value, to_float, no_truncation); break;
            case Field::Types::Decimal128: value = decimalToNumber<Decimal128>(value, to_float, no_truncation); break;
            case Field::Types::Decimal256: value = decimalToNumber<Decimal256>(value, to_float, no_truncation); break;
            case Field::Types::Decimal512: value = decimalToNumber<Decimal512>(value, to_float, no_truncation); break;
            default: return {};
        }
        if (value.isNull())
            return {};
        /// The whole part of a `DateTime64` or a `Time64` is the value of a `DateTime` or a `Time`.
        if (to_float)
            value_type = nullptr;
        else if (which.isDateTime64())
            value_type = date_time_type.get();
        else if (which.isTime64())
            value_type = time_type.get();
        else
            value_type = nullptr;
    }
    else if (which.isFloat() && !which_to.isFloat() && !isDecimalLikeType(to_type))
    {
        Float64 number = value.safeGet<Float64>();
        Float64 whole = std::trunc(number);
        if (no_truncation && whole != number)
            return {};
        value = Field(whole);
    }
    Field result = tryConvertFieldToType(value, to_type, value_type, {}, /*strict=*/ false, /*convert_inexact_floats=*/ true);
    if (!result.isNull() && to_type.getName() == "Bool")
        result = Field(result.safeGet<UInt64>() != 0);
    return result;
}

template <typename NumberType>
bool tryConvertStoredValueToNumber(const IColumn & column, size_t row, const IDataType & type, NumberType & value, String & error)
{
    static const DataTypePtr number_type = std::make_shared<DataTypeNumber<NumberType>>();
    Field converted = convertStoredValue(column, row, type, *number_type);
    if (converted.isNull())
    {
        error = fmt::format("cannot convert a value of type {} to {}", type.getName(), TypeName<NumberType>);
        return false;
    }
    value = static_cast<NumberType>(converted.safeGet<NearestFieldType<NumberType>>());
    return true;
}

const SerializationPtr & getDynamicSerializationForSharedData()
{
    static thread_local const SerializationPtr dynamic_serialization = DataTypeDynamic().getDefaultSerialization();
    return dynamic_serialization;
}

}

template <typename JSONParser>
bool jsonElementToStringImpl(const typename JSONParser::Element & element, WriteBuffer & buf, const FormatSettings & format_settings, size_t max_depth, size_t depth)
{
    if constexpr (std::is_same_v<JSONParser, ColumnJSONParser>)
    {
        if (element.writeStoredValueAsJSON(buf, format_settings))
            return true;
    }

    if (element.isInt64())
    {
        writeIntText(element.getInt64(), buf);
        return true;
    }
    if (element.isUInt64())
    {
        writeIntText(element.getUInt64(), buf);
        return true;
    }
    if (element.isDouble())
    {
        writeFloatText(element.getDouble(), buf);
        return true;
    }
    if (element.isBool())
    {
        if (element.getBool())
            writeCString("true", buf);
        else
            writeCString("false", buf);
        return true;
    }
    if (element.isString())
    {
        writeJSONString(element.getString(), buf, format_settings);
        return true;
    }
    if (element.isArray() || element.isObject())
    {
        if (max_depth && depth > max_depth)
        {
            writeCString("...", buf);
            return false;
        }

        /// The parsers build the document iteratively, so its nesting depth is bounded only by the
        /// input. Checked in the nested branches only, to keep the scalar path free.
        checkStackSize();
    }
    if (element.isArray())
    {
        bool complete = true;
        writeChar('[', buf);
        bool need_comma = false;
        for (auto value : element.getArray())
        {
            if (std::exchange(need_comma, true))
                writeChar(',', buf);
            complete &= jsonElementToStringImpl<JSONParser>(value, buf, format_settings, max_depth, depth + 1);
        }
        writeChar(']', buf);
        return complete;
    }
    if (element.isObject())
    {
        bool complete = true;
        writeChar('{', buf);
        bool need_comma = false;
        for (auto [key, value] : element.getObject())
        {
            if (std::exchange(need_comma, true))
                writeChar(',', buf);
            writeJSONString(key, buf, format_settings);
            writeChar(':', buf);
            complete &= jsonElementToStringImpl<JSONParser>(value, buf, format_settings, max_depth, depth + 1);
        }
        writeChar('}', buf);
        return complete;
    }
    if (element.isNull())
        writeCString("null", buf);

    return true;
}

template <typename JSONParser>
bool jsonElementToString(const typename JSONParser::Element & element, WriteBuffer & buf, const FormatSettings & format_settings, size_t max_depth)
{
    return jsonElementToStringImpl<JSONParser>(element, buf, format_settings, max_depth, 1);
}

template <typename JSONParser, typename NumberType>
bool tryGetNumericValueFromJSONElement(
    NumberType & value,
    const typename JSONParser::Element & element,
    bool convert_bool_to_number,
    bool allow_type_conversion,
    bool no_int_truncation_from_double,
    bool precise_float_parsing,
    String & error)
{
    if constexpr (std::is_same_v<JSONParser, ColumnJSONParser>)
    {
        const IColumn * stored_column = nullptr;
        size_t stored_row = 0;
        const IDataType * stored_type = nullptr;
        if (element.getStoredValue(stored_column, stored_row, stored_type))
            return tryConvertStoredValueToNumber(*stored_column, stored_row, *stored_type, value, error);
    }

    switch (element.type())
    {
        case ElementType::DOUBLE:
            if constexpr (is_floating_point<NumberType>)
            {
                /// We permit inaccurate conversion of double to float.
                /// Example: double 0.1 from JSON is not representable in float.
                /// But it will be more convenient for user to perform conversion.
                value = static_cast<NumberType>(element.getDouble());
            }
            else if (!allow_type_conversion || !accurate::convertNumeric<Float64, NumberType, false>(element.getDouble(), value))
            {
                error = fmt::format("cannot convert double value {} to {}", element.getDouble(), TypeName<NumberType>);
                return false;
            }
            else if (no_int_truncation_from_double && static_cast<Float64>(value) != element.getDouble())
            {
                /// The JSON double has a fractional part (or is otherwise not exactly representable as `NumberType`).
                /// Refuse the conversion so that the caller (e.g. `VariantNode`) can fall through to a
                /// floating-point or `Decimal` member that represents the value losslessly.
                error = fmt::format("cannot convert non-integral double value {} to {} without truncation", element.getDouble(), TypeName<NumberType>);
                return false;
            }
            break;
        case ElementType::UINT64:
            if (!accurate::convertNumeric<UInt64, NumberType, false>(element.getUInt64(), value))
            {
                error = fmt::format("cannot convert UInt64 value {} to {}", element.getUInt64(), TypeName<NumberType>);
                return false;
            }
            break;
        case ElementType::INT64:
            if (!accurate::convertNumeric<Int64, NumberType, false>(element.getInt64(), value))
            {
                error = fmt::format("cannot convert Int64 value {} to {}", element.getInt64(), TypeName<NumberType>);
                return false;
            }
            break;
        case ElementType::BOOL:
            if (convert_bool_to_number && allow_type_conversion)
            {
                value = static_cast<NumberType>(element.getBool());
                break;
            }
            error = fmt::format("cannot convert bool value to {}", TypeName<NumberType>);
            return false;
        case ElementType::STRING:
        {
            if (!allow_type_conversion)
                return false;

            auto rb = ReadBufferFromMemory{element.getString()};
            if constexpr (is_floating_point<NumberType>)
            {
                const bool parsed = precise_float_parsing ? tryReadFloatTextPrecise(value, rb) : tryReadFloatImpreciseForCompatibility(value, rb);
                if (!parsed || !rb.eof())
                {
                    error = fmt::format("cannot parse {} value here: \"{}\"", TypeName<NumberType>, element.getString());
                    return false;
                }
            }
            else
            {
                if (tryReadIntText(value, rb) && rb.eof())
                    break;

                if constexpr (is_signed_v<NumberType>)
                {
                    /// `tryReadIntText` rejects a decimal integer literal only when it is out of range.
                    std::string_view digits = element.getString();
                    if (!digits.empty() && (digits.front() == '-' || digits.front() == '+'))
                        digits.remove_prefix(1);
                    if (!digits.empty() && std::all_of(digits.begin(), digits.end(), isNumericASCII))
                    {
                        error = fmt::format("value {} is out of bounds of type {}", element.getString(), TypeName<NumberType>);
                        return false;
                    }
                }

                /// Try to parse float and convert it to integer.
                Float64 tmp_float = 0;
                rb.position() = rb.buffer().begin();
                const bool parsed = precise_float_parsing ? tryReadFloatTextPrecise(tmp_float, rb) : tryReadFloatImpreciseForCompatibility(tmp_float, rb);
                if (!parsed || !rb.eof())
                {
                    error = fmt::format("cannot parse {} value here: \"{}\"", TypeName<NumberType>, element.getString());
                    return false;
                }

                if (!accurate::convertNumeric<Float64, NumberType, false>(tmp_float, value))
                {
                    error = fmt::format("cannot parse {} value here: \"{}\"", TypeName<NumberType>, element.getString());
                    return false;
                }

                if (no_int_truncation_from_double && static_cast<Float64>(value) != tmp_float)
                {
                    /// The JSON string parsed as a non-integral float. Refuse the truncating conversion so
                    /// `VariantNode` can fall through to a floating-point or `Decimal` member.
                    error = fmt::format("cannot parse {} value here: \"{}\" (non-integral)", TypeName<NumberType>, element.getString());
                    return false;
                }
            }
            break;
        }
        default:
            return false;
    }

    return true;
}

namespace
{

/// Reserve capacity for a chars buffer that is grown incrementally (one document per call). Keeps the
/// default power-of-two doubling (amortized O(1) appends) until a single growth increment would exceed
/// `max_growth_step`, after which it grows by exact step-sized chunks. This bounds the over-allocation
/// for large buffers (e.g. shared-data path names) without reallocating on every row, which a plain
/// per-row `reserve_exact` would cause. `max_growth_step == 0` keeps pure power-of-two growth.
void reserveCharsWithGrowthCap(ColumnString::Chars & chars, size_t required, size_t max_growth_step)
{
    if (required <= chars.capacity())
        return;

    if (max_growth_step == 0)
    {
        chars.reserve(required);
        return;
    }

    size_t new_capacity = chars.capacity() * 2;
    if (new_capacity - chars.capacity() > max_growth_step)
        new_capacity = chars.capacity() + max_growth_step;
    chars.reserve_exact(std::max(new_capacity, required));
}

/// `IColumn::insertDefault` inserts the zero of the column, which is not the default of every type (an `Enum`
/// whose smallest value is not 0, or a `Tuple` or `JSON` holding one). nullptr when it is.
DataTypePtr getTypeForDefault(const DataTypePtr & type)
{
    return type->isDefaultInsertTrivial() ? nullptr : type;
}

void insertDefaultOfType(IColumn & column, const DataTypePtr & type_for_default)
{
    if (type_for_default)
        type_for_default->insertDefaultInto(column);
    else
        column.insertDefault();
}

template <typename JSONParser>
String jsonElementToString(const typename JSONParser::Element & element, const FormatSettings & format_settings)
{
    WriteBufferFromOwnString buf;
    jsonElementToString<JSONParser>(element, buf, format_settings);
    return buf.str();
}

/// A message quotes untrusted input, so producing one must not recurse deeply or grow huge.
constexpr size_t MAX_DEPTH_IN_ERROR_MESSAGE = 64;

template <typename JSONParser>
String jsonElementToStringForError(const typename JSONParser::Element & element, const FormatSettings & format_settings)
{
    WriteBufferFromOwnString buf;
    jsonElementToString<JSONParser>(element, buf, format_settings, MAX_DEPTH_IN_ERROR_MESSAGE);
    return buf.str();
}

/// Writes the element as a column's text value. A value cannot be elided like a message, so one
/// nested deeper than the limit is rejected instead.
template <typename JSONParser>
bool jsonElementToStringValue(const typename JSONParser::Element & element, WriteBuffer & buf, const FormatSettings & format_settings, String & error)
{
    if (jsonElementToString<JSONParser>(element, buf, format_settings, format_settings.json.max_depth))
        return true;

    error = fmt::format("Maximum JSON depth ({}) exceeded. Consider raising input_format_json_max_depth setting.", format_settings.json.max_depth);
    return false;
}

template <typename JSONParser, typename NumberType>
class NumericNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit NumericNode(bool is_bool_type_ = false) : is_bool_type(is_bool_type_) { }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull())
        {
            if (format_settings.null_as_default)
            {
                column.insertDefault();
                return true;
            }

            error = fmt::format("cannot parse {} value from null", TypeName<NumberType>);
            return false;
        }

        if (is_bool_type && (!insert_settings.allow_type_conversion || insert_settings.no_number_to_bool_conversion))
        {
            if (!element.isBool())
                return false;
            assert_cast<ColumnVector<NumberType> &>(column).insertValue(element.getBool());
            return true;
        }

        NumberType value{};
        if (!tryGetNumericValueFromJSONElement<JSONParser, NumberType>(value, element, /*convert_bool_to_number=*/ true, insert_settings.allow_type_conversion, insert_settings.no_int_truncation_from_double, format_settings.precise_float_parsing, error))
        {
            if (error.empty())
                error = fmt::format("cannot read {} value from JSON element: {}", TypeName<NumberType>, jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        if (is_bool_type)
            value = static_cast<bool>(value);

        auto & col_vec = assert_cast<ColumnVector<NumberType> &>(column);
        col_vec.insertValue(value);
        return true;
    }

protected:
    bool is_bool_type;
};

template <typename JSONParser, typename NumberType>
class LowCardinalityNumericNode : public NumericNode<JSONParser, NumberType>
{
public:
    explicit LowCardinalityNumericNode(bool is_nullable_, bool is_bool_type_ = false)
        : NumericNode<JSONParser, NumberType>(is_bool_type_), is_nullable(is_nullable_)
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull())
        {
            if (is_nullable || format_settings.null_as_default)
            {
                column.insertDefault();
                return true;
            }

            error = fmt::format("cannot parse {} value from null", TypeName<NumberType>);
            return false;
        }

        if (this->is_bool_type && (!insert_settings.allow_type_conversion || insert_settings.no_number_to_bool_conversion))
        {
            if (!element.isBool())
                return false;
            UInt8 value = element.getBool();
            assert_cast<ColumnLowCardinality &>(column).insertData(reinterpret_cast<const char *>(&value), sizeof(value));
            return true;
        }

        NumberType value;
        if (!tryGetNumericValueFromJSONElement<JSONParser, NumberType>(value, element, /*convert_bool_to_number=*/ true, insert_settings.allow_type_conversion, insert_settings.no_int_truncation_from_double, format_settings.precise_float_parsing, error))
        {
            if (error.empty())
                error = fmt::format("cannot read {} value from JSON element: {}", TypeName<NumberType>, jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        if (this->is_bool_type)
            value = static_cast<bool>(value);

        auto & col_lc = assert_cast<ColumnLowCardinality &>(column);
        col_lc.insertData(reinterpret_cast<const char *>(&value), sizeof(value));
        return true;
    }

private:
    bool is_nullable;
};

template <typename JSONParser>
class StringNode : public JSONExtractTreeNode<JSONParser>
{
public:
    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull())
        {
            if (format_settings.null_as_default)
            {
                column.insertDefault();
                return true;
            }
            error = "cannot parse String value from null";
            return false;
        }

        if (!element.isString())
        {
            if (!insert_settings.allow_type_conversion)
                return false;

            auto & col_str = assert_cast<ColumnString &>(column);
            auto & chars = col_str.getChars();
            size_t prev_chars_size = chars.size();
            bool written = false;
            {
                WriteBufferFromVector<ColumnString::Chars> buf(chars, AppendModeTag(), format_settings.json_max_string_column_growth_step);
                written = jsonElementToStringValue<JSONParser>(element, buf, format_settings, error);
            }
            if (!written)
            {
                chars.resize_assume_reserved(prev_chars_size);
                return false;
            }
            col_str.getOffsets().push_back(chars.size());
        }
        else
        {
            auto value = element.getString();
            auto & col_str = assert_cast<ColumnString &>(column);
            col_str.insertData(value.data(), value.size());
        }
        return true;
    }
};

template <typename JSONParser>
class LowCardinalityStringNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit LowCardinalityStringNode(bool is_nullable_) : is_nullable(is_nullable_) { }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull())
        {
            if (is_nullable || format_settings.null_as_default)
            {
                column.insertDefault();
                return true;
            }

            error = "cannot parse String value from null";
            return false;
        }

        if (!element.isString())
        {
            if (!insert_settings.allow_type_conversion)
                return false;

            WriteBufferFromOwnString buf;
            if (!jsonElementToStringValue<JSONParser>(element, buf, format_settings, error))
                return false;

            auto value = buf.str();
            assert_cast<ColumnLowCardinality &>(column).insertData(value.data(), value.size());
        }
        else
        {
            auto value = element.getString();
            assert_cast<ColumnLowCardinality &>(column).insertData(value.data(), value.size());
        }

        return true;
    }

private:
    bool is_nullable;
};

template <typename JSONParser>
class FixedStringNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit FixedStringNode(size_t fixed_length_) : fixed_length(fixed_length_) { }
    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull())
        {
            if (format_settings.null_as_default)
            {
                column.insertDefault();
                return true;
            }

            error = "cannot parse FixedString value from null";
            return false;
        }

        if (!element.isString())
        {
            if (!insert_settings.allow_type_conversion)
                return false;
            WriteBufferFromOwnString buf;
            if (!jsonElementToStringValue<JSONParser>(element, buf, format_settings, error))
                return false;

            return checkValueSizeAndInsert(column, buf.str(), error);
        }
        return checkValueSizeAndInsert(column, element.getString(), error);
    }

private:
    template <typename T>
    bool checkValueSizeAndInsert(IColumn & column, const T & value, String & error) const
    {
        if (value.size() > fixed_length)
        {
            error = fmt::format("too large string for FixedString({}): {}", fixed_length, value);
            return false;
        }
        assert_cast<ColumnFixedString &>(column).insertData(value.data(), value.size());
        return true;
    }

    size_t fixed_length;
};

template <typename JSONParser>
class LowCardinalityFixedStringNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit LowCardinalityFixedStringNode(bool is_nullable_, size_t fixed_length_) : is_nullable(is_nullable_), fixed_length(fixed_length_)
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull())
        {
            if (is_nullable || format_settings.null_as_default)
            {
                column.insertDefault();
                return true;
            }
            error = "cannot parse FixedString value from null";
            return false;
        }

        if (!element.isString())
        {
            if (!insert_settings.allow_type_conversion)
                return false;
            WriteBufferFromOwnString buf;
            if (!jsonElementToStringValue<JSONParser>(element, buf, format_settings, error))
                return false;

            return checkValueSizeAndInsert(column, buf.str(), error);
        }
        return checkValueSizeAndInsert(column, element.getString(), error);
    }

private:
    /// Values up to this length are padded on the stack instead of through a `String`.
    static constexpr size_t max_padding_on_stack = 64;

    template <typename T>
    bool checkValueSizeAndInsert(IColumn & column, const T & value, String & error) const
    {
        if (value.size() > fixed_length)
        {
            error = fmt::format("too large string for FixedString({}): {}", fixed_length, value);
            return false;
        }

        // For the non low cardinality case of FixedString, the padding is done in the FixedString Column implementation.
        // In order to avoid having to pass the data to a FixedString Column and read it back (which would slow down the execution)
        // the data is padded here and written directly to the Low Cardinality Column
        auto & lc_column = assert_cast<ColumnLowCardinality &>(column);
        if (value.size() == fixed_length)
        {
            lc_column.insertData(value.data(), value.size());
        }
        else if (fixed_length <= max_padding_on_stack)
        {
            /// Building a `String` here costs a copy plus an out of line `resize` on every value.
            /// The buffer is zeroed with a constant size so that the compiler inlines it.
            char padded_value[max_padding_on_stack];
            memset(padded_value, 0, max_padding_on_stack);
            memcpySmall(padded_value, value.data(), value.size());
            lc_column.insertData(padded_value, fixed_length);
        }
        else
        {
            String padded_value(value);
            padded_value.resize(fixed_length, '\0');
            lc_column.insertData(padded_value.data(), padded_value.size());
        }
        return true;
    }

    bool is_nullable;
    size_t fixed_length;
};

template <typename JSONParser>
class UUIDNode : public JSONExtractTreeNode<JSONParser>
{
public:
    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings &,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default)
        {
            column.insertDefault();
            return true;
        }

        if (!element.isString())
        {
            error = fmt::format("cannot read UUID value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto data = element.getString();
        UUID uuid;
        if (!tryParse(uuid, data))
        {
            error = fmt::format("cannot parse UUID value here: {}", data);
            return false;
        }

        assert_cast<ColumnUUID &>(column).insert(uuid);
        return true;
    }


    static bool tryParse(UUID & uuid, std::string_view data)
    {
        ReadBufferFromMemory buf(data);
        return tryReadUUIDText(uuid, buf) && buf.eof();
    }
};

template <typename JSONParser>
class LowCardinalityUUIDNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit LowCardinalityUUIDNode(bool is_nullable_) : is_nullable(is_nullable_) { }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings &,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && (is_nullable || format_settings.null_as_default))
        {
            column.insertDefault();
            return true;
        }

        if (!element.isString())
        {
            error = fmt::format("cannot read UUID value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto data = element.getString();
        ReadBufferFromMemory buf(data);
        UUID uuid;
        if (!tryReadUUIDText(uuid, buf) || !buf.eof())
        {
            error = fmt::format("cannot parse UUID value here: {}", data);
            return false;
        }
        assert_cast<ColumnLowCardinality &>(column).insertData(reinterpret_cast<const char *>(&uuid), sizeof(uuid));
        return true;
    }

private:
    bool is_nullable;
};

template <typename JSONParser, typename DateType, typename ColumnNumericType>
class DateNode : public JSONExtractTreeNode<JSONParser>
{
public:
    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default)
        {
            column.insertDefault();
            return true;
        }

        if (!element.isString())
        {
            error = fmt::format("cannot read Date value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto data = element.getString();
        DateType date;
        /// With schema-inference parsing accept a string only if it would be inferred as a Date on its own.
        /// tryInferDateFromString covers DayNum; Date32 has no such inference, so it keeps the lenient parse.
        if constexpr (std::is_same_v<DateType, DayNum>)
        {
            if (insert_settings.parse_date_time_strings_as_schema_inference)
            {
                if (!tryInferDateFromString(data, date))
                {
                    error = fmt::format("cannot parse Date value here: {}", data);
                    return false;
                }

                assert_cast<ColumnVector<ColumnNumericType> &>(column).insertValue(date);
                return true;
            }
        }

        ReadBufferFromMemory buf(data);
        const bool saturate = !format_settings.throwOnDateTimeOverflow();
        if (!tryReadDateText(date, buf, DateLUT::instance(), nullptr, saturate) || !buf.eof())
        {
            error = fmt::format("cannot parse Date value here: {}", data);
            return false;
        }

        assert_cast<ColumnVector<ColumnNumericType> &>(column).insertValue(date);
        return true;
    }
};

/// A declared time zone belongs to the value, so it wins; without one the value is read in the
/// reading session's zone. Resolving it per use rather than holding it is what lets `DynamicNode`
/// reuse a cached node in a later query.
const DateLUTImpl & getTimeZoneToParseIn(const TimezoneMixin & type_time_zone, const FormatSettings & format_settings)
{
    /// Settings built by hand, as in internal casts, carry no zone; the type's own then stands.
    if (!type_time_zone.hasExplicitTimeZone() && format_settings.session_time_zone)
        return *format_settings.session_time_zone;

    return type_time_zone.getTimeZone();
}

template <typename JSONParser>
class DateTimeNode : public JSONExtractTreeNode<JSONParser>, public TimezoneMixin
{
public:
    explicit DateTimeNode(const DataTypeDateTime & datetime_type)
        : TimezoneMixin(datetime_type), utc_time_zone(DateLUT::instance("UTC"))
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default)
        {
            column.insertDefault();
            return true;
        }

        const bool saturate = !format_settings.throwOnDateTimeOverflow();
        time_t value = 0;
        if (element.isString())
        {
            auto data = element.getString();
            /// With schema-inference parsing accept a string only if it would be inferred as a date time on
            /// its own; the strict parser rejects numeric and fractional strings and out-of-range values.
            const bool parsed = insert_settings.parse_date_time_strings_as_schema_inference
                ? tryInferDateTimeFromString(data, value, format_settings, getTimeZoneToParseIn(*this, format_settings), utc_time_zone)
                : tryParse(value, data, format_settings);
            if (!parsed)
            {
                error = fmt::format("cannot parse DateTime value here: {}", data);
                return false;
            }
        }
        else if (insert_settings.allow_type_conversion && (element.isInt64() || element.isUInt64()))
        {
            if (element.isInt64())
            {
                /// A negative integer is a pre-epoch Unix timestamp; the final clamp below brings it into the
                /// `DateTime` range (the epoch), matching the row input serializer, rather than rejecting it.
                /// With `read_datetime_number_as_raw_value` (pre-26.8) a negative integer is rejected as before.
                if (format_settings.read_datetime_number_as_raw_value && element.getInt64() < 0)
                {
                    error = fmt::format("cannot convert negative integer value {} to DateTime", element.getInt64());
                    return false;
                }
                value = element.getInt64();
                if (!saturate && (value < 0 || value > 0xFFFFFFFF))
                {
                    error = fmt::format("value {} is out of bounds of type DateTime", value);
                    return false;
                }
            }
            else
            {
                /// Clamp in the unsigned domain before narrowing to time_t,
                /// because values above INT64_MAX would wrap to negative on cast.
                UInt64 raw = element.getUInt64();
                if (!saturate && raw > 0xFFFFFFFF)
                {
                    error = fmt::format("value {} is out of bounds of type DateTime", raw);
                    return false;
                }
                value = static_cast<time_t>(std::min(raw, UInt64(0xFFFFFFFF)));
            }
        }
        else if (insert_settings.allow_type_conversion && element.isDouble() && !format_settings.read_datetime_number_as_raw_value)
        {
            /// A fractional number is a Unix timestamp truncated to whole seconds. Parse its shortest round-trip
            /// text through the shared row-input reader so precision-overflow (e.g. `1e39`) is rejected and a
            /// negative value is clamped to the epoch, matching the row input path. Parity holds only up to
            /// `Float64` precision: the DOM parser has already rounded the literal, so a value it cannot represent
            /// exactly can cross the second boundary (`1703363853.9999999` arrives here as `1703363854.0`).
            String str_value = jsonElementToString<JSONParser>(element, format_settings);
            ReadBufferFromMemory buf(str_value);
            if (!tryReadDateTimeAsNumber(value, buf, saturate) || !buf.eof())
            {
                error = fmt::format("cannot read DateTime value from JSON element: {}", str_value);
                return false;
            }
        }
        else
        {
            error = fmt::format("cannot read DateTime value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        assert_cast<ColumnDateTime &>(column).insert(std::clamp<time_t>(value, 0, static_cast<time_t>(0xFFFFFFFF)));
        return true;
    }

    bool tryParse(time_t & value, std::string_view data, const FormatSettings & format_settings) const
    {
        const bool saturate_on_overflow = !format_settings.throwOnDateTimeOverflow();
        const auto overflow = saturate_on_overflow ? DateTimeOverflow::Saturate : DateTimeOverflow::Report;
        ReadBufferFromMemory buf(data);
        const auto & parse_time_zone = getTimeZoneToParseIn(*this, format_settings);
        switch (format_settings.date_time_input_format)
        {
            case FormatSettings::DateTimeInputFormat::Basic:
                if (tryReadDateTimeText(value, buf, parse_time_zone, nullptr, nullptr, saturate_on_overflow) && buf.eof())
                    return true;
                break;
            case FormatSettings::DateTimeInputFormat::BestEffort:
                if (tryParseDateTimeBestEffort(value, buf, parse_time_zone, utc_time_zone, overflow) && buf.eof())
                    return true;
                break;
            case FormatSettings::DateTimeInputFormat::BestEffortUS:
                if (tryParseDateTimeBestEffortUS(value, buf, parse_time_zone, utc_time_zone, overflow) && buf.eof())
                    return true;
                break;
        }

        return false;
    }

    /// Needed for the `best_effort` date/time input formats. Not in `TimezoneMixin`, so that merely naming a
    /// `DateTime` type does not build a UTC lookup table; see the note there.
    const DateLUTImpl & utc_time_zone;
};

template <typename JSONParser>
class TimeNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit TimeNode(const DataTypeTime &) { }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default)
        {
            column.insertDefault();
            return true;
        }

        time_t value = 0;
        if (element.isString())
        {
            if (!tryParse(value, element.getString(), format_settings.date_time_input_format))
            {
                error = fmt::format("cannot parse Time value here: {}", element.getString());
                return false;
            }
        }
        else if (insert_settings.allow_type_conversion && (element.isInt64() || element.isUInt64()))
        {
            /// 999:59:59, the largest `Time` value.
            constexpr Int64 max_time_seconds = 999 * 3600 + 59 * 60 + 59;
            const bool out_of_range = element.isInt64()
                ? element.getInt64() < -max_time_seconds || element.getInt64() > max_time_seconds
                : element.getUInt64() > static_cast<UInt64>(max_time_seconds);
            if (out_of_range)
            {
                error = fmt::format("value {} is out of bounds of type Time", jsonElementToStringForError<JSONParser>(element, format_settings));
                return false;
            }
            value = element.isInt64() ? element.getInt64() : element.getUInt64();
        }
        else
        {
            error = fmt::format("cannot read Time value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        assert_cast<ColumnTime &>(column).insert(value);
        return true;
    }

    bool tryParse(time_t & value, std::string_view data, FormatSettings::DateTimeInputFormat /*time_input_format*/) const
    {
        ReadBufferFromMemory buf(data);
        const auto & date_lut = DateLUT::instance();

        if (tryReadTimeText(value, buf, date_lut) && buf.eof())
            return true;

        return false;
    }
};

template <typename JSONParser, typename DecimalType>
class DecimalNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit DecimalNode(const DataTypePtr & type) : scale(assert_cast<const DataTypeDecimal<DecimalType> &>(*type).getScale()) { }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings &,
        const FormatSettings & format_settings,
        String & error) const override
    {
        DecimalType value{};

        switch (element.type())
        {
            case ElementType::DOUBLE:
            {
                // Try to preserve precision by converting to string first
                // This avoids floating-point precision loss during decimal conversion
                String str_value = jsonElementToString<JSONParser>(element, format_settings);
                auto rb = ReadBufferFromMemory{str_value};

                if (SerializationDecimal<DecimalType>::tryReadText(value, rb, DecimalUtils::max_precision<DecimalType>, scale))
                {
                    break;
                }

                /// Use the non-throwing conversion so that an out-of-range number degrades to the default value,
                /// matching the `STRING` case below and the best-effort contract of `JSONExtract`.
                if (!tryConvertToDecimal<DataTypeNumber<Float64>, DataTypeDecimal<DecimalType>>(element.getDouble(), scale, value))
                {
                    error = fmt::format("cannot convert double value {} to Decimal", element.getDouble());
                    return false;
                }
                break;
            }
            case ElementType::UINT64:
                if (!tryConvertToDecimal<DataTypeNumber<UInt64>, DataTypeDecimal<DecimalType>>(element.getUInt64(), scale, value))
                {
                    error = fmt::format("cannot convert UInt64 value {} to Decimal", element.getUInt64());
                    return false;
                }
                break;
            case ElementType::INT64:
                if (!tryConvertToDecimal<DataTypeNumber<Int64>, DataTypeDecimal<DecimalType>>(element.getInt64(), scale, value))
                {
                    error = fmt::format("cannot convert Int64 value {} to Decimal", element.getInt64());
                    return false;
                }
                break;
            case ElementType::STRING:
            {
                auto rb = ReadBufferFromMemory{element.getString()};
                if (!SerializationDecimal<DecimalType>::tryReadText(value, rb, DecimalUtils::max_precision<DecimalType>, scale))
                {
                    error = fmt::format("cannot parse Decimal value here: {}", element.getString());
                    return false;
                }
                break;
            }
            case ElementType::NULL_VALUE:
            {
                if (!format_settings.null_as_default)
                {
                    error = "cannot convert null to Decimal value";
                    return false;
                }
                break;
            }
            default:
            {
                error = fmt::format("cannot read Decimal value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
                return false;
            }
        }

        assert_cast<ColumnDecimal<DecimalType> &>(column).insertValue(value);
        return true;
    }

private:
    UInt32 scale;
};


template <typename JSONParser>
class DateTime64Node : public JSONExtractTreeNode<JSONParser>, public TimezoneMixin
{
public:
    explicit DateTime64Node(const DataTypeDateTime64 & datetime64_type)
        : TimezoneMixin(datetime64_type), utc_time_zone(DateLUT::instance("UTC")), scale(datetime64_type.getScale())
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default)
        {
            column.insertDefault();
            return true;
        }

        DateTime64 value;
        if (element.isString())
        {
            auto data = element.getString();
            /// Accept a string only if it would be inferred as a date time on its own; the strict parser
            /// rejects numeric and fractional strings and out-of-range values.
            const bool parsed = insert_settings.parse_date_time_strings_as_schema_inference
                ? tryInferDateTime64FromString(data, value, format_settings, getTimeZoneToParseIn(*this, format_settings), utc_time_zone, scale)
                : tryParse(value, data, format_settings);
            if (!parsed)
            {
                error = fmt::format("cannot parse DateTime64 value here: {}", data);
                return false;
            }
        }
        else
        {
            if (!insert_settings.allow_type_conversion)
                return false;

            /// An unquoted number is a Unix timestamp in seconds (with optional sub-second precision), scaled to
            /// the column precision. With `read_datetime_number_as_raw_value` (pre-26.8) an integer is instead the
            /// raw scaled value (ticks); a fractional number was always seconds.
            switch (element.type())
            {
                case ElementType::DOUBLE:
                {
                    /// Convert through decimal text rather than `Float64` arithmetic to preserve sub-second
                    /// precision: `convertToDecimal` computes `0.58 * 100 = 57.999...` and truncates to 57 ticks,
                    /// while parsing the text `0.58` at the column scale gives the exact 58 (as the row input path,
                    /// `CAST` and `toDateTime64` do). Parity holds only up to the `Float64` the DOM parser rounded to.
                    String str_value = jsonElementToString<JSONParser>(element, format_settings);
                    ReadBufferFromMemory buf(str_value);
                    if (!tryReadDateTime64AsNumber(value, scale, buf) || !buf.eof())
                    {
                        error = fmt::format("cannot read DateTime64 value from JSON element: {}", str_value);
                        return false;
                    }
                    break;
                }
                case ElementType::UINT64:
                    if (format_settings.read_datetime_number_as_raw_value)
                    {
                        /// Raw ticks are stored in the `Int64` native type; a `UInt64` above `Int64` max would
                        /// narrow to a negative timestamp, so range-check and fail on overflow rather than wrapping.
                        const UInt64 raw = element.getUInt64();
                        if (raw > static_cast<UInt64>(std::numeric_limits<DateTime64::NativeType>::max()))
                        {
                            error = fmt::format("raw DateTime64 tick value {} is out of range", raw);
                            return false;
                        }
                        value.value = static_cast<DateTime64::NativeType>(raw);
                    }
                    /// Use the non-throwing conversion so that an out-of-range timestamp degrades to the default
                    /// value, matching the `DOUBLE` case above and the best-effort contract of `JSONExtract`.
                    else if (!tryConvertToDecimal<DataTypeNumber<UInt64>, DataTypeDecimal<DateTime64>>(element.getUInt64(), scale, value))
                    {
                        error = fmt::format("cannot convert UInt64 value {} to DateTime64", element.getUInt64());
                        return false;
                    }
                    break;
                case ElementType::INT64:
                    if (format_settings.read_datetime_number_as_raw_value)
                        value.value = element.getInt64();
                    else if (!tryConvertToDecimal<DataTypeNumber<Int64>, DataTypeDecimal<DateTime64>>(element.getInt64(), scale, value))
                    {
                        error = fmt::format("cannot convert Int64 value {} to DateTime64", element.getInt64());
                        return false;
                    }
                    break;
                default:
                    error = fmt::format("cannot read DateTime64 value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
                    return false;
            }
        }

        assert_cast<ColumnDateTime64 &>(column).insert(value);
        return true;
    }

    bool tryParse(DateTime64 & value, std::string_view data, const FormatSettings & format_settings) const
    {
        ReadBufferFromMemory buf(data);
        const auto & parse_time_zone = getTimeZoneToParseIn(*this, format_settings);
        switch (format_settings.date_time_input_format)
        {
            case FormatSettings::DateTimeInputFormat::Basic:
                if (tryReadDateTime64Text(value, scale, buf, parse_time_zone) && buf.eof())
                    return true;
                break;
            case FormatSettings::DateTimeInputFormat::BestEffort:
                if (tryParseDateTime64BestEffort(value, scale, buf, parse_time_zone, utc_time_zone) && buf.eof())
                    return true;
                break;
            case FormatSettings::DateTimeInputFormat::BestEffortUS:
                if (tryParseDateTime64BestEffortUS(value, scale, buf, parse_time_zone, utc_time_zone) && buf.eof())
                    return true;
                break;
        }

        return false;
    }

private:
    /// Needed for the `best_effort` date/time input formats. Not in `TimezoneMixin`, so that merely naming a
    /// `DateTime64` type does not build a UTC lookup table; see the note there.
    const DateLUTImpl & utc_time_zone;
    UInt32 scale;
};

template <typename JSONParser>
class Time64Node : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit Time64Node(const DataTypeTime64 & time64_type) : scale(time64_type.getScale())
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default)
        {
            column.insertDefault();
            return true;
        }

        Time64 value;
        if (element.isString())
        {
            if (!tryParse(value, element.getString(), format_settings.date_time_input_format))
            {
                error = fmt::format("cannot parse Time64 value here: {}", element.getString());
                return false;
            }
        }
        else
        {
            if (!insert_settings.allow_type_conversion)
                return false;

            switch (element.type())
            {
                case ElementType::DOUBLE:
                    /// Use the non-throwing conversion so that an out-of-range number degrades to the default value.
                    if (!tryConvertToDecimal<DataTypeNumber<Float64>, DataTypeDecimal<Time64>>(element.getDouble(), scale, value))
                    {
                        error = fmt::format("cannot convert double value {} to Time64", element.getDouble());
                        return false;
                    }
                    break;
                case ElementType::UINT64:
                    /// Ticks above the `Int64` range would wrap into a negative time.
                    if (element.getUInt64() > static_cast<UInt64>(std::numeric_limits<Time64::NativeType>::max()))
                    {
                        error = fmt::format("cannot convert UInt64 value {} to Time64", element.getUInt64());
                        return false;
                    }
                    value.value = element.getUInt64();
                    break;
                case ElementType::INT64:
                    value.value = element.getInt64();
                    break;
                default:
                    error = fmt::format("cannot read Time64 value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
                    return false;
            }
        }

        assert_cast<ColumnTime64 &>(column).insert(value);
        return true;
    }

    bool tryParse(Time64 & value, std::string_view data, FormatSettings::DateTimeInputFormat /*time_input_format*/) const
    {
        ReadBufferFromMemory buf(data);
        const auto & date_lut = DateLUT::instance();

        if (tryReadTime64Text(value, scale, buf, date_lut) && buf.eof())
            return true;

        return false;
    }

private:
    UInt32 scale;
};

template <typename JSONParser, typename Type>
class EnumNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit EnumNode(const typename EnumValues<Type>::Values & name_value_pairs_, Type default_value_)
        : name_value_pairs(name_value_pairs_.begin(), name_value_pairs_.end()), default_value(default_value_)
    {
        for (const auto & name_value_pair : name_value_pairs)
        {
            name_to_value_map.emplace(name_value_pair.first, name_value_pair.second);
            only_values.emplace(name_value_pair.second);
        }
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings &,
        const FormatSettings & format_settings,
        String & error) const override
    {
        auto & col_vec = assert_cast<ColumnVector<Type> &>(column);

        if (element.isNull())
        {
            if (format_settings.null_as_default)
            {
                col_vec.insertValue(default_value);
                return true;
            }

            error = "cannot convert null to Enum value";
            return false;
        }

        if (element.isInt64())
        {
            Type value;
            if (!accurate::convertNumeric(element.getInt64(), value) || !only_values.contains(value))
            {
                error = fmt::format("cannot convert value {} to enum: there is no such value in enum", element.getInt64());
                return false;
            }
            col_vec.insertValue(value);
            return true;
        }

        if (element.isUInt64())
        {
            Type value;
            if (!accurate::convertNumeric(element.getUInt64(), value) || !only_values.contains(value))
            {
                error = fmt::format("cannot convert value {} to enum: there is no such value in enum", element.getUInt64());
                return false;
            }
            col_vec.insertValue(value);
            return true;
        }

        if (element.isString())
        {
            auto value = name_to_value_map.find(element.getString());
            if (value == name_to_value_map.end())
            {
                error = fmt::format("cannot convert value {} to enum: there is no such value in enum", element.getString());
                return false;
            }
            col_vec.insertValue(value->second);
            return true;
        }

        error = fmt::format("cannot read Enum value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
        return false;
    }

private:
    VectorWithMemoryTracking<std::pair<String, Type>> name_value_pairs;
    UnorderedMapWithMemoryTracking<std::string_view, Type> name_to_value_map;
    UnorderedSetWithMemoryTracking<Type> only_values;
    Type default_value;
};

template <typename JSONParser>
class IPv4Node : public JSONExtractTreeNode<JSONParser>
{
public:
    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings &,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default)
        {
            column.insertDefault();
            return true;
        }

        if (!element.isString())
        {
            error = fmt::format("cannot read IPv4 value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto data = element.getString();
        IPv4 value;
        if (!tryParse(value, data))
        {
            error = fmt::format("cannot parse IPv4 value here: {}", data);
            return false;
        }

        assert_cast<ColumnIPv4 &>(column).insert(value);
        return true;
    }

    static bool tryParse(IPv4 & value, std::string_view data)
    {
        ReadBufferFromMemory buf(data);
        return tryReadIPv4Text(value, buf) && buf.eof();
    }
};

template <typename JSONParser>
class IPv6Node : public JSONExtractTreeNode<JSONParser>
{
public:
    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings &,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default)
        {
            column.insertDefault();
            return true;
        }

        if (!element.isString())
        {
            error = fmt::format("cannot read IPv6 value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto data = element.getString();
        IPv6 value;
        if (!tryParse(value, data))
        {
            error = fmt::format("cannot parse IPv6 value here: {}", data);
            return false;
        }

        assert_cast<ColumnIPv6 &>(column).insert(value);
        return true;
    }


    static bool tryParse(IPv6 & value, std::string_view data)
    {
        ReadBufferFromMemory buf(data);
        return tryReadIPv6Text(value, buf) && buf.eof();
    }
};

template <typename JSONParser>
class NullableNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit NullableNode(std::unique_ptr<JSONExtractTreeNode<JSONParser>> nested_) : nested(std::move(nested_)) { }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull())
        {
            column.insertDefault();
            return true;
        }

        auto & col_null = assert_cast<ColumnNullable &>(column);
        if (!nested->insertResultToColumn(col_null.getNestedColumn(), element, insert_settings, format_settings, error))
            return false;
        col_null.getNullMapColumn().insertValue(0);
        return true;
    }

private:
    std::unique_ptr<JSONExtractTreeNode<JSONParser>> nested;
};

template <typename JSONParser>
class LowCardinalityNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit LowCardinalityNode(bool is_nullable_, std::unique_ptr<JSONExtractTreeNode<JSONParser>> nested_)
        : is_nullable(is_nullable_), nested(std::move(nested_))
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && (is_nullable || format_settings.null_as_default))
        {
            column.insertDefault();
            return true;
        }

        auto & col_lc = assert_cast<ColumnLowCardinality &>(column);
        /// `cloneEmpty` after `removeNullable` yields a fresh uniquely-owned column. Cloning first and then
        /// calling `removeNullable` would return the inner column still referenced by the freshly cloned
        /// `Nullable` wrapper, so the following `assumeMutable` would trip `chassert(use_count() == 1)`.
        auto tmp_nested = removeNullable(col_lc.getDictionary().getNestedColumn())->cloneEmpty();
        if (!nested->insertResultToColumn(*tmp_nested, element, insert_settings, format_settings, error))
            return false;

        col_lc.insertFromFullColumn(*tmp_nested, 0);
        return true;
    }

private:
    bool is_nullable;
    std::unique_ptr<JSONExtractTreeNode<JSONParser>> nested;
};

template <typename JSONParser>
class ArrayNode : public JSONExtractTreeNode<JSONParser>
{
public:
    ArrayNode(std::unique_ptr<JSONExtractTreeNode<JSONParser>> nested_, const DataTypePtr & nested_type)
        : nested(std::move(nested_)), nested_type_for_default(getTypeForDefault(nested_type))
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default && insert_settings.null_as_default_in_complex_types)
        {
            column.insertDefault();
            return true;
        }

        if (!element.isArray())
        {
            error = fmt::format("cannot read Array value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto array = element.getArray();

        auto & col_arr = assert_cast<ColumnArray &>(column);
        auto & data = col_arr.getData();
        size_t old_size = data.size();
        bool were_valid_elements = false;

        for (auto value : array)
        {
            if (nested->insertResultToColumn(data, value, insert_settings, format_settings, error))
            {
                were_valid_elements = true;
            }
            else if (insert_settings.insert_default_on_invalid_elements_in_complex_types)
            {
                insertDefaultOfType(data, nested_type_for_default);
            }
            else
            {
                data.popBack(data.size() - old_size);
                return false;
            }
        }

        if (data.size() != old_size && !were_valid_elements)
        {
            data.popBack(data.size() - old_size);
            return false;
        }

        col_arr.getOffsets().push_back(data.size());
        return true;
    }

private:
    std::unique_ptr<JSONExtractTreeNode<JSONParser>> nested;
    DataTypePtr nested_type_for_default;
};

template <typename JSONParser>
class TupleNode : public JSONExtractTreeNode<JSONParser>
{
public:
    TupleNode(
        VectorWithMemoryTracking<std::unique_ptr<JSONExtractTreeNode<JSONParser>>> nested_,
        const Strings & explicit_names_,
        const DataTypePtr & type)
        : nested(std::move(nested_)), explicit_names(explicit_names_.begin(), explicit_names_.end()), type_for_default(getTypeForDefault(type))
    {
        for (size_t i = 0; i != explicit_names.size(); ++i)
            name_to_index_map.emplace(explicit_names[i], i);
        for (const auto & element : assert_cast<const DataTypeTuple &>(*type).getElements())
            element_types_for_default.push_back(getTypeForDefault(element));
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default && insert_settings.null_as_default_in_complex_types)
        {
            insertDefaultOfType(column, type_for_default);
            return true;
        }

        auto & tuple = assert_cast<ColumnTuple &>(column);
        size_t old_size = column.size();
        bool were_valid_elements = false;
        /// When every element got exactly one value, all the nested columns already have the right
        /// size and the `set_size` walk below (a virtual `size` per element) can be skipped. A JSON
        /// object can repeat a key, so the elements that took a value are tracked as a bit set and
        /// not just counted: two values for one element is not the same as one value for two.
        size_t inserted_elements = 0;
        UInt64 filled_elements = 0;

        auto set_size = [&](size_t size)
        {
            for (size_t i = 0; i != tuple.tupleSize(); ++i)
            {
                auto & col = tuple.getColumn(i);
                if (col.size() != size)
                {
                    if (col.size() > size)
                        col.popBack(col.size() - size);
                    else
                        while (col.size() < size)
                            insertDefaultOfType(col, element_types_for_default[i]);
                }
            }
        };

        /// Mark that `index` took a value. Elements past the width of the bit set keep the fixup.
        auto note_inserted_element = [&](size_t index)
        {
            ++inserted_elements;
            if (index < sizeof(filled_elements) * 8)
                filled_elements |= 1ULL << index;
        };

        auto set_size_after_success = [&](size_t size)
        {
            /// One value per element, and each in a distinct element, so every nested column is
            /// already at `size`.
            const bool all_elements_distinct = static_cast<size_t>(std::popcount(filled_elements)) == inserted_elements;
            if (were_valid_elements && inserted_elements == tuple.tupleSize() && all_elements_distinct)
                return;
            set_size(size);
        };

        if (element.isArray())
        {
            /// Positional fill from an array is only meaningful for unnamed tuples:
            /// for named tuples, which array element lands in which field would
            /// depend on the declaration order. Named tuples read from objects only
            /// (like the scalar extraction path and the JSON input formats under
            /// `input_format_json_named_tuples_as_objects`), unless the historical
            /// positional behavior is requested via the setting. Only the JSON
            /// functions set it, so the JSON data type keeps the positional fill.
            if (!name_to_index_map.empty() && format_settings.json.extract_named_tuples_as_objects)
            {
                error = "cannot read named Tuple value from JSON array. You can disable setting "
                        "json_extract_named_tuples_as_objects to fill named tuples from arrays positionally";
                return false;
            }

            auto array = element.getArray();
            auto it = array.begin();

            for (size_t index = 0; (index != nested.size()) && (it != array.end()); ++index)
            {
                if (nested[index]->insertResultToColumn(tuple.getColumn(index), *it++, insert_settings, format_settings, error))
                {
                    were_valid_elements = true;
                    note_inserted_element(index);
                }
                else if (insert_settings.insert_default_on_invalid_elements_in_complex_types)
                {
                    insertDefaultOfType(tuple.getColumn(index), element_types_for_default[index]);
                    note_inserted_element(index);
                }
                else
                {
                    set_size(old_size);
                    error += fmt::format(" (during reading tuple {} element)", index);
                    return false;
                }
            }

            set_size_after_success(old_size + static_cast<size_t>(were_valid_elements));
            return were_valid_elements;
        }

        if (element.isObject())
        {
            auto object = element.getObject();
            if (name_to_index_map.empty())
            {
                auto it = object.begin();
                for (size_t index = 0; (index != nested.size()) && (it != object.end()); ++index)
                {
                    if (nested[index]->insertResultToColumn(tuple.getColumn(index), (*it++).second, insert_settings, format_settings, error))
                    {
                        were_valid_elements = true;
                        note_inserted_element(index);
                    }
                    else if (insert_settings.insert_default_on_invalid_elements_in_complex_types)
                    {
                        insertDefaultOfType(tuple.getColumn(index), element_types_for_default[index]);
                        note_inserted_element(index);
                    }
                    else
                    {
                        set_size(old_size);
                        error += fmt::format(" (during reading tuple {} element)", index);
                        return false;
                    }
                }
            }
            else
            {
                /// Objects usually list their keys in the order the tuple declares them, so try the
                /// next expected name before hashing the key for `name_to_index_map`.
                size_t expected_index = 0;
                auto matches_expected_name = [&](std::string_view key)
                {
                    if (expected_index >= explicit_names.size())
                        return false;
                    const String & name = explicit_names[expected_index];
                    return memequalSmall(key.data(), key.size(), name.data(), name.size());
                };

                for (const auto & [key, value] : object)
                {
                    size_t index = 0;
                    if (matches_expected_name(key))
                    {
                        index = expected_index;
                    }
                    else
                    {
                        auto it = name_to_index_map.find(key);
                        if (it == name_to_index_map.end())
                            continue;
                        index = it->second;
                    }
                    expected_index = index + 1;

                    if (nested[index]->insertResultToColumn(tuple.getColumn(index), value, insert_settings, format_settings, error))
                    {
                        were_valid_elements = true;
                        note_inserted_element(index);
                    }
                    else if (!insert_settings.insert_default_on_invalid_elements_in_complex_types)
                    {
                        set_size(old_size);
                        error += fmt::format(" (during reading tuple element \"{}\")", key);
                        return false;
                    }
                }
            }

            set_size_after_success(old_size + static_cast<size_t>(were_valid_elements));
            return were_valid_elements;
        }

        error = fmt::format("cannot read Tuple value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
        return false;
    }

private:
    VectorWithMemoryTracking<std::unique_ptr<JSONExtractTreeNode<JSONParser>>> nested;
    VectorWithMemoryTracking<String> explicit_names;
    UnorderedMapWithMemoryTracking<std::string_view, size_t> name_to_index_map;
    DataTypePtr type_for_default;
    DataTypes element_types_for_default;
};

template <typename JSONParser>
class MapNode : public JSONExtractTreeNode<JSONParser>
{
public:
    MapNode(std::unique_ptr<JSONExtractTreeNode<JSONParser>> value_, const DataTypePtr & value_type)
        : value(std::move(value_)), value_type_for_default(getTypeForDefault(value_type))
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        if (element.isNull() && format_settings.null_as_default && insert_settings.null_as_default_in_complex_types)
        {
            column.insertDefault();
            return true;
        }

        if (!element.isObject())
        {
            error = fmt::format("cannot read Map value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto & map_col = assert_cast<ColumnMap &>(column);
        auto & offsets = map_col.getNestedColumn().getOffsets();
        auto & tuple_col = map_col.getNestedData();
        auto & key_col = tuple_col.getColumn(0);
        auto & value_col = tuple_col.getColumn(1);
        size_t old_size = tuple_col.size();

        auto object = element.getObject();
        auto it = object.begin();
        for (; it != object.end(); ++it)
        {
            auto pair = *it;

            /// Insert key
            key_col.insertData(pair.first.data(), pair.first.size());

            /// Insert value
            if (!value->insertResultToColumn(value_col, pair.second, insert_settings, format_settings, error))
            {
                if (insert_settings.insert_default_on_invalid_elements_in_complex_types)
                {
                    insertDefaultOfType(value_col, value_type_for_default);
                }
                else
                {
                    key_col.popBack(key_col.size() - offsets.back());
                    value_col.popBack(value_col.size() - offsets.back());
                    error += fmt::format(" (during reading value of key \"{}\")", pair.first);
                    return false;
                }
            }
        }

        offsets.push_back(old_size + object.size());
        return true;
    }

private:
    std::unique_ptr<JSONExtractTreeNode<JSONParser>> value;
    DataTypePtr value_type_for_default;
};

template <typename JSONParser>
class VariantNode : public JSONExtractTreeNode<JSONParser>
{
public:
    VariantNode(VectorWithMemoryTracking<std::unique_ptr<JSONExtractTreeNode<JSONParser>>> variant_nodes_, VectorWithMemoryTracking<size_t> order_)
        : variant_nodes(std::move(variant_nodes_)), order(std::move(order_))
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        auto & column_variant = assert_cast<ColumnVariant &>(column);

        /// Check if element is NULL.
        if (element.isNull())
        {
            column_variant.insertDefault();
            return true;
        }

        /// First pass: try variants without truncating fractional JSON numbers to integer types
        /// or converting numbers to `Bool`.
        /// This ensures that for `Variant(IntT, FloatT)` the float member claims a fractional
        /// value like `3.14` instead of an integer member silently truncating it to `3`.
        ///
        /// We only do the strict pass when the parent didn't already set the flag — otherwise
        /// the second pass below would do duplicate work with identical semantics.
        if (!insert_settings.no_int_truncation_from_double)
        {
            auto strict_settings = insert_settings;
            strict_settings.no_int_truncation_from_double = true;
            strict_settings.no_number_to_bool_conversion = true;
            /// A child rejected by the strict pass must fail the whole alternative,
            /// not be replaced with a default inside an `Array`, `Tuple`, `Map` or `JSON`.
            strict_settings.insert_default_on_invalid_elements_in_complex_types = false;
            strict_settings.skip_invalid_typed_paths = false;
            for (size_t i : order)
            {
                auto & variant = column_variant.getVariantByGlobalDiscriminator(i);
                if (variant_nodes[i]->insertResultToColumn(variant, element, strict_settings, format_settings, error))
                {
                    column_variant.getLocalDiscriminators().push_back(column_variant.localDiscriminatorByGlobal(static_cast<ColumnVariant::Discriminator>(i)));
                    column_variant.getOffsets().push_back(variant.size() - 1);
                    return true;
                }
            }
        }

        /// Fallback: legacy lenient pass. Reached when the strict pass found no match,
        /// e.g. a `Variant(IntT)` with a fractional JSON number — the integer member
        /// then accepts the value with truncation, preserving backward compatibility.
        for (size_t i : order)
        {
            auto & variant = column_variant.getVariantByGlobalDiscriminator(i);
            if (variant_nodes[i]->insertResultToColumn(variant, element, insert_settings, format_settings, error))
            {
                column_variant.getLocalDiscriminators().push_back(column_variant.localDiscriminatorByGlobal(static_cast<ColumnVariant::Discriminator>(i)));
                column_variant.getOffsets().push_back(variant.size() - 1);
                return true;
            }
        }

        error = fmt::format("cannot read Variant value from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
        return false;
    }

private:
    VectorWithMemoryTracking<std::unique_ptr<JSONExtractTreeNode<JSONParser>>> variant_nodes;
    /// Order in which we should try variants nodes.
    /// For example, String should be always the last one.
    VectorWithMemoryTracking<size_t> order;
};


/// Helper to insert a numeric value directly into a ColumnVariant discriminator/offset slot.
/// Used by DynamicNode and ObjectJSONNode fast paths to avoid full type-inference overhead.
template <typename ColumnType, typename ValueType>
void insertValueIntoDynamicVariant(const ColumnDynamic::VariantInfo & variant_info, ColumnVariant & variant_column, ValueType value, const String & type_name)
{
    auto global_discr = variant_info.variant_name_to_discriminator.at(type_name);
    auto & variant = variant_column.getVariantByGlobalDiscriminator(global_discr);
    assert_cast<ColumnType &>(variant).insertValue(value);
    variant_column.getOffsets().push_back(variant.size() - 1);
    variant_column.getLocalDiscriminators().push_back(variant_column.localDiscriminatorByGlobal(global_discr));
}

/// Helper to insert a string value directly into a ColumnVariant string slot.
void insertStringIntoDynamicVariant(ColumnVariant & variant_column, std::string_view data, UInt8 global_discr)
{
    auto & variant = variant_column.getVariantByGlobalDiscriminator(global_discr);
    assert_cast<ColumnString &>(variant).insertData(data.data(), data.size());
    variant_column.getOffsets().push_back(variant.size() - 1);
    variant_column.getLocalDiscriminators().push_back(variant_column.localDiscriminatorByGlobal(global_discr));
}


template <typename JSONParser>
class DynamicNode : public JSONExtractTreeNode<JSONParser>
{
public:
    explicit DynamicNode(DataTypePtr object_type_ = std::make_shared<DataTypeObject>(DataTypeObject::SchemaFormat::JSON))
        :  object_type(std::move(object_type_))
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const typename JSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        auto & column_dynamic = assert_cast<ColumnDynamic &>(column);

        /// A stored value keeps its type.
        if constexpr (std::is_same_v<JSONParser, ColumnJSONParser>)
        {
            element.insertIntoDynamic(column_dynamic);
            return true;
        }

        /// Check if element is NULL.
        if (element.isNull())
        {
            column_dynamic.insertDefault();
            return true;
        }

        auto & variant_column = column_dynamic.getVariantColumn();
        const auto & variant_info = column_dynamic.getVariantInfo();
        const auto & variant_types = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();

        /// Fast path for simple JSON element types: we know the exact ClickHouse type
        /// without running full type inference, so try to insert directly into the
        /// corresponding variant. If the variant can't be added (max types reached),
        /// fall through to the generic path which handles shared variant insertion.
        switch (element.type())
        {
            case ElementType::BOOL:
            {
                if (variant_info.variant_name_to_discriminator.contains("Bool")
                    || column_dynamic.addNewVariant(getDataTypesCache().getType("Bool"), "Bool"))
                {
                    insertValueIntoDynamicVariant<ColumnUInt8, UInt8>(variant_info, variant_column, element.getBool(), "Bool");
                    return true;
                }
                break;
            }
            case ElementType::INT64:
            {
                if (variant_info.variant_name_to_discriminator.contains("Int64")
                    || column_dynamic.addNewVariant(getDataTypesCache().getType("Int64"), "Int64"))
                {
                    insertValueIntoDynamicVariant<ColumnInt64, Int64>(variant_info, variant_column, element.getInt64(), "Int64");
                    return true;
                }
                break;
            }
            case ElementType::UINT64:
            {
                if (variant_info.variant_name_to_discriminator.contains("UInt64")
                    || column_dynamic.addNewVariant(getDataTypesCache().getType("UInt64"), "UInt64"))
                {
                    insertValueIntoDynamicVariant<ColumnUInt64, UInt64>(variant_info, variant_column, element.getUInt64(), "UInt64");
                    return true;
                }
                break;
            }
            case ElementType::DOUBLE:
            {
                if (variant_info.variant_name_to_discriminator.contains("Float64")
                    || column_dynamic.addNewVariant(getDataTypesCache().getType("Float64"), "Float64"))
                {
                    insertValueIntoDynamicVariant<ColumnFloat64, Float64>(variant_info, variant_column, element.getDouble(), "Float64");
                    return true;
                }
                break;
            }
            case ElementType::STRING:
            {
                /// When try_infer_numbers_from_strings is enabled, skip the fast path entirely
                /// and fall through to the generic inference path which handles number inference
                /// from strings (e.g., "123" should be inferred as Int64, not stored as String).
                if (format_settings.json.try_infer_numbers_from_strings)
                    break;

                std::string_view data = element.getString();

                /// Without date/datetime inference, insert as String directly.
                if (!format_settings.try_infer_dates && !format_settings.try_infer_datetimes)
                {
                    if (variant_info.variant_name_to_discriminator.contains("String")
                        || column_dynamic.addNewVariant(getDataTypesCache().getType("String"), "String"))
                    {
                        insertStringIntoDynamicVariant(variant_column, data, variant_info.variant_name_to_discriminator.at("String"));
                        return true;
                    }
                    break;
                }

                /// Reusing an existing temporal or String variant is only valid when existing variants may be
                /// tried first. When that is disabled (e.g. heterogeneous array elements in shared data),
                /// each element must be inferred independently, so fall through to inference below.
                if (insert_settings.try_existing_variants_in_dynamic_first)
                {
                    /// Try existing Date/DateTime/DateTime64 variants before falling back to String.
                    if (auto it = variant_info.variant_name_to_discriminator.find("Date"); it != variant_info.variant_name_to_discriminator.end())
                    {
                        DayNum date;
                        if (tryInferDateFromString(data, date))
                        {
                            insertValueIntoDynamicVariant<ColumnDate, DayNum>(variant_info, variant_column, date, "Date");
                            return true;
                        }
                    }

                    if (auto it = variant_info.variant_name_to_discriminator.find("DateTime"); it != variant_info.variant_name_to_discriminator.end())
                    {
                        time_t value = 0;
                        if (tryInferDateTimeFromString(data, value, format_settings, timeZoneForSchemaInference(format_settings), utc_time_zone_for_schema_inference))
                        {
                            insertValueIntoDynamicVariant<ColumnDateTime, UInt32>(variant_info, variant_column, static_cast<UInt32>(value), "DateTime");
                            return true;
                        }
                    }

                    if (auto it = variant_info.variant_name_to_discriminator.find("DateTime64(9)"); it != variant_info.variant_name_to_discriminator.end())
                    {
                        DateTime64 value;
                        if (tryInferDateTime64FromString(data, value, format_settings, timeZoneForSchemaInference(format_settings), utc_time_zone_for_schema_inference))
                        {
                            insertValueIntoDynamicVariant<ColumnDateTime64, DateTime64>(variant_info, variant_column, value, "DateTime64(9)");
                            return true;
                        }
                    }

                    if (auto it = variant_info.variant_name_to_discriminator.find("String"); it != variant_info.variant_name_to_discriminator.end())
                    {
                        insertStringIntoDynamicVariant(variant_column, data, it->second);
                        return true;
                    }
                }

                break;
            }
            default:
                break;
        }

        if (insert_settings.try_existing_variants_in_dynamic_first)
        {
            /// Try to insert element into current variants but with no types conversion.
            /// We want to avoid inferring the type on each row, so if we can insert this element into
            /// any existing variant with no types conversion (like Integer -> String, Double -> Integer, etc)
            /// we will do it and won't try to infer the type.
            auto shared_variant_discr = column_dynamic.getSharedVariantDiscriminator();
            auto insert_settings_with_no_type_conversion = insert_settings;
            insert_settings_with_no_type_conversion.allow_type_conversion = false;
            /// A value that does not fit a variant as is gets its own type instead of being changed to fit.
            insert_settings_with_no_type_conversion.insert_default_on_invalid_elements_in_complex_types = false;
            insert_settings_with_no_type_conversion.null_as_default_in_complex_types = false;
            /// A string like `1` is inferred as `String`, so it must not enter an existing Date/DateTime/DateTime64
            /// variant either: accept a string only if inference would infer that type for it on its own.
            insert_settings_with_no_type_conversion.parse_date_time_strings_as_schema_inference = true;

            /// Check if we already have variants order for this Variant type in cache.
            auto variants_order_it = variants_order_cache.find(variant_info.variant_name);
            if (variants_order_it == variants_order_cache.end())
                variants_order_it = variants_order_cache.emplace(variant_info.variant_name, SerializationVariant::getVariantsDeserializeTextOrder(assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants())).first;

            for (size_t i : variants_order_it->second)
            {
                if (i != shared_variant_discr)
                {
                    auto it = json_extract_nodes_cache.find(variant_info.variant_names[i]);
                    if (it == json_extract_nodes_cache.end())
                        it = json_extract_nodes_cache.emplace(variant_info.variant_names[i], buildJSONExtractTree<JSONParser>(variant_types[i], "Dynamic inference")).first;

                    if (it->second->insertResultToColumn(variant_column.getVariantByGlobalDiscriminator(i), element, insert_settings_with_no_type_conversion, format_settings, error))
                    {
                        variant_column.getLocalDiscriminators().push_back(variant_column.localDiscriminatorByGlobal(static_cast<ColumnVariant::Discriminator>(i)));
                        variant_column.getOffsets().push_back(variant_column.getVariantByGlobalDiscriminator(i).size() - 1);
                        return true;
                    }
                }
            }
        }

        /// We couldn't insert element into current variants (or skipped it intentionally),
        /// infer ClickHouse type for this element and add it as a new variant.
        auto inferred_type = elementToDataType(element, format_settings, error);
        if (!inferred_type)
            return false;

        auto element_type = removeNullable(inferred_type);
        if (!checkIfTypeIsComplete(element_type))
        {
            error = fmt::format(
                "Cannot infer the type of JSON element {}, because it contains only nulls. To use String type for elements with incomplete "
                "type, enable setting input_format_json_infer_incomplete_types_as_strings",
                jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto element_type_name = element_type->getName();
        if (column_dynamic.addNewVariant(element_type, element_type_name))
        {
            auto it = json_extract_nodes_cache.find(element_type_name);
            if (it == json_extract_nodes_cache.end())
                it = json_extract_nodes_cache.emplace(element_type_name, buildJSONExtractTree<JSONParser>(element_type, "Dynamic inference")).first;
            auto global_discriminator = variant_info.variant_name_to_discriminator.at(element_type_name);
            auto & variant = variant_column.getVariantByGlobalDiscriminator(global_discriminator);
            if (!it->second->insertResultToColumn(variant, element, insert_settings, format_settings, error))
                return false;
            variant_column.getLocalDiscriminators().push_back(variant_column.localDiscriminatorByGlobal(global_discriminator));
            variant_column.getOffsets().push_back(variant.size() - 1);
            return true;
        }

        /// We couldn't add this variant, insert it into shared variant.
        auto tmp_variant_column = element_type->createColumn();
        auto node = buildJSONExtractTree<JSONParser>(element_type, "Dynamic inference");
        if (!node->insertResultToColumn(*tmp_variant_column, element, insert_settings, format_settings, error))
            return false;

        column_dynamic.insertValueIntoSharedVariant(*tmp_variant_column, element_type, element_type_name, 0);
        return true;
    }

    /// Returns nullptr with the reason in `error` if the element is nested too deep.
    DataTypePtr elementToDataType(const typename JSONParser::Element & element, const FormatSettings & format_settings, String & error) const
    {
        JSONInferenceInfo json_inference_info;
        auto type = elementToDataTypeImpl(element, format_settings, json_inference_info, 1, error);
        if (!type)
            return nullptr;

        transformFinalInferredJSONTypeIfNeeded(type, format_settings, &json_inference_info);
        if (format_settings.schema_inference_make_columns_nullable && type->haveSubtypes())
            type = makeNullableRecursively(type, format_settings);
        return type;
    }

private:
    DataTypePtr elementToDataTypeImpl(const typename JSONParser::Element & element, const FormatSettings & format_settings, JSONInferenceInfo & json_inference_info, size_t depth, String & error) const
    {
        /// Array nesting depth is bounded only by the input and becomes the depth of the inferred
        /// type, so the limit also protects the later unguarded recursions over that type (building
        /// its name, its extract tree, its column, destroying it). checkStackSize is the backstop.
        checkStackSize();
        if (depth > format_settings.json.max_depth)
        {
            error = fmt::format("Maximum JSON depth ({}) exceeded. Consider raising input_format_json_max_depth setting.", format_settings.json.max_depth);
            return nullptr;
        }

        switch (element.type())
        {
            case ElementType::NULL_VALUE:
                return std::make_shared<DataTypeNullable>(std::make_shared<DataTypeNothing>());
            case ElementType::BOOL:
                return DataTypeFactory::instance().get("Bool");
            case ElementType::INT64:
            {
                if (element.getInt64() < 0)
                    return json_inference_info.getNegativeInt64();
                return std::make_shared<DataTypeInt64>();
            }
            case ElementType::UINT64:
                return std::make_shared<DataTypeUInt64>();
            case ElementType::DOUBLE:
                return std::make_shared<DataTypeFloat64>();
            case ElementType::STRING:
            {
                auto data = element.getString();

                if (auto type = tryInferDateOrDateTimeFromString(data, format_settings, timeZoneForSchemaInference(format_settings)))
                    return type;

                if (format_settings.json.try_infer_numbers_from_strings)
                {
                    if (auto type = tryInferJSONNumberFromString(data, format_settings, &json_inference_info))
                        return json_inference_info.getNumberParsedFromString(type);
                }

                return std::make_shared<DataTypeString>();
            }
            case ElementType::ARRAY:
            {
                auto array = element.getArray();
                DataTypes types;
                types.reserve(array.size());
                for (auto value : array)
                {
                    auto value_type = elementToDataTypeImpl(value, format_settings, json_inference_info, depth + 1, error);
                    if (!value_type)
                        return nullptr;
                    types.push_back(std::move(value_type));
                }

                if (types.empty())
                    return std::make_shared<DataTypeArray>(std::make_shared<DataTypeNothing>());

                if (checkIfTypesAreEqual(types))
                    return std::make_shared<DataTypeArray>(types.back());

                /// For JSON if we have not complete types, we should not try to transform them
                /// and return it as a Tuple.
                /// For example, if we have types [Nullable(Float64), Nullable(Nothing), Nullable(Float64)]
                /// it can be Array(Nullable(Float64)) or Tuple(Nullable(Float64), <some_type>, Nullable(Float64)) and
                /// we can't determine which one it is right now. But we will be able to do it later
                /// when we will have the final top level type.
                /// For example, we can have JSON element [[42.42, null, 43.43], [44.44, "Some string", 45.45]] and we should
                /// determine the type for this element as Tuple(Nullable(Float64), Nullable(String), Nullable(Float64)).
                for (const auto & type : types)
                {
                    if (!checkIfTypeIsComplete(type))
                        return std::make_shared<DataTypeTuple>(types);
                }

                auto types_copy = types;
                /// Disable read_numbers_as_strings in json settings to avoid
                /// inferring array with numbers and strings as Array(String) here.
                /// It will be done later if needed in transformFinal*.
                auto format_settings_copy = format_settings;
                format_settings_copy.json.read_numbers_as_strings = false;
                transformInferredJSONTypesIfNeeded(types_copy, format_settings_copy, &json_inference_info);

                if (checkIfTypesAreEqual(types_copy))
                    return std::make_shared<DataTypeArray>(types_copy.back());

                return std::make_shared<DataTypeTuple>(types);
            }
            case ElementType::OBJECT:
                return object_type;
        }
    }

    DataTypePtr object_type;

    /// Time zone references for Date/DateTime inference from strings.
    const DateLUTImpl & time_zone_for_schema_inference = DateLUT::instance();
    const DateLUTImpl & utc_time_zone_for_schema_inference = DateLUT::instance("UTC");

    /// Settings that carry no zone keep the one captured when the node was built.
    const DateLUTImpl & timeZoneForSchemaInference(const FormatSettings & format_settings) const
    {
        return format_settings.session_time_zone ? *format_settings.session_time_zone : time_zone_for_schema_inference;
    }

    /// Avoid building JSONExtractTreeNode for the same data types on each row by using cache.
    mutable UnorderedMapWithMemoryTracking<String, std::unique_ptr<JSONExtractTreeNode<JSONParser>>> json_extract_nodes_cache;
    /// Avoid calling getVariantsDeserializeTextOrder for the same data types on each row by using cache.
    mutable UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<size_t>> variants_order_cache;
};

template <typename JSONParser>
class ObjectJSONNode : public JSONExtractTreeNode<JSONParser>
{
public:
    ObjectJSONNode(
        const DataTypeObject::TypedPathsMap & typed_paths_types_,
        UnorderedMapWithMemoryTracking<String, std::unique_ptr<JSONExtractTreeNode<JSONParser>>> typed_path_nodes_,
        const std::unordered_set<String> & paths_to_skip_, /// STYLE_CHECK_ALLOW_STD_CONTAINERS: `DataTypeObject::getPathsToSkip`.
        const Strings & path_regexps_to_skip_,
        const DataTypePtr & type_of_nested_objects)
        : typed_paths_types(typed_paths_types_)
        , typed_path_nodes(std::move(typed_path_nodes_))
        , paths_to_skip(paths_to_skip_.begin(), paths_to_skip_.end())
        , dynamic_node(std::make_unique<DynamicNode<JSONParser>>(type_of_nested_objects))
    {
        sorted_paths_to_skip.assign(paths_to_skip.begin(), paths_to_skip.end());
        std::sort(sorted_paths_to_skip.begin(), sorted_paths_to_skip.end());
        for (const auto & regexp : path_regexps_to_skip_)
            path_regexps_to_skip.emplace_back(regexp);

        all_typed_paths_have_trivial_defaults = std::all_of(
            typed_paths_types_.begin(), typed_paths_types_.end(),
            [](const auto & pair) { return pair.second->isDefaultInsertTrivial(); });
    }

    bool insertResultToColumn(IColumn & column, const typename JSONParser::Element & element, const JSONExtractInsertSettings & insert_settings, const FormatSettings & format_settings, String & error) const override
    {
        SerializationObject::updateMaxDynamicPathsLimitIfNeeded(column, format_settings);

        if (element.isNull() && format_settings.null_as_default && insert_settings.null_as_default_in_complex_types)
        {
            auto & column_object = assert_cast<ColumnObject &>(column);
            if (all_typed_paths_have_trivial_defaults)
            {
                for (auto * col : column_object.getSortedTypedPathColumns())
                    col->insertDefault();
            }
            else
            {
                for (auto & [typed_path, typed_column] : column_object.getTypedPaths())
                    typed_paths_types.at(typed_path)->insertDefaultInto(*typed_column);
            }
            for (auto & [_, dynamic_column] : column_object.getDynamicPathsPtrs())
                dynamic_column->insertDefault();
            column_object.getSharedDataColumn().insertDefault();
            return true;
        }

        if (!element.isObject())
        {
            error = fmt::format("Cannot read JSON object from JSON element: {}", jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto & column_object = assert_cast<ColumnObject &>(column);
        size_t prev_size = column_object.size();

        /// Paths in shared data should be sorted, so we cannot insert paths there during traverse.
        /// Instead we collect all paths and values that should go to shared data, sort them and insert later.
        /// It's not optimal, but it's a price we pay for faster reading of subcolumns.
        VectorWithMemoryTracking<std::pair<String, typename JSONParser::Element>> paths_and_values_for_shared_data;
        /// One reused buffer accumulates the current path as the traversal descends and pops as it returns.
        String current_path;
        if (!traverseAndInsert(column_object, element, current_path, insert_settings, format_settings, paths_and_values_for_shared_data, prev_size, error, true, 1))
        {
            /// If there was an error, restore previous state.
            SerializationObject::restoreColumnObject(column_object, prev_size);
            return false;
        }

        /// Fill shared data.
        std::sort(paths_and_values_for_shared_data.begin(), paths_and_values_for_shared_data.end(), [](const auto & left, const auto & right){ return left.first < right.first; });

        size_t new_paths_total_size = 0;
        for (const auto & [path, _] : paths_and_values_for_shared_data)
            new_paths_total_size += path.size();

        auto [shared_data_paths, shared_data_values] = column_object.getSharedDataPathsAndValues();
        reserveCharsWithGrowthCap(shared_data_paths->getChars(), shared_data_paths->getChars().size() + new_paths_total_size, format_settings.json_max_string_column_growth_step);
        shared_data_paths->getOffsets().reserve(shared_data_paths->getOffsets().size() + paths_and_values_for_shared_data.size());
        auto & shared_data_values_chars = shared_data_values->getChars();
        auto & shared_data_values_offsets = shared_data_values->getOffsets();
        shared_data_values_offsets.reserve(shared_data_values_offsets.size() + paths_and_values_for_shared_data.size());
        for (size_t i = 0; i != paths_and_values_for_shared_data.size(); ++i)
        {
            const auto & [path, value] = paths_and_values_for_shared_data[i];
            /// Check if we duplicated paths.
            if (i != 0 && path == paths_and_values_for_shared_data[i - 1].first)
            {
                if (!format_settings.json.type_json_skip_duplicated_paths)
                {
                    error = fmt::format("Duplicate path found during parsing JSON object: {}. You can enable setting type_json_skip_duplicated_paths to skip duplicated paths during insert", path);
                    SerializationObject::restoreColumnObject(column_object, prev_size);
                    return false;
                }
            }
            else
            {
                /// Serialize value directly into shared data chars.
                WriteBufferFromVector<ColumnString::Chars> value_buf(shared_data_values_chars, AppendModeTag(), format_settings.json_max_string_column_growth_step);
                bool inserted = insertIntoSharedData(value_buf, value, insert_settings, format_settings, error);
                /// Finalize the buffer before `restoreColumnObject`: finalizing resizes the chars to the
                /// buffer position, so doing it after the restore would bring back the popped values.
                value_buf.finalize();
                if (!inserted)
                {
                    error += fmt::format(" (while reading path {})", path);
                    SerializationObject::restoreColumnObject(column_object, prev_size);
                    return false;
                }
                shared_data_values_offsets.push_back(shared_data_values_chars.size());
                shared_data_paths->insertData(path.data(), path.size());
            }
        }
        column_object.getSharedDataOffsets().push_back(shared_data_paths->size());

        /// Fill remaining typed and dynamic paths.
        if (all_typed_paths_have_trivial_defaults)
        {
            for (auto * col : column_object.getSortedTypedPathColumns())
            {
                if (col->size() == prev_size)
                    col->insertDefault();
            }
        }
        else
        {
            for (auto & [typed_path, typed_column] : column_object.getTypedPaths())
            {
                if (typed_column->size() == prev_size)
                    typed_paths_types.at(typed_path)->insertDefaultInto(*typed_column);
            }
        }

        for (auto & [_, dynamic_column] : column_object.getDynamicPathsPtrs())
        {
            if (dynamic_column->size() == prev_size)
                dynamic_column->insertDefault();
        }

        return true;
    }

private:
    bool traverseAndInsert(
        ColumnObject & column_object,
        const typename JSONParser::Element & element,
        String & current_path,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        VectorWithMemoryTracking<std::pair<String, typename JSONParser::Element>> & paths_and_values_for_shared_data,
        size_t current_size,
        String & error,
        bool is_root,
        size_t depth,
        bool skip_typed_path_check = false) const
    {
        /// Object nesting depth is bounded only by the input; the limit also keeps the memory spent
        /// on paths, which every level appends to, from growing quadratically with the depth.
        /// checkStackSize is the backstop.
        checkStackSize();
        if (depth > format_settings.json.max_depth)
        {
            error = fmt::format("Maximum JSON depth ({}) exceeded. Consider raising input_format_json_max_depth setting.", format_settings.json.max_depth);
            return false;
        }

        if (shouldSkipPath(current_path, insert_settings))
            return true;

        if (element.isObject() && (skip_typed_path_check || !typed_path_nodes.contains(current_path) || (format_settings.json.type_json_allow_duplicated_key_with_literal_and_nested_object && hasTypedPathWithPrefix(current_path + "."))))
        {
            if (format_settings.json.type_json_skip_duplicate_key_detection)
            {
                /// The user guarantees objects have no duplicated keys, so skip the two-pass duplicate
                /// bookkeeping and insert each key directly. A real duplicate still cannot corrupt the column:
                /// two occurrences that resolve to the same path are rejected or skipped by the per-path size
                /// checks (typed and dynamic) and the sorted shared-data scan below, rolling the row back.
                for (auto [key, value] : element.getObject())
                {
                    size_t parent_size = pushChildKey(current_path, key, insert_settings, is_root);
                    bool ok = traverseAndInsert(column_object, value, current_path, insert_settings, format_settings, paths_and_values_for_shared_data, current_size, error, false, depth + 1);
                    current_path.resize(parent_size);
                    if (!ok)
                        return false;
                }
                return true;
            }

            /// First pass: collect the set of distinct element types (LITERAL/OBJECT) per key.
            /// This lets us detect all duplicates upfront so we can:
            ///  - throw errors immediately for invalid duplicates (before any data is inserted),
            ///  - handle both orderings of literal+object duplicates in the main loop
            ///    (e.g. {"a":42,"a":{"b":42}} and {"a":{"b":42},"a":42} are both valid).
            UnorderedMapWithMemoryTracking<std::string_view, KeyTypes> key_element_types;
            for (auto [key, value] : element.getObject())
            {
                auto value_element_type = getJSONElementType(value);
                auto & types = key_element_types[key];

                if (types.acceptedEmpty())
                {
                    /// First occurrence of this key — just record its type.
                    types.accept(value_element_type);
                    continue;
                }

                /// Duplicate key detected. Decide whether to allow or reject.
                if (types.accepted(value_element_type))
                {
                    /// Same-type duplicate (e.g. two literals or two objects for the same key).
                    /// This is never allowed by type_json_allow_duplicated_key_with_literal_and_nested_object
                    /// (which only allows literal+object pairs), so skip or throw.
                    if (format_settings.json.type_json_skip_duplicated_paths)
                        continue;

                    error = fmt::format("Duplicate path found during parsing JSON object: {}. You can enable setting "
                        "type_json_skip_duplicated_paths to skip duplicated paths during insert",
                        buildChildPath(current_path, key, insert_settings, is_root));
                    return false;
                }

                /// Different-type duplicate (one literal, one object for the same key).
                if (format_settings.json.type_json_allow_duplicated_key_with_literal_and_nested_object)
                {
                    /// Setting enabled — record the second type so the main loop processes both.
                    types.accept(value_element_type);
                }
                else
                {
                    /// Setting disabled — this is an error unless we can skip.
                    if (format_settings.json.type_json_skip_duplicated_paths)
                        continue;

                    error = fmt::format(
                        "Duplicate path found during parsing JSON object: {}. You can enable setting "
                        "type_json_skip_duplicated_paths to skip duplicated paths during insert or setting "
                        "type_json_allow_duplicated_key_with_literal_and_nested_object to allow duplicated "
                        "path with literal and nested object",
                        buildChildPath(current_path, key, insert_settings, is_root));
                    return false;
                }
            }

            /// Second pass: process each key-value pair in original order.
            /// All invalid duplicates have already been rejected in the first pass,
            /// so here we only need to skip already-processed (key, type) combinations.
            for (auto [key, value] : element.getObject())
            {
                auto value_element_type = getJSONElementType(value);
                auto & types = key_element_types[key];
                if (!types.emittedEmpty())
                {
                    /// We have seen this key before. Skip if:
                    ///  - we already processed a value with this element type for this key
                    ///    (same-type duplicate allowed by type_json_skip_duplicated_paths), or
                    ///  - the first pass rejected this type for this key (different-type duplicate
                    ///    that was skipped because type_json_allow_duplicated_key_with_literal_and_nested_object
                    ///    is disabled but type_json_skip_duplicated_paths is enabled).
                    if (types.emitted(value_element_type) || !types.accepted(value_element_type))
                        continue;
                    types.emit(value_element_type);
                }
                else
                {
                    types.emit(value_element_type);
                }

                size_t parent_size = pushChildKey(current_path, key, insert_settings, is_root);

                /// When a key has both literal and object values (key_element_types has 2 types),
                /// and the key corresponds to a typed path with a non-nested type (e.g. Int32, String —
                /// not JSON/Map/Tuple that naturally parse objects), the object value should NOT be
                /// inserted into the typed path. Instead, pass skip_typed_path_check=true so the
                /// recursive call enters object traversal and sends the object's children to
                /// dynamic/shared data. The literal value will fill the typed path via normal recursion.
                bool skip_typed = types.acceptedMoreThanOne()
                    && value_element_type == JSONElementType::OBJECT
                    && typed_path_nodes.contains(current_path)
                    && !canParseObjectValue(typed_paths_types.at(current_path));

                bool ok = traverseAndInsert(column_object, value, current_path, insert_settings, format_settings, paths_and_values_for_shared_data, current_size, error, false, depth + 1, skip_typed);
                current_path.resize(parent_size);
                if (!ok)
                    return false;
            }

            return true;
        }

        auto & typed_paths = column_object.getTypedPaths();
        auto & dynamic_paths_ptrs = column_object.getDynamicPathsPtrs();
        /// Check if we have this path in typed paths.
        if (auto typed_it = typed_paths.find(current_path); typed_it != typed_paths.end())
        {
            /// Check if we already had this path.
            if (typed_it->second->size() > current_size)
            {
                if (!format_settings.json.type_json_skip_duplicated_paths)
                {
                    error = fmt::format("Duplicate path found during parsing JSON object: {}. You can enable setting type_json_skip_duplicated_paths to skip duplicated paths during insert or setting type_json_allow_duplicated_key_with_literal_and_nested_object to allow duplicated path with literal and nested object", current_path);
                    return false;
                }
            }
            else if (!typed_path_nodes.at(current_path)->insertResultToColumn(*typed_it->second, element, insert_settings, format_settings, error))
            {
                if (!insert_settings.skip_invalid_typed_paths)
                {
                    error += fmt::format(" (while reading path {})", current_path);
                    return false;
                }
                /// Otherwise skip this field and continue
            }
        }
        /// Don't create new dynamic paths for null and don't insert null values into shared data.
        /// We consider null equivalent to the absence of this path.
        else if (element.isNull())
        {
        }
        /// Don't check for dynamic paths if max_dynamic_paths=0 and add this path and value to shared data.
        else if (column_object.getMaxDynamicPaths() == 0)
        {
            paths_and_values_for_shared_data.emplace_back(current_path, element);
        }
        /// Check if we have this path in dynamic paths.
        else if (auto dynamic_it = dynamic_paths_ptrs.find(current_path); dynamic_it != dynamic_paths_ptrs.end())
        {
            /// Check if we already had this path.
            if (dynamic_it->second->size() > current_size)
            {
                if (!format_settings.json.type_json_skip_duplicated_paths)
                {
                    error = fmt::format("Duplicate path found during parsing JSON object: {}. You can enable setting type_json_skip_duplicated_paths to skip duplicated paths during insert", current_path);
                    return false;
                }
            }
            else if (!insertIntoDynamicPath(*dynamic_it->second, element, insert_settings, format_settings, error))
            {
                error += fmt::format(" (while reading path {})", current_path);
                return false;
            }
        }
        /// Try to add a new dynamic path.
        else if (auto * dynamic_column = column_object.tryToAddNewDynamicPath(current_path))
        {
            if (!insertIntoDynamicPath(*dynamic_column, element, insert_settings, format_settings, error))
            {
                error += fmt::format(" (while reading path {})", current_path);
                return false;
            }
        }
        /// Otherwise this path should go to the shared data.
        else
        {
            paths_and_values_for_shared_data.emplace_back(current_path, element);
        }

        return true;
    }

    /// Append a child key to the running path buffer in place, returning the parent length so the caller can
    /// restore the buffer after recursing. Reusing one buffer avoids allocating a fresh path string per key.
    size_t pushChildKey(String & path, std::string_view key, const JSONExtractInsertSettings & insert_settings, bool is_root) const
    {
        size_t parent_size = path.size();
        if (!is_root)
            path += '.';
        if (insert_settings.escape_dots_in_json_keys)
            path += escapeDotInJSONKey(String(key));
        else
            path += key;
        return parent_size;
    }

    /// Build the full path for a child key within the current object.
    [[nodiscard]] String buildChildPath(const String & current_path, std::string_view key, const JSONExtractInsertSettings & insert_settings, bool is_root) const
    {
        String path = current_path;
        if (!is_root)
            path.append(".");
        if (insert_settings.escape_dots_in_json_keys)
            path += escapeDotInJSONKey(String(key));
        else
            path += key;
        return path;
    }

    [[nodiscard]] bool shouldSkipPath(const String & path, const JSONExtractInsertSettings & insert_settings) const
    {
        if (paths_to_skip.contains(path))
            return true;

        if (!sorted_paths_to_skip.empty())
        {
            auto it = std::lower_bound(sorted_paths_to_skip.begin(), sorted_paths_to_skip.end(), path);
            if (it != sorted_paths_to_skip.begin() && path.starts_with(*std::prev(it) + "."))
                return true;
        }

        for (const auto & regexp : path_regexps_to_skip)
        {
            if (insert_settings.use_partial_match_to_skip_paths_by_regexp)
            {
                if (re2::RE2::PartialMatch(path, regexp))
                    return true;
            }
            else
            {
                if (re2::RE2::FullMatch(path, regexp))
                    return true;
            }
        }

        return false;
    }

    /// The fast-path logic for simple types (Bool, Int64, UInt64, Float64, String)
    /// now lives in DynamicNode::insertResultToColumn, so this just delegates.
    bool insertIntoDynamicPath(ColumnDynamic & column_dynamic, const typename JSONParser::Element & element, const JSONExtractInsertSettings & insert_settings, const FormatSettings & format_settings, String & error) const
    {
        return dynamic_node->insertResultToColumn(column_dynamic, element, insert_settings, format_settings, error);
    }

    bool insertIntoSharedData(WriteBuffer & buf, const typename JSONParser::Element & element, const JSONExtractInsertSettings & insert_settings, const FormatSettings & format_settings, String & error) const
    {
        if constexpr (std::is_same_v<JSONParser, ColumnJSONParser>)
        {
            /// A stored value keeps its type, as in a dynamic path.
            if (!shared_data_dynamic_scratch)
                shared_data_dynamic_scratch = ColumnDynamic::create();
            auto & scratch = assert_cast<ColumnDynamic &>(*shared_data_dynamic_scratch);
            element.insertIntoDynamic(scratch);
            getDynamicSerializationForSharedData()->serializeBinary(scratch, scratch.size() - 1, buf, getDefaultFormatSettings());
            scratch.popBack(1);
            return true;
        }

        /// Fast track where we process simple data types explicitly and serialize them into
        /// shared data without inserting value into Dynamic column with subsequent binary serialization.
        /// A string is left to the generic path when numbers are inferred from strings, which inferScalar does not do.
        InferredScalar scalar;
        if (inferScalar(element, format_settings, scalar)
            && !(scalar.kind == ScalarKind::String && format_settings.json.try_infer_numbers_from_strings))
        {
            encodeDataType(getScalarType(scalar.kind), buf);
            writeScalarValue(buf, element, scalar);
            return true;
        }

        if (element.isArray() && trySerializeScalarArrayIntoSharedData(buf, element, format_settings))
            return true;

        /// Non-scalar value. SerializationDynamic::serializeBinary writes encodeDataType(removeNullable(inferred))
        /// followed by that type's binary value, so reproduce those bytes directly instead of routing the value
        /// through a temporary Dynamic column. A per-inferred-type cache reuses the extract node and a scratch
        /// column, avoiding the variant bookkeeping and the column allocation that dominate for large objects.
        auto inferred_type = dynamic_node->elementToDataType(element, format_settings, error);
        if (!inferred_type)
            return false;

        auto value_type = removeNullable(inferred_type);
        if (!checkIfTypeIsComplete(value_type))
        {
            error = fmt::format(
                "Cannot infer the type of JSON element {}, because it contains only nulls. To use String type for elements with "
                "incomplete type, enable setting input_format_json_infer_incomplete_types_as_strings",
                jsonElementToStringForError<JSONParser>(element, format_settings));
            return false;
        }

        auto type_name = value_type->getName();
        auto builder_it = shared_data_value_builders.find(type_name);
        if (builder_it == shared_data_value_builders.end())
        {
            /// Cap the cache so inputs with many distinct types cannot grow it without bound.
            if (shared_data_value_builders.size() >= MAX_SHARED_DATA_VALUE_BUILDERS)
                shared_data_value_builders.clear();

            SharedDataValueBuilder builder;
            builder.node = buildJSONExtractTree<JSONParser>(value_type, "Dynamic inference");
            builder.serialization = getDataTypesCache().getSerialization(type_name, value_type);
            /// A column with dynamic subcolumns keeps the paths and variants it created after popBack, and they would
            /// steer the type inference of later values, so only columns without them are reused.
            if (!value_type->hasDynamicSubcolumns())
                builder.column = value_type->createColumn();
            builder_it = shared_data_value_builders.emplace(type_name, std::move(builder)).first;
        }

        auto & builder = builder_it->second;
        /// Infer a new type for every value and don't reuse existing variants, matching serialization through a
        /// Dynamic column: a nested Dynamic value must not latch onto a variant created for a previous value.
        JSONExtractInsertSettings insert_settings_for_shared_data = insert_settings;
        insert_settings_for_shared_data.try_existing_variants_in_dynamic_first = false;

        MutableColumnPtr fresh_column;
        IColumn & column = builder.column ? *builder.column : *(fresh_column = value_type->createColumn());
        size_t size_before = column.size();
        if (!builder.node->insertResultToColumn(column, element, insert_settings_for_shared_data, format_settings, error))
        {
            /// A failed insert may leave the reused column partially filled, so drop it instead of relying on
            /// popBack to find the right amount to remove.
            if (builder.column)
                builder.column = value_type->createColumn();
            return false;
        }

        encodeDataType(value_type, buf);
        /// Use default format settings for binary serialization. Non-default settings may change
        /// the binary representation of the values and break the future deserialization.
        builder.serialization->serializeBinary(column, size_before, buf, getDefaultFormatSettings());
        if (builder.column)
            builder.column->popBack(builder.column->size() - size_before);
        return true;
    }

    /// Type of a scalar JSON element in shared data.
    enum class ScalarKind : uint8_t
    {
        Bool,
        Int64,
        UInt64,
        Float64,
        String,
        Date,
        DateTime,
        DateTime64,
    };

    /// Kind of a scalar element and, for the date and time kinds, the value parsed from the string.
    struct InferredScalar
    {
        ScalarKind kind = ScalarKind::String;
        DayNum date;
        time_t datetime = 0;
        DateTime64 datetime64 = 0;
    };

    /// Returns false for elements that are not scalars (null, array, object).
    bool inferScalar(const typename JSONParser::Element & element, const FormatSettings & format_settings, InferredScalar & scalar) const
    {
        switch (element.type())
        {
            case ElementType::BOOL:
                scalar.kind = ScalarKind::Bool;
                return true;
            case ElementType::INT64:
                scalar.kind = ScalarKind::Int64;
                return true;
            case ElementType::UINT64:
                scalar.kind = ScalarKind::UInt64;
                return true;
            case ElementType::DOUBLE:
                scalar.kind = ScalarKind::Float64;
                return true;
            case ElementType::STRING:
            {
                std::string_view data = element.getString();
                bool is_datetime64 = false;
                if (format_settings.try_infer_dates && tryInferDateFromString(data, scalar.date))
                    scalar.kind = ScalarKind::Date;
                else if (format_settings.try_infer_datetimes && tryInferDateTimeOrDateTime64FromString(
                             data, format_settings, timeZoneForSchemaInference(format_settings), utc_time_zone_for_schema_inference,
                             is_datetime64, scalar.datetime, scalar.datetime64))
                    scalar.kind = is_datetime64 ? ScalarKind::DateTime64 : ScalarKind::DateTime;
                else
                    scalar.kind = ScalarKind::String;
                return true;
            }
            default:
                return false;
        }
    }

    static DataTypePtr getScalarType(ScalarKind kind)
    {
        static const String names[] = {"Bool", "Int64", "UInt64", "Float64", "String", "Date", "DateTime", "DateTime64(9)"};
        return getDataTypesCache().getType(names[static_cast<size_t>(kind)]);
    }

    void writeScalarValue(WriteBuffer & buf, const typename JSONParser::Element & element, const InferredScalar & scalar) const
    {
        switch (scalar.kind)
        {
            case ScalarKind::Bool:
                writeBinary(element.getBool(), buf);
                return;
            case ScalarKind::Int64:
                writeBinaryLittleEndian(element.getInt64(), buf);
                return;
            case ScalarKind::UInt64:
                writeBinaryLittleEndian(element.getUInt64(), buf);
                return;
            case ScalarKind::Float64:
                writeBinaryLittleEndian(element.getDouble(), buf);
                return;
            case ScalarKind::String:
                writeStringBinary(element.getString(), buf);
                return;
            case ScalarKind::Date:
                writeBinaryLittleEndian(static_cast<UInt16>(scalar.date), buf);
                return;
            case ScalarKind::DateTime:
                writeBinaryLittleEndian(static_cast<UInt32>(scalar.datetime), buf);
                return;
            case ScalarKind::DateTime64:
                writeBinaryLittleEndian(scalar.datetime64, buf);
                return;
        }
    }

    /// Schema inference gives an array of scalars of one kind T the type Array(T), or Array(Nullable(T)) with
    /// schema_inference_make_columns_nullable, so serialize such an array directly. Returns false without writing
    /// anything for other arrays, which go through the generic path.
    bool trySerializeScalarArrayIntoSharedData(WriteBuffer & buf, const typename JSONParser::Element & element, const FormatSettings & format_settings) const
    {
        auto array = element.getArray();
        /// Schema inference counts the array and its elements as two more levels of depth.
        if (array.size() == 0 || format_settings.json.max_depth < 2)
            return false;

        /// The type is written before the values, so all elements are checked first. Values parsed from strings
        /// (all elements have the first element's kind, so it decides) are kept to be written without parsing again.
        VectorWithMemoryTracking<InferredScalar> parsed_scalars;
        InferredScalar scalar;
        bool is_first = true;
        bool is_parsed_from_string = false;
        ScalarKind kind = ScalarKind::String;
        for (auto value : array)
        {
            if (!inferScalar(value, format_settings, scalar) || (!is_first && scalar.kind != kind))
                return false;

            if (is_first)
            {
                kind = scalar.kind;
                is_parsed_from_string = kind == ScalarKind::Date || kind == ScalarKind::DateTime || kind == ScalarKind::DateTime64;
                if (is_parsed_from_string)
                    parsed_scalars.reserve(array.size());
                is_first = false;
            }

            if (is_parsed_from_string)
                parsed_scalars.push_back(scalar);
        }

        /// Schema inference also tries to infer numbers from strings.
        if (kind == ScalarKind::String && format_settings.json.try_infer_numbers_from_strings)
            return false;

        auto element_type = getScalarType(kind);
        bool is_nullable = format_settings.schema_inference_make_columns_nullable;
        encodeDataType(std::make_shared<DataTypeArray>(is_nullable ? makeNullable(element_type) : element_type), buf);
        writeVarUInt(array.size(), buf);
        size_t i = 0;
        for (auto value : array)
        {
            if (is_nullable)
                writeBinary(UInt8(0), buf);
            writeScalarValue(buf, value, is_parsed_from_string ? parsed_scalars[i] : scalar);
            ++i;
        }
        return true;
    }

    [[nodiscard]] bool hasTypedPathWithPrefix(const String & prefix) const
    {
        for (const auto & [path, _] : typed_paths_types)
        {
            if (path.starts_with(prefix))
                return true;
        }

        return false;
    }

    DataTypeObject::TypedPathsMap typed_paths_types;
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<JSONExtractTreeNode<JSONParser>>> typed_path_nodes;
    bool all_typed_paths_have_trivial_defaults = true;
    UnorderedSetWithMemoryTracking<String> paths_to_skip;
    VectorWithMemoryTracking<String> sorted_paths_to_skip;
    ListWithMemoryTracking<re2::RE2> path_regexps_to_skip;
    std::unique_ptr<DynamicNode<JSONParser>> dynamic_node;

    /// Reused per-inferred-type machinery for serializing non-scalar values into shared data.
    struct SharedDataValueBuilder
    {
        std::unique_ptr<JSONExtractTreeNode<JSONParser>> node;
        /// Reused scratch column, nullptr for types with dynamic subcolumns.
        MutableColumnPtr column;
        SerializationPtr serialization;
    };
    mutable UnorderedMapWithMemoryTracking<String, SharedDataValueBuilder> shared_data_value_builders;
    static constexpr size_t MAX_SHARED_DATA_VALUE_BUILDERS = 256;
    /// Of `ColumnJSONParser`: a value is serialized into the shared data through it.
    mutable MutableColumnPtr shared_data_dynamic_scratch;

    const DateLUTImpl & time_zone_for_schema_inference = DateLUT::instance();
    const DateLUTImpl & utc_time_zone_for_schema_inference = DateLUT::instance("UTC");

    /// Settings that carry no zone keep the one captured when the node was built.
    const DateLUTImpl & timeZoneForSchemaInference(const FormatSettings & format_settings) const
    {
        return format_settings.session_time_zone ? *format_settings.session_time_zone : time_zone_for_schema_inference;
    }

    enum class JSONElementType
    {
        LITERAL = 0,
        OBJECT = 1,
    };

    /// Per-key state of the two object traversal passes, one entry per key of the object being
    /// traversed. `accepted` is the set of element types the first pass admitted for the key,
    /// `emitted` the set the second pass has already sent down the recursion. Both sets range over
    /// `JSONElementType`, which has two enumerators, so each is a two-bit mask.
    struct KeyTypes
    {
        static unsigned bit(JSONElementType type) { return 1U << static_cast<unsigned>(type); }

        [[nodiscard]] bool acceptedEmpty() const { return accepted_mask == 0; }
        [[nodiscard]] bool accepted(JSONElementType type) const { return accepted_mask & bit(type); }
        [[nodiscard]] bool acceptedMoreThanOne() const { return std::popcount(accepted_mask) > 1; }
        void accept(JSONElementType type) { accepted_mask |= bit(type); }

        [[nodiscard]] bool emittedEmpty() const { return emitted_mask == 0; }
        [[nodiscard]] bool emitted(JSONElementType type) const { return emitted_mask & bit(type); }
        void emit(JSONElementType type) { emitted_mask |= bit(type); }

    private:
        unsigned accepted_mask = 0;
        unsigned emitted_mask = 0;
    };

    [[nodiscard]] JSONElementType getJSONElementType(const typename JSONParser::Element & element) const
    {
        switch (element.type())
        {
            case ElementType::OBJECT:
                return JSONElementType::OBJECT;
            default:
                return JSONElementType::LITERAL;
        }
    }

    /// Check if the type of a typed path can naturally parse a JSON object value.
    /// Types like JSON, Map, Tuple represent structured data and should receive
    /// the object value when there is a literal+object duplicate key.
    /// Scalar types (Int, String, etc.) should receive the literal value instead.
    [[nodiscard]] bool canParseObjectValue(const DataTypePtr & type) const
    {
        auto id = removeNullable(removeLowCardinality(type))->getTypeId();
        return id == TypeIndex::Object || id == TypeIndex::Map || id == TypeIndex::Tuple;
    }
};

/// The leaf of a scalar type for `ColumnJSONParser`: a value whose stored type is not a type of the elements (see
/// `ColumnJSONParser::Element::getStoredValue`) is converted from the stored value, never from its text.
class StoredValueNode : public JSONExtractTreeNode<ColumnJSONParser>
{
public:
    StoredValueNode(std::unique_ptr<JSONExtractTreeNode<ColumnJSONParser>> nested_, const DataTypePtr & type_)
        : nested(std::move(nested_))
        , type(type_)
        , value_type(removeNullable(removeLowCardinality(type_)))
        , is_low_cardinality(type_->lowCardinality())
        , is_string(isStringOrFixedString(value_type))
        , is_bool(isBool(value_type))
    {
    }

    bool insertResultToColumn(
        IColumn & column,
        const ColumnJSONParser::Element & element,
        const JSONExtractInsertSettings & insert_settings,
        const FormatSettings & format_settings,
        String & error) const override
    {
        const IColumn * stored_column = nullptr;
        size_t stored_row = 0;
        const IDataType * stored_type = nullptr;
        /// A string type is written with the text of the value.
        if (is_string || !element.getStoredValue(stored_column, stored_row, stored_type))
            return nested->insertResultToColumn(column, element, insert_settings, format_settings, error);

        if (stored_type->equals(*value_type))
        {
            if (is_low_cardinality)
                assert_cast<ColumnLowCardinality &>(column).insertFromFullColumn(*stored_column, stored_row);
            else
                column.insertFrom(*stored_column, stored_row);
            return true;
        }

        /// The strict pass of `Variant` gives `Bool` only a bool.
        if (is_bool && insert_settings.no_number_to_bool_conversion)
            return nested->insertResultToColumn(column, element, insert_settings, format_settings, error);

        Field converted = convertStoredValue(*stored_column, stored_row, *stored_type, *value_type, insert_settings.no_int_truncation_from_double);
        if (converted.isNull())
        {
            error = fmt::format("cannot convert a value of type {} to {}", stored_type->getName(), type->getName());
            return false;
        }
        column.insert(converted);
        return true;
    }

private:
    std::unique_ptr<JSONExtractTreeNode<ColumnJSONParser>> nested;
    DataTypePtr type;
    DataTypePtr value_type;
    bool is_low_cardinality;
    bool is_string;
    bool is_bool;
};

/// The types whose nodes dispatch an element to the nodes of other types.
bool isStructuralType(const DataTypePtr & type)
{
    switch (type->getTypeId())
    {
        case TypeIndex::Nullable:
        case TypeIndex::Array:
        case TypeIndex::Tuple:
        case TypeIndex::Map:
        case TypeIndex::Variant:
        case TypeIndex::Dynamic:
        case TypeIndex::Object:
            return true;
        case TypeIndex::LowCardinality:
        {
            /// See the special nodes for `LowCardinality` below: any other dictionary type has a nested node.
            switch (removeNullable(assert_cast<const DataTypeLowCardinality &>(*type).getDictionaryType())->getTypeId())
            {
                case TypeIndex::UInt8:
                case TypeIndex::UInt16:
                case TypeIndex::UInt32:
                case TypeIndex::UInt64:
                case TypeIndex::Int8:
                case TypeIndex::Int16:
                case TypeIndex::Int32:
                case TypeIndex::Int64:
                case TypeIndex::Float32:
                case TypeIndex::Float64:
                case TypeIndex::String:
                case TypeIndex::FixedString:
                case TypeIndex::UUID:
                    return false;
                default:
                    return true;
            }
        }
        default:
            return false;
    }
}

template <typename JSONParser>
std::unique_ptr<JSONExtractTreeNode<JSONParser>> buildJSONExtractTreeNode(const DataTypePtr & type, const char * source_for_exception_message);

}

template <typename JSONParser>
std::unique_ptr<JSONExtractTreeNode<JSONParser>> buildJSONExtractTree(const DataTypePtr & type, const char * source_for_exception_message)
{
    auto node = buildJSONExtractTreeNode<JSONParser>(type, source_for_exception_message);
    if constexpr (std::is_same_v<JSONParser, ColumnJSONParser>)
    {
        if (!isStructuralType(type))
            return std::make_unique<StoredValueNode>(std::move(node), type);
    }
    return node;
}

namespace
{

template <typename JSONParser>
std::unique_ptr<JSONExtractTreeNode<JSONParser>> buildJSONExtractTreeNode(const DataTypePtr & type, const char * source_for_exception_message)
{
    switch (type->getTypeId())
    {
        case TypeIndex::UInt8:
            return std::make_unique<NumericNode<JSONParser, UInt8>>(isBool(type) || isSimpleAggregateFunctionOfBool(*type));
        case TypeIndex::UInt16:
            return std::make_unique<NumericNode<JSONParser, UInt16>>();
        case TypeIndex::UInt32:
            return std::make_unique<NumericNode<JSONParser, UInt32>>();
        case TypeIndex::UInt64:
            return std::make_unique<NumericNode<JSONParser, UInt64>>();
        case TypeIndex::UInt128:
            return std::make_unique<NumericNode<JSONParser, UInt128>>();
        case TypeIndex::UInt256:
            return std::make_unique<NumericNode<JSONParser, UInt256>>();
        case TypeIndex::UInt512:
            return std::make_unique<NumericNode<JSONParser, UInt512>>();
        case TypeIndex::Int8:
            return std::make_unique<NumericNode<JSONParser, Int8>>();
        case TypeIndex::Int16:
            return std::make_unique<NumericNode<JSONParser, Int16>>();
        case TypeIndex::Int32:
            return std::make_unique<NumericNode<JSONParser, Int32>>();
        case TypeIndex::Int64:
            return std::make_unique<NumericNode<JSONParser, Int64>>();
        case TypeIndex::Int128:
            return std::make_unique<NumericNode<JSONParser, Int128>>();
        case TypeIndex::Int256:
            return std::make_unique<NumericNode<JSONParser, Int256>>();
        case TypeIndex::Int512:
            return std::make_unique<NumericNode<JSONParser, Int512>>();
        case TypeIndex::Float32:
            return std::make_unique<NumericNode<JSONParser, Float32>>();
        case TypeIndex::Float64:
            return std::make_unique<NumericNode<JSONParser, Float64>>();
        case TypeIndex::String:
            return std::make_unique<StringNode<JSONParser>>();
        case TypeIndex::FixedString:
            return std::make_unique<FixedStringNode<JSONParser>>(assert_cast<const DataTypeFixedString &>(*type).getN());
        case TypeIndex::UUID:
            return std::make_unique<UUIDNode<JSONParser>>();
        case TypeIndex::IPv4:
            return std::make_unique<IPv4Node<JSONParser>>();
        case TypeIndex::IPv6:
            return std::make_unique<IPv6Node<JSONParser>>();
        case TypeIndex::Date:;
            return std::make_unique<DateNode<JSONParser, DayNum, UInt16>>();
        case TypeIndex::Date32:
            return std::make_unique<DateNode<JSONParser, ExtendedDayNum, Int32>>();
        case TypeIndex::DateTime:
            return std::make_unique<DateTimeNode<JSONParser>>(assert_cast<const DataTypeDateTime &>(*type));
        case TypeIndex::DateTime64:
            return std::make_unique<DateTime64Node<JSONParser>>(assert_cast<const DataTypeDateTime64 &>(*type));
        case TypeIndex::Time:
            return std::make_unique<TimeNode<JSONParser>>(assert_cast<const DataTypeTime &>(*type));
        case TypeIndex::Time64:
            return std::make_unique<Time64Node<JSONParser>>(assert_cast<const DataTypeTime64 &>(*type));
        case TypeIndex::Decimal32:
            return std::make_unique<DecimalNode<JSONParser, Decimal32>>(type);
        case TypeIndex::Decimal64:
            return std::make_unique<DecimalNode<JSONParser, Decimal64>>(type);
        case TypeIndex::Decimal128:
            return std::make_unique<DecimalNode<JSONParser, Decimal128>>(type);
        case TypeIndex::Decimal256:
            return std::make_unique<DecimalNode<JSONParser, Decimal256>>(type);
        case TypeIndex::Decimal512:
            return std::make_unique<DecimalNode<JSONParser, Decimal512>>(type);
        case TypeIndex::Enum8:
        {
            const auto & enum_type = assert_cast<const DataTypeEnum8 &>(*type);
            return std::make_unique<EnumNode<JSONParser, Int8>>(enum_type.getValues(), enum_type.getDefaultValue());
        }
        case TypeIndex::Enum16:
        {
            const auto & enum_type = assert_cast<const DataTypeEnum16 &>(*type);
            return std::make_unique<EnumNode<JSONParser, Int16>>(enum_type.getValues(), enum_type.getDefaultValue());
        }
        case TypeIndex::LowCardinality:
        {
            /// To optimize inserting into LowCardinality we have special nodes for LowCardinality of numeric and string types.
            const auto & lc_type = assert_cast<const DataTypeLowCardinality &>(*type);
            auto dictionary_type = removeNullable(lc_type.getDictionaryType());
            bool is_nullable = lc_type.isLowCardinalityNullable();

            switch (dictionary_type->getTypeId())
            {
                case TypeIndex::UInt8:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, UInt8>>(
                        is_nullable, isBool(dictionary_type) || isSimpleAggregateFunctionOfBool(*dictionary_type));
                case TypeIndex::UInt16:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, UInt16>>(is_nullable);
                case TypeIndex::UInt32:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, UInt32>>(is_nullable);
                case TypeIndex::UInt64:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, UInt64>>(is_nullable);
                case TypeIndex::Int8:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, Int8>>(is_nullable);
                case TypeIndex::Int16:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, Int16>>(is_nullable);
                case TypeIndex::Int32:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, Int32>>(is_nullable);
                case TypeIndex::Int64:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, Int64>>(is_nullable);
                case TypeIndex::Float32:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, Float32>>(is_nullable);
                case TypeIndex::Float64:
                    return std::make_unique<LowCardinalityNumericNode<JSONParser, Float64>>(is_nullable);
                case TypeIndex::String:
                    return std::make_unique<LowCardinalityStringNode<JSONParser>>(is_nullable);
                case TypeIndex::FixedString:
                    return std::make_unique<LowCardinalityFixedStringNode<JSONParser>>(is_nullable, assert_cast<const DataTypeFixedString &>(*dictionary_type).getN());
                case TypeIndex::UUID:
                    return std::make_unique<LowCardinalityUUIDNode<JSONParser>>(is_nullable);
                default:
                    return std::make_unique<LowCardinalityNode<JSONParser>>(is_nullable, buildJSONExtractTree<JSONParser>(dictionary_type, source_for_exception_message));
            }
        }
        case TypeIndex::Nullable:
            return std::make_unique<NullableNode<JSONParser>>(buildJSONExtractTree<JSONParser>(assert_cast<const DataTypeNullable &>(*type).getNestedType(), source_for_exception_message));
        case TypeIndex::Array:
        {
            const auto & nested_type = assert_cast<const DataTypeArray &>(*type).getNestedType();
            return std::make_unique<ArrayNode<JSONParser>>(buildJSONExtractTree<JSONParser>(nested_type, source_for_exception_message), nested_type);
        }
        case TypeIndex::Tuple:
        {
            const auto & tuple = assert_cast<const DataTypeTuple &>(*type);
            const auto & tuple_elements = tuple.getElements();
            VectorWithMemoryTracking<std::unique_ptr<JSONExtractTreeNode<JSONParser>>> elements;
            elements.reserve(tuple_elements.size());
            for (const auto & tuple_element : tuple_elements)
                elements.emplace_back(buildJSONExtractTree<JSONParser>(tuple_element, source_for_exception_message));
            return std::make_unique<TupleNode<JSONParser>>(std::move(elements), tuple.hasExplicitNames() ? tuple.getElementNames() : Strings{}, type);
        }
        case TypeIndex::Map:
        {
            const auto & map_type = assert_cast<const DataTypeMap &>(*type);
            const auto & key_type = map_type.getKeyType();
            if (!isString(removeLowCardinality(key_type)))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "{} doesn't support the return type schema: {} with key type not String",
                    source_for_exception_message,
                    type->getName());

            const auto & value_type = map_type.getValueType();
            return std::make_unique<MapNode<JSONParser>>(buildJSONExtractTree<JSONParser>(value_type, source_for_exception_message), value_type);
        }
        case TypeIndex::Variant:
        {
            const auto & variant_type = assert_cast<const DataTypeVariant &>(*type);
            const auto & variants = variant_type.getVariants();
            VectorWithMemoryTracking<std::unique_ptr<JSONExtractTreeNode<JSONParser>>> variant_nodes;
            variant_nodes.reserve(variants.size());
            for (const auto & variant : variants)
                variant_nodes.push_back(buildJSONExtractTree<JSONParser>(variant, source_for_exception_message));
            return std::make_unique<VariantNode<JSONParser>>(std::move(variant_nodes), SerializationVariant::getVariantsDeserializeTextOrder(variants));
        }
        case TypeIndex::Dynamic:
            return std::make_unique<DynamicNode<JSONParser>>();
        case TypeIndex::Object:
        {
            const auto & object_type = assert_cast<const DataTypeObject &>(*type);
            const auto & typed_paths = object_type.getTypedPaths();
            UnorderedMapWithMemoryTracking<String, std::unique_ptr<JSONExtractTreeNode<JSONParser>>> typed_path_nodes;
            typed_path_nodes.reserve(typed_paths.size());
            for (const auto & [path, path_type] : typed_paths)
                typed_path_nodes[path] = buildJSONExtractTree<JSONParser>(path_type, source_for_exception_message);

            switch (object_type.getSchemaFormat())
            {
                case DataTypeObject::SchemaFormat::JSON:
                    return std::make_unique<ObjectJSONNode<JSONParser>>(
                        typed_paths,
                        std::move(typed_path_nodes),
                        object_type.getPathsToSkip(),
                        object_type.getPathRegexpsToSkip(),
                        object_type.getTypeOfNestedObjects());
            }
        }
        default:
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "{} doesn't support the return type schema: {}",
                source_for_exception_message,
                type->getName());
    }
}

}

#if USE_SIMDJSON
template bool jsonElementToString<SimdJSONParser>(const SimdJSONParser::Element & element, WriteBuffer & buf, const FormatSettings & format_settings, size_t max_depth);
template std::unique_ptr<JSONExtractTreeNode<SimdJSONParser>> buildJSONExtractTree<SimdJSONParser>(const DataTypePtr & type, const char * source_for_exception_message);
#endif

#if USE_RAPIDJSON
template bool jsonElementToString<RapidJSONParser>(const RapidJSONParser::Element & element, WriteBuffer & buf, const FormatSettings & format_settings, size_t max_depth);
template std::unique_ptr<JSONExtractTreeNode<RapidJSONParser>> buildJSONExtractTree<RapidJSONParser>(const DataTypePtr & type, const char * source_for_exception_message);
template bool tryGetNumericValueFromJSONElement<RapidJSONParser, Float64>(Float64 & value, const RapidJSONParser::Element & element, bool convert_bool_to_number, bool allow_type_conversion, bool no_int_truncation_from_double, bool precise_float_parsing, String & error);
#else
template bool jsonElementToString<DummyJSONParser>(const DummyJSONParser::Element & element, WriteBuffer & buf, const FormatSettings & format_settings, size_t max_depth);
template std::unique_ptr<JSONExtractTreeNode<DummyJSONParser>> buildJSONExtractTree<DummyJSONParser>(const DataTypePtr & type, const char * source_for_exception_message);
template bool tryGetNumericValueFromJSONElement<DummyJSONParser, Float64>(Float64 & value, const DummyJSONParser::Element & element, bool convert_bool_to_number, bool allow_type_conversion, bool no_int_truncation_from_double, bool precise_float_parsing, String & error);
template bool tryGetNumericValueFromJSONElement<DummyJSONParser, Int64>(Int64 & value, const DummyJSONParser::Element & element, bool convert_bool_to_number, bool allow_type_conversion, bool no_int_truncation_from_double, bool precise_float_parsing, String & error);
template bool tryGetNumericValueFromJSONElement<DummyJSONParser, UInt64>(UInt64 & value, const DummyJSONParser::Element & element, bool convert_bool_to_number, bool allow_type_conversion, bool no_int_truncation_from_double, bool precise_float_parsing, String & error);
#endif

template bool jsonElementToString<ColumnJSONParser>(const ColumnJSONParser::Element & element, WriteBuffer & buf, const FormatSettings & format_settings, size_t max_depth);
template std::unique_ptr<JSONExtractTreeNode<ColumnJSONParser>> buildJSONExtractTree<ColumnJSONParser>(const DataTypePtr & type, const char * source_for_exception_message);
template bool tryGetNumericValueFromJSONElement<ColumnJSONParser, Float64>(Float64 & value, const ColumnJSONParser::Element & element, bool convert_bool_to_number, bool allow_type_conversion, bool no_int_truncation_from_double, bool precise_float_parsing, String & error);
template bool tryGetNumericValueFromJSONElement<ColumnJSONParser, Int64>(Int64 & value, const ColumnJSONParser::Element & element, bool convert_bool_to_number, bool allow_type_conversion, bool no_int_truncation_from_double, bool precise_float_parsing, String & error);
template bool tryGetNumericValueFromJSONElement<ColumnJSONParser, UInt64>(UInt64 & value, const ColumnJSONParser::Element & element, bool convert_bool_to_number, bool allow_type_conversion, bool no_int_truncation_from_double, bool precise_float_parsing, String & error);

}
