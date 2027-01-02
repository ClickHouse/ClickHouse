#include <Core/ProtocolDefines.h>
#include <Formats/FormatSettings.h>
#include <Columns/IColumn.h>
#include <Core/AccurateComparison.h>
#include <Core/Field.h>
#include <Core/SettingsFields.h>
#include <Core/SettingsFieldsConversionHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/parseURI.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Common/DateLUTImpl.h>
#include <Common/StringUtils.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/logger_useful.h>

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wimplicit-int-conversion"
#include <cctz/time_zone.h>
#pragma clang diagnostic pop

#include <atomic>
#include <charconv>

#include <cmath>
#include <limits>


namespace DB
{
namespace ErrorCodes
{
    extern const int SIZE_OF_FIXED_STRING_DOESNT_MATCH;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int CANNOT_CONVERT_TYPE;
    extern const int BAD_ARGUMENTS;
}

template <typename T>
SettingFieldNumber<T>::SettingFieldNumber(Type x)
{
    validateFloatingPointSettingValue(x);
    value = x;
};

template <typename T>
SettingFieldNumber<T> & SettingFieldNumber<T>::operator=(Type x)
{
    validateFloatingPointSettingValue(x);
    value = x;
    changed = true;
    return *this;
}

template <typename T>
SettingFieldNumber<T>::SettingFieldNumber(const Field & f) : SettingFieldNumber(fieldToNumberSettingValue<T>(f))
{
}

template <typename T>
SettingFieldNumber<T> & SettingFieldNumber<T>::operator=(const Field & f)
{
    *this = fieldToNumberSettingValue<T>(f);
    return *this;
}

template <typename T>
String SettingFieldNumber<T>::toString() const
{
    /// A query that sets an old `compatibility` value changes hundreds of settings, and every one of them
    /// is formatted whenever the changed settings are dumped (`system.settings`, `system.query_log`).
    /// std::to_chars writes into the stack and the result fits the small-string buffer, so integers cost
    /// no allocation at all, while ::DB::toString allocates a WriteBufferFromOwnString per call.
    if constexpr (std::is_integral_v<T>)
    {
        char buffer[32];
        /// std::to_chars has no bool overload; a setting of that type prints as 1 / 0.
        const auto number = static_cast<std::conditional_t<std::is_same_v<T, bool>, UInt8, T>>(value);
        const auto result = std::to_chars(buffer, buffer + sizeof(buffer), number);
        chassert(result.ec == std::errc());
        return String(buffer, result.ptr);
    }
    else
        return ::DB::toString(value);
}

template <typename T>
void SettingFieldNumber<T>::parseFromString(const String & str)
{
    *this = stringToNumberSettingValue<T>(str);
}

template <typename T>
void SettingFieldNumber<T>::writeBinary(WriteBuffer & out) const
{
    if constexpr (std::is_integral_v<T> && is_unsigned_v<T>)
        writeVarUInt(static_cast<UInt64>(value), out);
    else if constexpr (std::is_integral_v<T> && is_signed_v<T>)
        writeVarInt(static_cast<Int64>(value), out);
    else
    {
        static_assert(std::is_floating_point_v<T>);
        writeStringBinary(::DB::toString(value), out);
    }
}

template <typename T>
void SettingFieldNumber<T>::readBinary(ReadBuffer & in)
{
    if constexpr (std::is_integral_v<T> && is_unsigned_v<T>)
    {
        T x{};
        readVarUInt(x, in);
        *this = x;
    }
    else if constexpr (std::is_integral_v<T> && is_signed_v<T>)
    {
        T x{};
        readVarInt(x, in);
        *this = x;
    }
    else
    {
        static_assert(std::is_floating_point_v<T>);
        String str;
        readStringBinaryGrowing(str, in);
        *this = ::DB::parseFromString<T>(str);
    }
}

template struct SettingFieldNumber<UInt64>;
template struct SettingFieldNumber<Int64>;
template struct SettingFieldNumber<float>;
template struct SettingFieldNumber<bool>;
template struct SettingFieldNumber<Int32>;
template struct SettingFieldNumber<UInt32>;
template struct SettingFieldNumber<double>;

template struct SettingAutoWrapper<SettingFieldNumber<UInt64>>;
template struct SettingAutoWrapper<SettingFieldNumber<Int64>>;
template struct SettingAutoWrapper<SettingFieldNumber<float>>;
template struct SettingAutoWrapper<SettingFieldNumber<UInt32>>;
template struct SettingAutoWrapper<SettingFieldNumber<Int32>>;
template struct SettingAutoWrapper<SettingFieldNumber<double>>;

namespace
{
    UInt64 stringToMaxThreads(const String & str)
    {
        /// Accept both the clean `auto(N)` form and the legacy `'auto(N)'` form (quotes included in the
        /// value). The latter is what older replicas send over the wire; keeping it parseable is what lets
        /// `toString` emit the clean form without breaking mixed-version clusters. Do not remove it.
        if (startsWith(str, "auto") || startsWith(str, "'auto"))
            return 0;
        return parseFromString<UInt64>(str);
    }

    UInt64 fieldToMaxThreads(const Field & f)
    {
        if (f.getType() == Field::Types::String)
            return stringToMaxThreads(f.safeGet<String>());
        return fieldToNumberSettingValue<UInt64>(f);
    }
}

SettingFieldMaxThreads::SettingFieldMaxThreads(const Field & f) : SettingFieldMaxThreads(fieldToMaxThreads(f))
{
}

SettingFieldMaxThreads & SettingFieldMaxThreads::operator=(const Field & f)
{
    *this = fieldToMaxThreads(f);
    return *this;
}

String SettingFieldMaxThreads::toString() const
{
    if (is_auto)
        /// The surrounding quotes are an unfortunate historical artifact: for a long time this returned the
        /// string `'auto(N)'` (quotes included in the value itself), which leaks into `system.settings` and
        /// looks like garbage. We emit the clean `auto(N)` form now. This is safe across versions because
        /// `stringToMaxThreads` accepts both `auto(...)` and the legacy `'auto(...)'` form, so a server
        /// receiving settings from an older replica still parses them, and every released version can parse
        /// the unquoted form we send (see issue #68748 and the history below).
        return "auto(" + ::DB::toString(value) + ")";
    return ::DB::toString(value);
}

void SettingFieldMaxThreads::parseFromString(const String & str)
{
    *this = stringToMaxThreads(str);
}

UInt64 SettingFieldMaxThreads::getAuto()
{
    return getNumberOfCPUCoresToUse();
}

namespace
{
    Int64 float64AsSecondsToTimespan(Float64 d)
    {
        if (d != 0.0 && !std::isnormal(d))
            throw Exception(
                ErrorCodes::CANNOT_PARSE_NUMBER, "A setting's value in seconds must be a normal floating point number or zero. Got {}", d);
        if (d < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A setting's value in seconds cannot be negative. Got {}", d);
        const Float64 microseconds = d * 1000000;
        if (accurate::greaterOp(microseconds, std::numeric_limits<Int64>::max()))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Cannot convert seconds to microseconds: the setting's value in seconds is too big: {}", d);

        return static_cast<Int64>(microseconds);
    }

}

template <>
SettingFieldSeconds::SettingFieldTimespan(const Field & f)
    : SettingFieldTimespan(Poco::Timespan{float64AsSecondsToTimespan(fieldToNumberSettingValue<Float64>(f))})
{
}

template <>
SettingFieldMilliseconds::SettingFieldTimespan(const Field & f) : SettingFieldTimespan(fieldToNumberSettingValue<UInt64>(f))
{
}

template <>
SettingFieldTimespan<SettingFieldTimespanUnit::Second> & SettingFieldSeconds::operator=(const Field & f)
{
    *this = Poco::Timespan{float64AsSecondsToTimespan(fieldToNumberSettingValue<Float64>(f))};
    return *this;
}

template <>
SettingFieldTimespan<SettingFieldTimespanUnit::Millisecond> & SettingFieldMilliseconds::operator=(const Field & f)
{
    *this = fieldToNumberSettingValue<UInt64>(f);
    return *this;
}

template <>
String SettingFieldSeconds::toString() const
{
    return ::DB::toString(static_cast<Float64>(microseconds) / microseconds_per_unit);
}

template <>
String SettingFieldMilliseconds::toString() const
{
    return ::DB::toString(operator UInt64());
}

template <>
SettingFieldSeconds::operator Field() const
{
    return static_cast<Float64>(microseconds) / microseconds_per_unit;
}

template <>
SettingFieldMilliseconds::operator Field() const
{
    return operator UInt64();
}

template <>
void SettingFieldSeconds::parseFromString(const String & str)
{
    Float64 n = parse<Float64>(str.data(), str.size());
    *this = Poco::Timespan{float64AsSecondsToTimespan(n)};
}

template <>
void SettingFieldMilliseconds::parseFromString(const String & str)
{
    *this = stringToNumberSettingValue<UInt64>(str);
}

template <SettingFieldTimespanUnit unit_>
Int64 SettingFieldTimespan<unit_>::microsecondsFromUnits(UInt64 units)
{
    constexpr std::string_view unit_name = unit == SettingFieldTimespanUnit::Millisecond ? "milliseconds" : "seconds";
    if (units > static_cast<UInt64>(std::numeric_limits<Int64>::max() / static_cast<Int64>(microseconds_per_unit)))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Cannot convert {} to microseconds: the setting's value in {} is too big: {}",
            unit_name,
            unit_name,
            units);
    return static_cast<Int64>(units * microseconds_per_unit);
}

template <SettingFieldTimespanUnit unit_>
void SettingFieldTimespan<unit_>::writeBinary(WriteBuffer & out) const
{
    /// Note that this writes an UInt64 (for both seconds and milliseconds units), so the fractional part is lost.
    /// It is only used by `BaseSettings::writeChangedBinary`; settings in queries are passed as strings.
    /// See https://github.com/ClickHouse/ClickHouse/issues/36940 for more details
    auto num_units = operator UInt64();
    writeVarUInt(num_units, out);
}

template <SettingFieldTimespanUnit unit_>
void SettingFieldTimespan<unit_>::readBinary(ReadBuffer & in)
{
    UInt64 num_units = 0;
    readVarUInt(num_units, in);
    *this = num_units;
}

template struct SettingFieldTimespan<SettingFieldTimespanUnit::Second>;
template struct SettingFieldTimespan<SettingFieldTimespanUnit::Millisecond>;


void SettingFieldString::writeBinary(WriteBuffer & out) const
{
    writeStringBinary(value, out);
}

void SettingFieldString::readBinary(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in);
    *this = std::move(str);
}

void SettingFieldSecretString::writeBinary(WriteBuffer & out) const
{
    writeStringBinary(value, out);
}

void SettingFieldSecretString::readBinary(ReadBuffer & in)
{
    String str;
    readStringBinary(str, in);
    *this = str;
}

/// A syntax reads a text with `parseText` and a field with `parseField`, the result of both is checked with `validate`.
struct SettingFieldMapSyntax::MapLiteral
{
    static Map parseText(std::string_view text)
    {
        /// Allow empty string as an empty map
        if (text.empty() || text == "{}")
            return {};

        /// The type and its serialization do not depend on the value, and every query parses the settings
        /// it was sent, so building them per call showed up in profiles.
        static const DataTypeMap type_map(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>());
        static const auto serialization = type_map.getDefaultSerialization();

        auto column = type_map.createColumn();

        ReadBufferFromString buf(text);
        serialization->deserializeTextEscaped(*column, buf, getDefaultFormatSettings());
        return (*column)[0].safeGet<Map>();
    }

    static Map parseField(const Field & field)
    {
        /// Allow to parse Map from string field. For the convenience.
        if (field.getType() == Field::Types::String)
            return parseText(field.safeGet<String>());

        /// `safeGet` throws if the field is not a map.
        return field.safeGet<Map>();
    }

    static Map validate(Map map)
    {
        for (const auto & element : map)
        {
            for (const auto & key_or_value : element.safeGet<Tuple>())
            {
                if (key_or_value.getType() != Field::Types::String)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The keys and the values of a map setting must be strings, got {}", key_or_value.getTypeName());
            }
        }
        return map;
    }
};

struct SettingFieldMapSyntax::MapLiteralOrKeysAsValues
{
    static Map parseText(std::string_view text)
    {
        std::string_view trimmed_text = trimWhitespace(text);
        if (!trimmed_text.starts_with('['))
            return MapLiteral::parseText(text);

        static const DataTypeArray type_array(make_intrusive<DataTypeString>());
        static const auto serialization = type_array.getDefaultSerialization();

        auto column = type_array.createColumn();

        ReadBufferFromString buf(trimmed_text);
        serialization->deserializeWholeText(*column, buf, getDefaultFormatSettings());
        return arrayToMap((*column)[0].safeGet<Array>());
    }

    static Map parseField(const Field & field)
    {
        /// A text is read by `parseText` of this syntax, so it is not passed to `MapLiteral::parseField`.
        if (field.getType() == Field::Types::String)
            return parseText(field.safeGet<String>());

        if (field.getType() == Field::Types::Array)
            return arrayToMap(field.safeGet<Array>());

        return MapLiteral::parseField(field);
    }

    static Map validate(Map map) { return MapLiteral::validate(std::move(map)); }

private:
    static Map arrayToMap(const Array & keys)
    {
        Map map;
        map.reserve(keys.size());
        for (const auto & key : keys)
            map.push_back(Tuple{key, key});
        return map;
    }
};

struct SettingFieldMapSyntax::MapLiteralOrKeyValueList
{
    static Map parseText(std::string_view text)
    {
        std::string_view trimmed_text = trimWhitespace(text);
        if (trimmed_text.empty() || trimmed_text.starts_with('{'))
            return MapLiteral::parseText(trimmed_text);

        Map map;
        for (size_t pos = 0; pos != std::string_view::npos;)
        {
            const size_t comma = trimmed_text.find(',', pos);
            const std::string_view element = trimmed_text.substr(pos, comma - pos);
            pos = (comma == std::string_view::npos) ? comma : (comma + 1);

            /// Quotes and braces are not accepted, so that a map literal without its braces is not read as such a list.
            const size_t colon = element.find(':');
            const std::string_view key = trimWhitespace(element.substr(0, colon));
            const std::string_view value = (colon == std::string_view::npos) ? std::string_view{} : trimWhitespace(element.substr(colon + 1));
            if (key.empty() || value.empty() || value.contains(':') || element.find_first_of("'\"{}") != std::string_view::npos)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Element '{}' must have the form key:value", trimWhitespace(element));

            map.push_back(Tuple{String{key}, String{value}});
        }
        return map;
    }

    static Map parseField(const Field & field)
    {
        /// A text is read by `parseText` of this syntax, so it is not passed to `MapLiteral::parseField`.
        if (field.getType() == Field::Types::String)
            return parseText(field.safeGet<String>());

        return MapLiteral::parseField(field);
    }

    static Map validate(Map map) { return MapLiteral::validate(std::move(map)); }
};

template <typename Syntax>
SettingFieldMapWithSyntax<Syntax>::SettingFieldMapWithSyntax(const Field & f) : value(Syntax::validate(Syntax::parseField(f))) {}

template <typename Syntax>
String SettingFieldMapWithSyntax<Syntax>::toString() const
{
    /// `http_response_headers` is changed and empty on a default server, so this is the common case when
    /// the changed settings of every query are dumped.
    if (value.empty())
        return "{}";

    /// The same text as SerializationMap over a Map(String, String), written directly: going through a
    /// DataTypeMap, its serialization and a temporary column cost more than the formatting itself.
    WriteBufferFromOwnString out;
    writeChar('{', out);
    for (const auto & element : value)
    {
        if (&element != &value.front())
            writeChar(',', out);

        const auto & pair = element.safeGet<Tuple>();
        writeQuotedString(pair.at(0).safeGet<String>(), out);
        writeChar(':', out);
        writeQuotedString(pair.at(1).safeGet<String>(), out);
    }
    writeChar('}', out);
    return out.str();
}


template <typename Syntax>
SettingFieldMapWithSyntax<Syntax> & SettingFieldMapWithSyntax<Syntax>::operator =(const Field & f)
{
    *this = Syntax::validate(Syntax::parseField(f));
    return *this;
}

template <typename Syntax>
void SettingFieldMapWithSyntax<Syntax>::parseFromString(const String & str)
{
    *this = Syntax::validate(Syntax::parseText(str));
}

template <typename Syntax>
void SettingFieldMapWithSyntax<Syntax>::writeBinary(WriteBuffer & out) const
{
    writeStringBinary(toString(), out);
}

template <typename Syntax>
void SettingFieldMapWithSyntax<Syntax>::readBinary(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in);
    parseFromString(str);
}

template struct SettingFieldMapWithSyntax<SettingFieldMapSyntax::MapLiteral>;
template struct SettingFieldMapWithSyntax<SettingFieldMapSyntax::MapLiteralOrKeysAsValues>;
template struct SettingFieldMapWithSyntax<SettingFieldMapSyntax::MapLiteralOrKeyValueList>;

namespace
{
    char stringToChar(const String & str)
    {
        if (str.size() > 1)
            throw Exception(ErrorCodes::SIZE_OF_FIXED_STRING_DOESNT_MATCH, "A setting's value string has to be an exactly one character long");
        if (str.empty())
            return '\0';
        return str[0];
    }

    char fieldToChar(const Field & f)
    {
        return stringToChar(f.safeGet<String>());
    }
}

SettingFieldChar::SettingFieldChar(const Field & f) : SettingFieldChar(fieldToChar(f))
{
}

SettingFieldChar & SettingFieldChar::operator =(const Field & f)
{
    *this = fieldToChar(f);
    return *this;
}

void SettingFieldChar::parseFromString(const String & str)
{
    *this = stringToChar(str);
}

void SettingFieldChar::writeBinary(WriteBuffer & out) const
{
    writeStringBinary(toString(), out);
}

void SettingFieldChar::readBinary(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in);
    *this = stringToChar(str);
}


void SettingFieldURI::writeBinary(WriteBuffer & out) const
{
    writeStringBinary(value.toString(), out);
}

void SettingFieldURI::readBinary(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in);
    *this = parseURI(str);
}

Poco::URI SettingFieldURI::parseURI(const String & str)
{
    return DB::parseURI(str);
}


static bool isTriBoolKeyword(const Field & f, std::string_view keyword)
{
    return f.getType() == Field::Types::String && f.safeGet<String>() == keyword;
}

template <typename Keyword>
SettingFieldTriBool<Keyword>::SettingFieldTriBool(const Field & f) : is_keyword(isTriBoolKeyword(f, keyword))
{
    if (!is_keyword)
        base = SettingFieldBool(f);
}

template <typename Keyword>
SettingFieldTriBool<Keyword> & SettingFieldTriBool<Keyword>::operator=(const Field & f)
{
    changed = true;
    is_keyword = isTriBoolKeyword(f, keyword);
    if (!is_keyword)
        base = f;
    return *this;
}

template <typename Keyword>
SettingFieldTriBool<Keyword>::operator Field() const
{
    return is_keyword ? Field(String(keyword)) : Field(base);
}

template <typename Keyword>
String SettingFieldTriBool<Keyword>::toString() const
{
    return is_keyword ? String(keyword) : base.toString();
}

template <typename Keyword>
void SettingFieldTriBool<Keyword>::parseFromString(const String & str)
{
    changed = true;
    is_keyword = (str == keyword);
    if (!is_keyword)
        base.parseFromString(str);
}

template struct SettingFieldTriBool<SettingFieldKeywordForce>;

void SettingFieldEnumHelpers::writeBinary(std::string_view str, WriteBuffer & out)
{
    writeStringBinary(str, out);
}

String SettingFieldEnumHelpers::readBinary(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in);
    return str;
}

void SettingFieldTimezone::writeBinary(WriteBuffer & out) const
{
    writeStringBinary(value, out);
}

void SettingFieldTimezone::readBinary(ReadBuffer & in)
{
    String str;
    readStringBinaryGrowing(str, in);
    *this = str;
}

namespace
{
    std::atomic<UInt64> timezone_value_version{0};
}

SettingFieldTimezone & SettingFieldTimezone::operator=(const SettingFieldTimezone & other)
{
    if (this == &other)
        return *this;
    assignValue(other.value);
    changed = other.changed;
    return *this;
}

void SettingFieldTimezone::assignValue(std::string_view new_value)
{
    if (value == new_value)
        return;
    value = new_value;
    timezone_value_version.fetch_add(1, std::memory_order_relaxed);
}

UInt64 SettingFieldTimezone::getValueVersion()
{
    return timezone_value_version.load(std::memory_order_relaxed);
}

String SettingFieldTimezone::validatedTimezone(std::string_view tz_str)
{
    if (tz_str.empty())
        return {};

    /// The name can be an alias - an abbreviation or an offset - and `cctz` knows only canonical names.
    String canonical_name = DateLUTImpl::normalizeTimeZoneName(tz_str);
    cctz::time_zone validated_tz;
    if (canonical_name.empty() || !cctz::load_time_zone(canonical_name, &validated_tz))
        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Invalid time zone: {}", tz_str);
    return canonical_name;
}

String SettingFieldCustom::toString(bool show_secrets) const
{
    CustomType custom;
    if (!show_secrets && value.tryGet<CustomType>(custom) && custom.isSecret())
        return custom.toString(/* show_secrets */ false);

    return value.dump();
}

void SettingFieldCustom::parseFromString(const String & str)
{
    *this = Field::restoreFromDump(str);
}

SettingFieldNonZeroUInt64::SettingFieldNonZeroUInt64(UInt64 x) : SettingFieldUInt64(x)
{
    checkValueNonZero();
}

SettingFieldNonZeroUInt64::SettingFieldNonZeroUInt64(const DB::Field & f) : SettingFieldUInt64(f)
{
    checkValueNonZero();
}

SettingFieldNonZeroUInt64 & SettingFieldNonZeroUInt64::operator=(UInt64 x)
{
    SettingFieldUInt64::operator=(x);
    checkValueNonZero();
    return *this;
}

SettingFieldNonZeroUInt64 & SettingFieldNonZeroUInt64::operator=(const DB::Field & f)
{
    SettingFieldUInt64::operator=(f);
    checkValueNonZero();
    return *this;
}

void SettingFieldNonZeroUInt64::parseFromString(const String & str)
{
    SettingFieldUInt64::parseFromString(str);
    checkValueNonZero();
}

void SettingFieldNonZeroUInt64::readBinary(ReadBuffer & in)
{
    SettingFieldUInt64::readBinary(in);
    checkValueNonZero();
}

void SettingFieldNonZeroUInt64::checkValueNonZero() const
{
    if (value == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A setting's value has to be greater than 0");
}

SettingFieldNonZeroUInt32::SettingFieldNonZeroUInt32(UInt32 x) : SettingFieldUInt32(x)
{
    checkValueNonZero();
}

SettingFieldNonZeroUInt32::SettingFieldNonZeroUInt32(const DB::Field & f) : SettingFieldUInt32(static_cast<UInt32>(0))
{
    *this = f;
    changed = false;
}

SettingFieldNonZeroUInt32 & SettingFieldNonZeroUInt32::operator=(UInt32 x)
{
    SettingFieldUInt32::operator=(x);
    checkValueNonZero();
    return *this;
}

SettingFieldNonZeroUInt32 & SettingFieldNonZeroUInt32::operator=(const DB::Field & f)
{
    if (f.getType() == Field::Types::String)
    {
        parseFromString(f.safeGet<String>());
    }
    else
    {
        SettingFieldUInt32::operator=(f);
        checkValueNonZero();
    }

    return *this;
}

void SettingFieldNonZeroUInt32::parseFromString(const String & str)
{
    const UInt64 wide_value = parseWithSizeSuffix<UInt64>(str);
    if (wide_value > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "A setting's value {} is out of range of UInt32 type", wide_value);
    *this = static_cast<UInt32>(wide_value);
}

void SettingFieldNonZeroUInt32::readBinary(ReadBuffer & in)
{
    UInt64 wide_value = 0;
    readVarUInt(wide_value, in);
    if (wide_value > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::CANNOT_CONVERT_TYPE, "A setting's value {} is out of range of UInt32 type", wide_value);
    *this = static_cast<UInt32>(wide_value);
}

void SettingFieldNonZeroUInt32::checkValueNonZero() const
{
    if (value == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A setting's value has to be greater than 0");
}

SettingFieldUInt64ZeroOrAtLeastTwo::SettingFieldUInt64ZeroOrAtLeastTwo(UInt64 x) : SettingFieldUInt64(x)
{
    checkValue();
}

SettingFieldUInt64ZeroOrAtLeastTwo::SettingFieldUInt64ZeroOrAtLeastTwo(const DB::Field & f) : SettingFieldUInt64(f)
{
    checkValue();
}

SettingFieldUInt64ZeroOrAtLeastTwo & SettingFieldUInt64ZeroOrAtLeastTwo::operator=(UInt64 x)
{
    SettingFieldUInt64::operator=(x);
    checkValue();
    return *this;
}

SettingFieldUInt64ZeroOrAtLeastTwo & SettingFieldUInt64ZeroOrAtLeastTwo::operator=(const DB::Field & f)
{
    SettingFieldUInt64::operator=(f);
    checkValue();
    return *this;
}

void SettingFieldUInt64ZeroOrAtLeastTwo::parseFromString(const String & str)
{
    SettingFieldUInt64::parseFromString(str);
    checkValue();
}

void SettingFieldUInt64ZeroOrAtLeastTwo::readBinary(ReadBuffer & in)
{
    SettingFieldUInt64::readBinary(in);
    checkValue();
}

void SettingFieldUInt64ZeroOrAtLeastTwo::checkValue() const
{
    if (value == 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A setting's value has to be 0 or at least 2");
}

}
