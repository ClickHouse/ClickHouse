#include <Core/PostgreSQL/insertPostgreSQLValue.h>

#if USE_LIBPQXX
#include <Core/PostgreSQL/bytea.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnDecimal.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/convertFieldToType.h>
#include <Formats/ParseError.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Common/assert_cast.h>
#include <cctz/civil_time.h>
#include <pqxx/pqxx>
#include <algorithm>
#include <limits>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int DECIMAL_OVERFLOW;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

int parseTimestampDigits(std::string_view digits)
{
    int value = 0;
    for (char digit : digits)
    {
        if (!isNumericASCII(digit))
            return -1;
        value = value * 10 + (digit - '0');
    }
    return value;
}

/// Recognize the ISO output of PostgreSQL `timestamptz`. Other input, including text columns
/// mapped to ClickHouse date/time types, continues to use the existing readers.
std::optional<DateTime64> parsePostgreSQLTimestampWithOffset(std::string_view value, UInt32 scale)
{
    const bool bc = value.ends_with(" BC");
    if (bc)
        value.remove_suffix(3);

    constexpr size_t suffix_length = 15; // -MM-DD hh:mm:ss
    const size_t year_length = value.find('-');
    if (year_length < 4 || year_length > 6 || value.size() < year_length + suffix_length + 3)
        return std::nullopt;
    const auto date_time = value.substr(year_length, suffix_length);
    if (date_time[3] != '-' || date_time[6] != ' ' || date_time[9] != ':' || date_time[12] != ':')
        return std::nullopt;

    const size_t timestamp_length = year_length + suffix_length;
    const auto offset_pos = value.find_first_of("+-", timestamp_length);
    if (offset_pos == std::string_view::npos)
        return std::nullopt;
    const auto offset = value.substr(offset_pos + 1);
    if (offset.size() != 2 && offset.size() != 5 && offset.size() != 8)
        return std::nullopt;
    if ((offset.size() >= 5 && offset[2] != ':') || (offset.size() == 8 && offset[5] != ':'))
        return std::nullopt;

    const int offset_hour = parseTimestampDigits(offset.substr(0, 2));
    const int offset_minute = offset.size() >= 5 ? parseTimestampDigits(offset.substr(3, 2)) : 0;
    const int offset_second = offset.size() == 8 ? parseTimestampDigits(offset.substr(6, 2)) : 0;
    if (offset_hour < 0 || offset_hour > 23 || offset_minute < 0 || offset_minute > 59 || offset_second < 0 || offset_second > 59)
        return std::nullopt;

    Int64 offset_seconds = offset_hour * 3600 + offset_minute * 60 + offset_second;
    if (value[offset_pos] == '-')
        offset_seconds = -offset_seconds;

    const int year = parseTimestampDigits(value.substr(0, year_length));
    const int month = parseTimestampDigits(date_time.substr(1, 2));
    const int day = parseTimestampDigits(date_time.substr(4, 2));
    const int hour = parseTimestampDigits(date_time.substr(7, 2));
    const int minute = parseTimestampDigits(date_time.substr(10, 2));
    const int second = parseTimestampDigits(date_time.substr(13, 2));
    if (year <= 0 || month < 1 || month > 12 || day < 1 || day > 31
        || hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59)
        return std::nullopt;

    const cctz::civil_second timestamp(bc ? 1 - year : year, month, day, hour, minute, second);
    if (timestamp.month() != month || timestamp.day() != day)
        return std::nullopt;

    auto fraction = value.substr(timestamp_length, offset_pos - timestamp_length);
    if (!fraction.empty())
    {
        if (fraction.front() != '.' || fraction.size() == 1)
            return std::nullopt;
        fraction.remove_prefix(1);
        for (char digit : fraction)
            if (!isNumericASCII(digit))
                return std::nullopt;
    }

    Int64 fractional = 0;
    for (size_t pos = 0; pos < scale; ++pos)
        fractional = fractional * 10 + (pos < fraction.size() ? fraction[pos] - '0' : 0);

    /// Combine in a wider type because the whole seconds can overflow before the fraction is added.
    const Int64 whole = timestamp - cctz::civil_second(1970, 1, 1, 0, 0, 0) - offset_seconds;
    const Int128 ticks = static_cast<Int128>(whole) * DecimalUtils::scaleMultiplier<Int64>(scale) + fractional;
    if (ticks < std::numeric_limits<Int64>::min() || ticks > std::numeric_limits<Int64>::max())
        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "PostgreSQL timestamp is out of range for DateTime64({})", scale);
    return DateTime64(static_cast<Int64>(ticks));
}

UInt32 parsePostgreSQLDateTime(std::string_view value, const DataTypeDateTime & type)
{
    if (const auto time = parsePostgreSQLTimestampWithOffset(value, 0))
        return static_cast<UInt32>(std::clamp<Int64>(time->value, 0, std::numeric_limits<UInt32>::max()));

    ReadBufferFromString in(value);
    time_t time = 0;
    readDateTimeText(time, in, type.getTimeZone());
    return static_cast<UInt32>(std::max<time_t>(time, 0));
}

DateTime64 parsePostgreSQLDateTime64(std::string_view value, const DataTypeDateTime64 & type)
{
    if (const auto time = parsePostgreSQLTimestampWithOffset(value, type.getScale()))
        return *time;

    ReadBufferFromString in(value);
    DateTime64 time = 0;
    readDateTime64Text(time, type.getScale(), in, type.getTimeZone());
    return time;
}

}

void insertDefaultPostgreSQLValue(IColumn & column, const IColumn & sample_column)
{
    column.insertFrom(sample_column, 0);
}


void insertPostgreSQLValue(
        IColumn & column, std::string_view value,
        ExternalResultDescription::ValueType type, DataTypePtr data_type,
        const UnorderedMapWithMemoryTracking<size_t, PostgreSQLArrayInfo> & array_info, size_t idx)
try
{
    switch (type)
    {

        case ExternalResultDescription::ValueType::vtUInt8:
        {
            if (value == "t")
                assert_cast<ColumnUInt8 &>(column).insertValue(1);
            else if (value == "f")
                assert_cast<ColumnUInt8 &>(column).insertValue(0);
            else
                assert_cast<ColumnUInt8 &>(column).insertValue(static_cast<UInt8>(pqxx::from_string<uint16_t>(value)));
            break;
        }
        case ExternalResultDescription::ValueType::vtUInt16:
            assert_cast<ColumnUInt16 &>(column).insertValue(pqxx::from_string<uint16_t>(value));
            break;
        case ExternalResultDescription::ValueType::vtUInt32:
            assert_cast<ColumnUInt32 &>(column).insertValue(pqxx::from_string<uint32_t>(value));
            break;
        case ExternalResultDescription::ValueType::vtUInt64:
            assert_cast<ColumnUInt64 &>(column).insertValue(pqxx::from_string<uint64_t>(value));
            break;
        case ExternalResultDescription::ValueType::vtInt8:
            assert_cast<ColumnInt8 &>(column).insertValue(static_cast<Int8>(pqxx::from_string<int16_t>(value)));
            break;
        case ExternalResultDescription::ValueType::vtInt16:
            assert_cast<ColumnInt16 &>(column).insertValue(pqxx::from_string<int16_t>(value));
            break;
        case ExternalResultDescription::ValueType::vtInt32:
            assert_cast<ColumnInt32 &>(column).insertValue(pqxx::from_string<int32_t>(value));
            break;
        case ExternalResultDescription::ValueType::vtInt64:
            assert_cast<ColumnInt64 &>(column).insertValue(pqxx::from_string<int64_t>(value));
            break;
        case ExternalResultDescription::ValueType::vtInt256:
        {
            /// Used for PostgreSQL `numeric` with precision wider than Decimal256 can hold.
            Int256 v = parse<Int256>(value.data(), value.size());
            /// Wide-integer text parsing does not detect overflow, so verify by round-tripping
            /// the parsed value back to text to avoid silently storing a wrapped-around value.
            if (toString(v) != value)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Value '{}' is out of range of Int256", String(value));
            assert_cast<ColumnInt256 &>(column).insertValue(v);
            break;
        }
        case ExternalResultDescription::ValueType::vtFloat32:
            assert_cast<ColumnFloat32 &>(column).insertValue(pqxx::from_string<float>(value));
            break;
        case ExternalResultDescription::ValueType::vtFloat64:
            assert_cast<ColumnFloat64 &>(column).insertValue(pqxx::from_string<double>(value));
            break;
        case ExternalResultDescription::ValueType::vtEnum8:
            assert_cast<ColumnInt8 &>(column).insertValue(assert_cast<const DataTypeEnum8 &>(*data_type).getValue(value));
            break;
        case ExternalResultDescription::ValueType::vtEnum16:
            assert_cast<ColumnInt16 &>(column).insertValue(assert_cast<const DataTypeEnum16 &>(*data_type).getValue(value));
            break;
        case ExternalResultDescription::ValueType::vtFixedString:
            assert_cast<ColumnFixedString &>(column).insertData(value.data(), value.size());
            break;
        case ExternalResultDescription::ValueType::vtString:
            assert_cast<ColumnString &>(column).insertData(value.data(), value.size());
            break;
        case ExternalResultDescription::ValueType::vtUUID:
            assert_cast<ColumnUUID &>(column).insertValue(parse<UUID>(value.data(), value.size()));
            break;
        case ExternalResultDescription::ValueType::vtDate:
            assert_cast<ColumnUInt16 &>(column).insertValue(UInt16{LocalDate{std::string(value)}.getDayNum()});
            break;
        case ExternalResultDescription::ValueType::vtDate32:
            assert_cast<ColumnInt32 &>(column).insertValue(Int32{LocalDate{std::string(value)}.getExtenedDayNum()});
            break;
        case ExternalResultDescription::ValueType::vtDateTime:
        {
            const auto & datetime_type = assert_cast<const DataTypeDateTime &>(*data_type);
            assert_cast<ColumnUInt32 &>(column).insertValue(parsePostgreSQLDateTime(value, datetime_type));
            break;
        }
        case ExternalResultDescription::ValueType::vtDateTime64:
        {
            const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*data_type);
            assert_cast<DataTypeDateTime64::ColumnType &>(column).insertValue(parsePostgreSQLDateTime64(value, datetime64_type));
            break;
        }
        case ExternalResultDescription::ValueType::vtDecimal32: [[fallthrough]];
        case ExternalResultDescription::ValueType::vtDecimal64: [[fallthrough]];
        case ExternalResultDescription::ValueType::vtDecimal128: [[fallthrough]];
        case ExternalResultDescription::ValueType::vtDecimal256: [[fallthrough]];
        case ExternalResultDescription::ValueType::vtDecimal512:
        {
            ReadBufferFromString istr(value);
            data_type->getDefaultSerialization()->deserializeWholeText(column, istr, getDefaultFormatSettings());
            break;
        }
        case ExternalResultDescription::ValueType::vtArray:
        {
            pqxx::array_parser parser{value};
            std::pair<pqxx::array_parser::juncture, std::string> parsed = parser.get_next();

            size_t dimension = 0;
            size_t max_dimension = 0;
            size_t expected_dimensions = array_info.at(idx).num_dimensions;
            const auto parse_value = array_info.at(idx).pqxx_parser;
            VectorWithMemoryTracking<Row> dimensions(expected_dimensions + 1);

            while (parsed.first != pqxx::array_parser::juncture::done)
            {
                if (parsed.first == pqxx::array_parser::juncture::row_start)
                {
                    ++dimension;
                    if (dimension > expected_dimensions)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Got more dimensions than expected");
                }

                if (parsed.first == pqxx::array_parser::juncture::string_value)
                    dimensions[dimension].emplace_back(parse_value(parsed.second));

                else if (parsed.first == pqxx::array_parser::juncture::null_value)
                    dimensions[dimension].emplace_back(array_info.at(idx).default_value);

                else if (parsed.first == pqxx::array_parser::juncture::row_end)
                {
                    max_dimension = std::max(max_dimension, dimension);

                    if (dimension == 0)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected array closing bracket");

                    --dimension;
                    if (dimension == 0)
                        break;

                    dimensions[dimension].emplace_back(Array(dimensions[dimension + 1].begin(), dimensions[dimension + 1].end()));
                    dimensions[dimension + 1].clear();
                }

                parsed = parser.get_next();
            }

            /// PostgreSQL prints an empty array as `{}` whatever its dimensionality, so an empty value
            /// carries no nesting to count and is a valid empty array for every expected dimension.
            if (max_dimension < expected_dimensions && !dimensions[1].empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Got less dimensions than expected. ({} instead of {})", max_dimension, expected_dimensions);

            assert_cast<ColumnArray &>(column).insert(Array(dimensions[1].begin(), dimensions[1].end()));
            break;
        }
        default:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported value type");
    }
}
catch (const Exception & e)
{
    /// ClickHouse text parsers used above (parse<UUID>, LocalDate, readDateTimeText,
    /// readDateTime64Text, deserializeWholeText for Decimal, ...) throw DB::Exception with a
    /// CANNOT_PARSE_* / DECIMAL / INCORRECT_DATA code when a PostgreSQL text value does not fit
    /// the declared type. Report such a type mismatch as BAD_ARGUMENTS so every declared-type
    /// mismatch surfaces with a single, catchable error code (which the MaterializedPostgreSQL
    /// consumer relies on to log + insert a default and keep replicating). Anything that is not a
    /// parse error (LOGICAL_ERROR, MEMORY_LIMIT_EXCEEDED, ...) is a genuine failure - rethrow it.
    if (e.code() == ErrorCodes::BAD_ARGUMENTS || isParseError(e.code()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot parse PostgreSQL value '{}' as {}: {}", value, data_type->getName(), e.message());
    throw;
}
catch (const std::exception & e)
{
    /// pqxx (pqxx::from_string) and a few helpers (LocalDate::init) throw their own std::exception
    /// hierarchy for a bad text value (e.g. 'name_0' read into a column declared as Int32, or a
    /// malformed Date). Convert it into a DB::Exception so a type mismatch between the declared and
    /// the actual PostgreSQL type is reported as a query error instead of escaping as a foreign
    /// exception and aborting the server.
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Cannot parse PostgreSQL value '{}' as {}: {}", value, data_type->getName(), e.what());
}


void preparePostgreSQLArrayInfo(
        UnorderedMapWithMemoryTracking<size_t, PostgreSQLArrayInfo> & array_info, size_t column_idx, DataTypePtr data_type,
        bool decode_bytea)
{
    const auto * array_type = typeid_cast<const DataTypeArray *>(data_type.get());
    auto nested = array_type->getNestedType();

    size_t count_dimensions = 1;
    while (isArray(nested))
    {
        ++count_dimensions;
        nested = typeid_cast<const DataTypeArray *>(nested.get())->getNestedType();
    }

    Field default_value = nested->getDefault();
    if (nested->isNullable())
        nested = static_cast<const DataTypeNullable *>(nested.get())->getNestedType();

    WhichDataType which(nested);
    std::function<Field(std::string & fields)> parser;

    if (which.isUInt8())
        parser = [](std::string & field) -> Field
        {
            if (field == "t")
                return UInt8(1);
            else if (field == "f")
                return UInt8(0);
            return pqxx::from_string<uint16_t>(field);
        };
    else if (which.isUInt16())
        parser = [](std::string & field) -> Field { return pqxx::from_string<uint16_t>(field); };
    else if (which.isInt8() || which.isInt16())
        parser = [](std::string & field) -> Field { return pqxx::from_string<int16_t>(field); };
    else if (which.isUInt32())
        parser = [](std::string & field) -> Field { return pqxx::from_string<uint32_t>(field); };
    else if (which.isInt32())
        parser = [](std::string & field) -> Field { return pqxx::from_string<int32_t>(field); };
    else if (which.isUInt64())
        parser = [](std::string & field) -> Field { return pqxx::from_string<uint64_t>(field); };
    else if (which.isInt64())
        parser = [](std::string & field) -> Field { return pqxx::from_string<int64_t>(field); };
    else if (which.isInt256())
        parser = [](std::string & field) -> Field
        {
            /// Used for PostgreSQL `numeric` wider than Decimal256 can hold. Wide-integer text
            /// parsing does not detect overflow, so verify by round-tripping the parsed value.
            Int256 v = parse<Int256>(field.data(), field.size());
            if (toString(v) != field)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Value '{}' is out of range of Int256", field);
            return v;
        };
    else if (which.isFloat32())
        parser = [](std::string & field) -> Field { return pqxx::from_string<float>(field); };
    else if (which.isFloat64())
        parser = [](std::string & field) -> Field { return pqxx::from_string<double>(field); };
    else if (which.isUUID())
        parser = [](std::string & field) -> Field { return parse<UUID>(field); };
    else if ((which.isString() || which.isFixedString()) && decode_bytea)
        parser = [](std::string & field) -> Field
        {
            String bytes;
            decodeBytea(field, bytes);
            return bytes;
        };
    else if (which.isString() || which.isFixedString())
        parser = [](std::string & field) -> Field { return field; };
    else if (which.isDate())
        parser = [](std::string & field) -> Field { return UInt16{LocalDate{field}.getDayNum()}; };
    else if (which.isDate32())
        parser = [](std::string & field) -> Field { return Int32{LocalDate{field}.getExtenedDayNum()}; };
    else if (which.isDateTime())
        parser = [nested](std::string & field) -> Field
        {
            return parsePostgreSQLDateTime(field, assert_cast<const DataTypeDateTime &>(*nested));
        };
    else if (which.isDateTime64())
        parser = [nested](std::string & field) -> Field
        {
            return parsePostgreSQLDateTime64(field, assert_cast<const DataTypeDateTime64 &>(*nested));
        };
    else if (which.isDecimal32())
        parser = [nested](std::string & field) -> Field
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal32> *>(nested.get());
            DataTypeDecimal<Decimal32> res(getDecimalPrecision(*type), getDecimalScale(*type));
            return convertFieldToType(field, res);
        };
    else if (which.isDecimal64())
        parser = [nested](std::string & field) -> Field
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal64> *>(nested.get());
            DataTypeDecimal<Decimal64> res(getDecimalPrecision(*type), getDecimalScale(*type));
            return convertFieldToType(field, res);
        };
    else if (which.isDecimal128())
        parser = [nested](std::string & field) -> Field
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal128> *>(nested.get());
            DataTypeDecimal<Decimal128> res(getDecimalPrecision(*type), getDecimalScale(*type));
            return convertFieldToType(field, res);
        };
    else if (which.isDecimal256())
        parser = [nested](std::string & field) -> Field
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal256> *>(nested.get());
            DataTypeDecimal<Decimal256> res(getDecimalPrecision(*type), getDecimalScale(*type));
            return convertFieldToType(field, res);
        };
    else if (which.isDecimal512())
        parser = [nested](std::string & field) -> Field
        {
            const auto & type = typeid_cast<const DataTypeDecimal<Decimal512> *>(nested.get());
            DataTypeDecimal<Decimal512> res(getDecimalPrecision(*type), getDecimalScale(*type));
            return convertFieldToType(field, res);
        };
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Type conversion to {} is not supported", nested->getName());

    array_info[column_idx] = {count_dimensions, default_value, parser};
}
}

#endif
