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
#include <pqxx/pqxx>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_DATETIME;
    extern const int NOT_IMPLEMENTED;
}


void insertDefaultPostgreSQLValue(IColumn & column, const IColumn & sample_column)
{
    column.insertFrom(sample_column, 0);
}


namespace
{

/// A PostgreSQL value arrives as a complete, already isolated string, so nothing may be left unread after
/// parsing it as a date and time. Otherwise a value such as `2024 April 4` is silently truncated to the
/// unix timestamp `2024` with the rest of the string thrown away.
///
/// The tolerated leftovers are the fractional seconds and the UTC offset that PostgreSQL renders for
/// `timestamp` and `timestamp with time zone` (`2025-01-02 03:04:05.6789+00`, also `+03:30` or `-08`).
/// A plain `DateTime` has no place for subsecond precision, so `readDateTimeText` stops in front of the
/// dot and the fraction is dropped here; the offset is not applied either - the value is interpreted in
/// the time zone of the ClickHouse column, as before - but neither may be treated as garbage.
///
/// The offset is matched exactly as PostgreSQL renders it - two-digit hours, then optionally minutes and
/// seconds, each separated by a colon - so that a malformed tail such as `+0:` or `+::30` is rejected
/// rather than waved through as "digits and colons in some order".
///
/// `readDateTime64Text` consumes the fractional seconds itself, so after it only the offset may follow:
/// skipping a fraction there would silently drop the tail of a value such as `1234.5.6`.
void assertPostgreSQLDateTimeFullyParsed(ReadBuffer & in, bool skip_fractional_seconds)
{
    if (skip_fractional_seconds)
        skipDateTimeFractionalSeconds(in);

    if (!in.eof() && (*in.position() == '+' || *in.position() == '-'))
    {
        ++in.position();

        auto read_two_digit_group = [&in]
        {
            UInt8 group_value = 0;
            for (size_t i = 0; i < 2; ++i)
            {
                if (in.eof() || !isNumericASCII(*in.position()))
                    throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Cannot parse the time zone offset of a date and time value");
                group_value = static_cast<UInt8>(group_value * 10 + (*in.position() - '0'));
                ++in.position();
            }
            return group_value;
        };

        read_two_digit_group();
        /// Minutes and seconds of the offset: PostgreSQL never renders a value of 60 or more there.
        for (size_t group = 0; group < 2 && !in.eof() && *in.position() == ':'; ++group)
        {
            ++in.position();
            if (read_two_digit_group() >= 60)
                throw Exception(ErrorCodes::CANNOT_PARSE_DATETIME, "Invalid minutes or seconds in the time zone offset of a date and time value");
        }
    }

    assertEOF(in);
}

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
            ReadBufferFromString in(value);
            time_t time = 0;
            readDateTimeText(time, in, assert_cast<const DataTypeDateTime *>(data_type.get())->getTimeZone());
            assertPostgreSQLDateTimeFullyParsed(in, /*skip_fractional_seconds=*/true);
            time = std::max<time_t>(time, 0);
            assert_cast<ColumnUInt32 &>(column).insertValue(static_cast<UInt32>(time));
            break;
        }
        case ExternalResultDescription::ValueType::vtDateTime64:
        {
            ReadBufferFromString in(value);
            DateTime64 time = 0;
            /// Parse with the column's own scale: the inferred type is no longer always `DateTime64(6)`
            /// (a `timestamp(p)` carries its precision), and the stored value is in units of 10^-scale.
            const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*data_type);
            readDateTime64Text(time, datetime64_type.getScale(), in, datetime64_type.getTimeZone());
            assertPostgreSQLDateTimeFullyParsed(in, /*skip_fractional_seconds=*/false);
            assert_cast<DataTypeDateTime64::ColumnType &>(column).insertValue(time);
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
            ReadBufferFromString in(field);
            time_t time = 0;
            readDateTimeText(time, in, assert_cast<const DataTypeDateTime *>(nested.get())->getTimeZone());
            assertPostgreSQLDateTimeFullyParsed(in, /*skip_fractional_seconds=*/true);
            time = std::max<time_t>(time, 0);
            return time;
        };
    else if (which.isDateTime64())
        parser = [nested](std::string & field) -> Field
        {
            ReadBufferFromString in(field);
            DateTime64 time = 0;
            /// Parse with the element type's own scale: the inferred type is no longer always
            /// `DateTime64(6)` (a `timestamp(p)` carries its precision), and the stored value is in
            /// units of 10^-scale.
            const auto & datetime64_type = assert_cast<const DataTypeDateTime64 &>(*nested);
            readDateTime64Text(time, datetime64_type.getScale(), in, datetime64_type.getTimeZone());
            assertPostgreSQLDateTimeFullyParsed(in, /*skip_fractional_seconds=*/false);
            /// No non-negative clamp here: unlike 32-bit `DateTime`, `DateTime64` has a valid
            /// pre-epoch range, so negative values must be preserved (same as the scalar parser).
            return time;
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
