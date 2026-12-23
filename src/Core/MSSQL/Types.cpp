#include <Core/MSSQL/Types.h>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnsNumber.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace MSSQL
{

namespace
{

/// The number of days from 0001-01-01 (the zero of `date` and `datetime2`) and from 1900-01-01
/// (the zero of `datetime` and `smalldatetime`) to the Unix epoch.
constexpr Int64 DAYS_FROM_YEAR_1_TO_EPOCH = 719162;
constexpr Int64 DAYS_FROM_YEAR_1900_TO_EPOCH = 25567;

/// 9999-12-31, the maximum of all date types of SQL Server, in days from 0001-01-01.
constexpr Int64 MAX_DAYS_FROM_YEAR_1 = 3652058;

constexpr UInt32 SECONDS_PER_DAY = 86400;
constexpr UInt32 DATETIME_TICKS_PER_SECOND = 300;

constexpr Int64 POWERS_OF_TEN[] = {1, 10, 100, 1000, 10000, 100000, 1000000, 10000000};

/// The highest precision of a time in SQL Server: seven digits of a second.
constexpr UInt32 MAX_TIME_SCALE = 7;

/// The size of the time part of `time`, `datetime2` and `datetimeoffset`.
constexpr size_t getTimeSize(UInt8 scale)
{
    return scale <= 2 ? 3 : (scale <= 4 ? 4 : 5);
}

struct CivilDate
{
    Int32 year;
    UInt8 month;
    UInt8 day;
};

/// The proleptic Gregorian calendar date of a day number relative to the Unix epoch.
CivilDate getCivilDate(Int64 days_since_epoch)
{
    Int64 z = days_since_epoch + 719468;
    const Int64 era = (z >= 0 ? z : z - 146096) / 146097;
    const UInt32 day_of_era = static_cast<UInt32>(z - era * 146097);
    const UInt32 year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    const UInt32 day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    const UInt32 month_index = (5 * day_of_year + 2) / 153;
    const UInt32 day = day_of_year - (153 * month_index + 2) / 5 + 1;
    const UInt32 month = month_index < 10 ? month_index + 3 : month_index - 9;
    const Int64 year = static_cast<Int64>(year_of_era) + era * 400 + (month <= 2);
    return {static_cast<Int32>(year), static_cast<UInt8>(month), static_cast<UInt8>(day)};
}

UInt64 loadLittleEndian(const char * data, size_t size)
{
    UInt64 res = 0;
    for (size_t i = 0; i < size; ++i)
        res |= static_cast<UInt64>(static_cast<UInt8>(data[i])) << (8 * i);
    return res;
}

void storeLittleEndian(UInt64 value, char * data, size_t size)
{
    for (size_t i = 0; i < size; ++i)
        data[i] = static_cast<char>(value >> (8 * i));
}

Int64 floorDivide(Int64 value, Int64 divisor)
{
    Int64 quotient = value / divisor;
    if ((value % divisor) < 0)
        --quotient;
    return quotient;
}

/// Reads `size` bytes as they arrive, so that a length made up by the server does not make us allocate memory for data that is not there.
template <typename Container>
void readIncrementally(ReadBuffer & in, size_t size, Container & to)
{
    while (size)
    {
        if (in.eof())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Unexpected end of a response of SQL Server inside a value");

        const size_t part = std::min(size, in.available());
        const size_t old_size = to.size();
        to.resize(old_size + part);
        memcpy(to.data() + old_size, in.position(), part);
        in.position() += part;
        size -= part;
    }
}

void skipUTF16String(ReadBuffer & in, size_t num_chars)
{
    in.ignore(num_chars * 2);
}

[[noreturn]] void throwUnsupportedType(const TypeInfo & type, const String & column_name)
{
    if (type.id == TypeId::VARIANT)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The SQL Server data type `sql_variant` of the column {} is not supported. "
            "Convert the column to a particular type in a query passed to SQL Server", backQuote(column_name));

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "The SQL Server data type {} (0x{:02X}) of the column {} is not supported", type.getName(), static_cast<UInt32>(type.id), backQuote(column_name));
}

}

String readUTF16String(ReadBuffer & in, size_t num_chars)
{
    String utf16;
    utf16.resize(num_chars * 2);
    in.readStrict(utf16.data(), utf16.size());

    ColumnString::Chars utf8;
    appendUTF16AsUTF8(utf16.data(), utf16.size(), utf8);
    return String(reinterpret_cast<const char *>(utf8.data()), utf8.size());
}

void writeUTF16String(std::string_view utf8, WriteBuffer & out)
{
    PaddedPODArray<char> utf16;
    appendUTF8AsUTF16(utf8, utf16, /* throw_on_invalid= */ false);
    out.write(utf16.data(), utf16.size());
}

void TypeInfo::read(ReadBuffer & in)
{
    readBinaryLittleEndian(id, in);

    auto read_collation = [&]
    {
        readBinaryLittleEndian(collation.info, in);
        readBinaryLittleEndian(collation.sort_id, in);
    };

    auto check_size = [&](std::initializer_list<UInt32> allowed)
    {
        if (std::find(allowed.begin(), allowed.end(), size) == allowed.end())
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "SQL Server sent the data type 0x{:02X} with an unexpected size {}", static_cast<UInt32>(id), size);
    };

    switch (id)
    {
        case TypeId::INT1:
        case TypeId::BIT:
            size = 1;
            break;
        case TypeId::INT2:
            size = 2;
            break;
        case TypeId::INT4:
        case TypeId::DATETIME4:
        case TypeId::FLOAT4:
        case TypeId::MONEY4:
            size = 4;
            break;
        case TypeId::INT8:
        case TypeId::DATETIME:
        case TypeId::FLOAT8:
        case TypeId::MONEY:
            size = 8;
            break;

        case TypeId::INT_N:
        {
            UInt8 byte_size = 0;
            readBinaryLittleEndian(byte_size, in);
            size = byte_size;
            check_size({1, 2, 4, 8});
            break;
        }
        case TypeId::BIT_N:
        {
            UInt8 byte_size = 0;
            readBinaryLittleEndian(byte_size, in);
            size = byte_size;
            check_size({1});
            break;
        }
        case TypeId::FLOAT_N:
        case TypeId::MONEY_N:
        case TypeId::DATETIME_N:
        {
            UInt8 byte_size = 0;
            readBinaryLittleEndian(byte_size, in);
            size = byte_size;
            check_size({4, 8});
            break;
        }
        case TypeId::GUID:
        {
            UInt8 byte_size = 0;
            readBinaryLittleEndian(byte_size, in);
            size = byte_size;
            check_size({16});
            break;
        }
        case TypeId::DECIMAL_N:
        case TypeId::NUMERIC_N:
        {
            UInt8 byte_size = 0;
            readBinaryLittleEndian(byte_size, in);
            readBinaryLittleEndian(precision, in);
            readBinaryLittleEndian(scale, in);
            size = byte_size;
            check_size({5, 9, 13, 17});
            if (precision < 1 || precision > 38 || scale > precision)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "SQL Server sent a decimal data type with an unexpected precision {} and scale {}", static_cast<UInt32>(precision), static_cast<UInt32>(scale));
            break;
        }
        case TypeId::DATE_N:
            size = 3;
            break;
        case TypeId::TIME_N:
        case TypeId::DATETIME2_N:
        case TypeId::DATETIMEOFFSET_N:
        {
            readBinaryLittleEndian(scale, in);
            if (scale > 7)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "SQL Server sent a time data type with an unexpected scale {}", static_cast<UInt32>(scale));
            size = static_cast<UInt32>(getTimeSize(scale)) + (id == TypeId::TIME_N ? 0 : (id == TypeId::DATETIME2_N ? 3 : 5));
            break;
        }

        case TypeId::BIG_VARBINARY:
        case TypeId::BIG_BINARY:
        {
            UInt16 short_size = 0;
            readBinaryLittleEndian(short_size, in);
            size = short_size;
            break;
        }
        case TypeId::BIG_VARCHAR:
        case TypeId::BIG_CHAR:
        case TypeId::NVARCHAR:
        case TypeId::NCHAR:
        {
            UInt16 short_size = 0;
            readBinaryLittleEndian(short_size, in);
            size = short_size;
            read_collation();
            break;
        }

        case TypeId::TEXT:
        case TypeId::NTEXT:
            readBinaryLittleEndian(size, in);
            read_collation();
            break;
        case TypeId::IMAGE:
        case TypeId::VARIANT:
            readBinaryLittleEndian(size, in);
            break;

        case TypeId::XML:
        {
            UInt8 schema_present = 0;
            readBinaryLittleEndian(schema_present, in);
            if (schema_present)
            {
                UInt8 length = 0;
                /// The database and the schema of the XML schema collection.
                readBinaryLittleEndian(length, in);
                skipUTF16String(in, length);
                readBinaryLittleEndian(length, in);
                skipUTF16String(in, length);

                UInt16 collection_length = 0;
                readBinaryLittleEndian(collection_length, in);
                skipUTF16String(in, collection_length);
            }
            size = PLP_MARKER;
            break;
        }
        case TypeId::UDT:
        {
            UInt16 short_size = 0;
            readBinaryLittleEndian(short_size, in);
            size = PLP_MARKER;

            /// The database, the schema and the name of the type.
            for (size_t i = 0; i < 3; ++i)
            {
                UInt8 length = 0;
                readBinaryLittleEndian(length, in);
                skipUTF16String(in, length);
            }

            UInt16 assembly_name_length = 0;
            readBinaryLittleEndian(assembly_name_length, in);
            skipUTF16String(in, assembly_name_length);
            break;
        }

        default:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SQL Server sent the data type 0x{:02X}, which is not supported", static_cast<UInt32>(id));
    }
}

TypeInfo TypeInfo::fromDescription(Int64 type_id, Int64 length, Int64 precision, Int64 scale, const Collation & collation)
{
    /// The description is put into the form that it has in the metadata of a result set, and it is read from there,
    /// so that it is checked by the same code.
    WriteBufferFromOwnString out;

    auto write_byte = [&](Int64 value, const char * what)
    {
        if (value < 0 || value > std::numeric_limits<UInt8>::max())
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "SQL Server described a data type of the result of a query with an unexpected {}: {}", what, value);
        writeBinaryLittleEndian(static_cast<UInt8>(value), out);
    };

    /// The size of a `max` type is described as 65535, which is the marker of such a type in the metadata.
    auto write_short_size = [&]
    {
        if (length < 0 || length > std::numeric_limits<UInt16>::max())
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "SQL Server described a data type of the result of a query with an unexpected size: {}", length);
        writeBinaryLittleEndian(static_cast<UInt16>(length), out);
    };

    auto write_long_size = [&]
    {
        if (length < 0 || length > std::numeric_limits<UInt32>::max())
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "SQL Server described a data type of the result of a query with an unexpected size: {}", length);
        writeBinaryLittleEndian(static_cast<UInt32>(length), out);
    };

    auto write_collation = [&]
    {
        writeBinaryLittleEndian(collation.info, out);
        writeBinaryLittleEndian(collation.sort_id, out);
    };

    write_byte(type_id, "identifier");

    switch (static_cast<UInt8>(type_id))
    {
        case TypeId::INT_N:
        case TypeId::BIT_N:
        case TypeId::FLOAT_N:
        case TypeId::MONEY_N:
        case TypeId::DATETIME_N:
        case TypeId::GUID:
            write_byte(length, "size");
            break;
        case TypeId::DECIMAL_N:
        case TypeId::NUMERIC_N:
            write_byte(length, "size");
            write_byte(precision, "precision");
            write_byte(scale, "scale");
            break;
        case TypeId::TIME_N:
        case TypeId::DATETIME2_N:
        case TypeId::DATETIMEOFFSET_N:
            write_byte(scale, "scale");
            break;
        case TypeId::BIG_VARBINARY:
        case TypeId::BIG_BINARY:
            write_short_size();
            break;
        case TypeId::BIG_VARCHAR:
        case TypeId::BIG_CHAR:
        case TypeId::NVARCHAR:
        case TypeId::NCHAR:
            write_short_size();
            write_collation();
            break;
        case TypeId::TEXT:
        case TypeId::NTEXT:
            write_long_size();
            write_collation();
            break;
        case TypeId::IMAGE:
        case TypeId::VARIANT:
            write_long_size();
            break;
        case TypeId::XML:
            /// No XML schema collection.
            writeBinaryLittleEndian(static_cast<UInt8>(0), out);
            break;
        case TypeId::UDT:
            /// The size, the empty names of the database, of the schema and of the type, and the empty name of the assembly.
            writeBinaryLittleEndian(PLP_MARKER, out);
            for (size_t i = 0; i < 3; ++i)
                writeBinaryLittleEndian(static_cast<UInt8>(0), out);
            writeBinaryLittleEndian(static_cast<UInt16>(0), out);
            break;
        default:
            /// A type of a fixed size is described by its identifier alone, and an unknown type is refused by `read`.
            break;
    }

    ReadBufferFromString in(out.str());
    TypeInfo res;
    res.read(in);
    return res;
}

void TypeInfo::write(WriteBuffer & out) const
{
    writeBinaryLittleEndian(id, out);

    switch (id)
    {
        case TypeId::INT_N:
        case TypeId::BIT_N:
        case TypeId::FLOAT_N:
        case TypeId::MONEY_N:
        case TypeId::DATETIME_N:
        case TypeId::GUID:
            writeBinaryLittleEndian(static_cast<UInt8>(size), out);
            break;
        case TypeId::DECIMAL_N:
        case TypeId::NUMERIC_N:
            writeBinaryLittleEndian(static_cast<UInt8>(size), out);
            writeBinaryLittleEndian(precision, out);
            writeBinaryLittleEndian(scale, out);
            break;
        case TypeId::DATE_N:
            break;
        case TypeId::TIME_N:
        case TypeId::DATETIME2_N:
        case TypeId::DATETIMEOFFSET_N:
            writeBinaryLittleEndian(scale, out);
            break;
        case TypeId::BIG_VARBINARY:
        case TypeId::BIG_BINARY:
            writeBinaryLittleEndian(static_cast<UInt16>(size), out);
            break;
        case TypeId::NVARCHAR:
        case TypeId::NCHAR:
        case TypeId::BIG_VARCHAR:
        case TypeId::BIG_CHAR:
            writeBinaryLittleEndian(static_cast<UInt16>(size), out);
            writeBinaryLittleEndian(collation.info, out);
            writeBinaryLittleEndian(collation.sort_id, out);
            break;
        default:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The SQL Server data type {} cannot be used in a bulk load", getName());
    }
}

bool TypeInfo::isPartiallyLengthPrefixed() const
{
    switch (id)
    {
        case TypeId::XML:
        case TypeId::UDT:
            return true;
        case TypeId::BIG_VARBINARY:
        case TypeId::BIG_VARCHAR:
        case TypeId::NVARCHAR:
            return size == PLP_MARKER;
        default:
            return false;
    }
}

String TypeInfo::getName() const
{
    auto with_size = [&](std::string_view name, size_t bytes_per_char)
    {
        if (size == PLP_MARKER)
            return fmt::format("{}(max)", name);
        return fmt::format("{}({})", name, std::max<UInt32>(1, size / static_cast<UInt32>(bytes_per_char)));
    };

    switch (id)
    {
        case TypeId::INT1: return "tinyint";
        case TypeId::INT2: return "smallint";
        case TypeId::INT4: return "int";
        case TypeId::INT8: return "bigint";
        case TypeId::INT_N: return size == 1 ? "tinyint" : (size == 2 ? "smallint" : (size == 4 ? "int" : "bigint"));
        case TypeId::BIT:
        case TypeId::BIT_N: return "bit";
        case TypeId::FLOAT4: return "real";
        case TypeId::FLOAT8: return "float";
        case TypeId::FLOAT_N: return size == 4 ? "real" : "float";
        case TypeId::MONEY: return "money";
        case TypeId::MONEY4: return "smallmoney";
        case TypeId::MONEY_N: return size == 4 ? "smallmoney" : "money";
        case TypeId::DATETIME: return "datetime";
        case TypeId::DATETIME4: return "smalldatetime";
        case TypeId::DATETIME_N: return size == 4 ? "smalldatetime" : "datetime";
        case TypeId::DATE_N: return "date";
        case TypeId::TIME_N: return fmt::format("time({})", static_cast<UInt32>(scale));
        case TypeId::DATETIME2_N: return fmt::format("datetime2({})", static_cast<UInt32>(scale));
        case TypeId::DATETIMEOFFSET_N: return fmt::format("datetimeoffset({})", static_cast<UInt32>(scale));
        case TypeId::GUID: return "uniqueidentifier";
        case TypeId::DECIMAL_N: return fmt::format("decimal({}, {})", static_cast<UInt32>(precision), static_cast<UInt32>(scale));
        case TypeId::NUMERIC_N: return fmt::format("numeric({}, {})", static_cast<UInt32>(precision), static_cast<UInt32>(scale));
        case TypeId::BIG_VARCHAR: return with_size("varchar", 1);
        case TypeId::BIG_CHAR: return with_size("char", 1);
        case TypeId::NVARCHAR: return with_size("nvarchar", 2);
        case TypeId::NCHAR: return with_size("nchar", 2);
        case TypeId::BIG_VARBINARY: return with_size("varbinary", 1);
        case TypeId::BIG_BINARY: return with_size("binary", 1);
        case TypeId::TEXT: return "text";
        case TypeId::NTEXT: return "ntext";
        case TypeId::IMAGE: return "image";
        case TypeId::XML: return "xml";
        case TypeId::UDT: return "user-defined type";
        case TypeId::VARIANT: return "sql_variant";
        default: return fmt::format("unknown type 0x{:02X}", static_cast<UInt32>(id));
    }
}

void ColumnInfo::read(ReadBuffer & in)
{
    readBinaryLittleEndian(user_type, in);
    readBinaryLittleEndian(flags, in);
    type.read(in);

    /// The legacy large object types carry the name of their table.
    if (type.id == TypeId::TEXT || type.id == TypeId::NTEXT || type.id == TypeId::IMAGE)
    {
        UInt8 num_parts = 0;
        readBinaryLittleEndian(num_parts, in);
        for (size_t i = 0; i < num_parts; ++i)
        {
            UInt16 length = 0;
            readBinaryLittleEndian(length, in);
            skipUTF16String(in, length);
        }
    }

    UInt8 name_length = 0;
    readBinaryLittleEndian(name_length, in);
    name = readUTF16String(in, name_length);
}

DataTypePtr getNaturalDataType(const TypeInfo & type, const String & column_name)
{
    switch (type.id)
    {
        case TypeId::INT1:
            return make_intrusive<DataTypeUInt8>();
        case TypeId::INT2:
            return make_intrusive<DataTypeInt16>();
        case TypeId::INT4:
            return make_intrusive<DataTypeInt32>();
        case TypeId::INT8:
            return make_intrusive<DataTypeInt64>();
        case TypeId::INT_N:
            if (type.size == 1)
                return make_intrusive<DataTypeUInt8>();
            if (type.size == 2)
                return make_intrusive<DataTypeInt16>();
            if (type.size == 4)
                return make_intrusive<DataTypeInt32>();
            return make_intrusive<DataTypeInt64>();

        case TypeId::BIT:
        case TypeId::BIT_N:
            return DataTypeFactory::instance().get("Bool");

        case TypeId::FLOAT4:
            return make_intrusive<DataTypeFloat32>();
        case TypeId::FLOAT8:
            return make_intrusive<DataTypeFloat64>();
        case TypeId::FLOAT_N:
            if (type.size == 4)
                return make_intrusive<DataTypeFloat32>();
            return make_intrusive<DataTypeFloat64>();

        case TypeId::MONEY:
            return createDecimal<DataTypeDecimal>(19, 4);
        case TypeId::MONEY4:
            return createDecimal<DataTypeDecimal>(10, 4);
        case TypeId::MONEY_N:
            return createDecimal<DataTypeDecimal>(type.size == 4 ? 10 : 19, 4);

        /// A value without a time zone is the date and time that is written in it, whoever reads it. It is this
        /// local time in UTC: the value is shown as it is in SQL Server and a string is compared with it as it is
        /// written, with any time zone of the session and of the server. A type without a time zone would take
        /// the time zone of the session that creates it, which is not in the definition of a table.
        /// A `datetimeoffset` is a point in time, which is shown in UTC as well.
        case TypeId::DATETIME:
            return make_intrusive<DataTypeDateTime64>(3, "UTC");
        case TypeId::DATETIME4:
            return make_intrusive<DataTypeDateTime64>(0, "UTC");
        case TypeId::DATETIME_N:
            return make_intrusive<DataTypeDateTime64>(type.size == 4 ? 0 : 3, "UTC");

        case TypeId::DATE_N:
            return make_intrusive<DataTypeDate32>();
        case TypeId::TIME_N:
            return make_intrusive<DataTypeTime64>(type.scale);
        case TypeId::DATETIME2_N:
        case TypeId::DATETIMEOFFSET_N:
            return make_intrusive<DataTypeDateTime64>(type.scale, "UTC");

        case TypeId::GUID:
            return make_intrusive<DataTypeUUID>();

        case TypeId::DECIMAL_N:
        case TypeId::NUMERIC_N:
            return createDecimal<DataTypeDecimal>(type.precision, type.scale);

        case TypeId::BIG_VARCHAR:
        case TypeId::BIG_CHAR:
        case TypeId::NVARCHAR:
        case TypeId::NCHAR:
        case TypeId::TEXT:
        case TypeId::NTEXT:
        case TypeId::XML:
        case TypeId::BIG_VARBINARY:
        case TypeId::BIG_BINARY:
        case TypeId::IMAGE:
        case TypeId::UDT:
            return make_intrusive<DataTypeString>();

        default:
            throwUnsupportedType(type, column_name);
    }
}


ValueReader::ValueReader(const TypeInfo & type_, const String & column_name_, const DateLUTImpl & time_zone_)
    : type(type_)
    , column_name(column_name_)
    , time_zone(time_zone_)
    , time_zone_is_utc(time_zone_.getTimeZone() == "UTC")
{
    fixed_size = type.size;

    auto set_integer_kind = [&]
    {
        kind = type.size == 1 ? Kind::UInt8 : (type.size == 2 ? Kind::Int16 : (type.size == 4 ? Kind::Int32 : Kind::Int64));
    };

    auto set_string_layout = [&]
    {
        layout = type.isPartiallyLengthPrefixed() ? Layout::Chunked : Layout::ShortLength;
    };

    switch (type.id)
    {
        case TypeId::INT1:
        case TypeId::INT2:
        case TypeId::INT4:
        case TypeId::INT8:
            layout = Layout::Fixed;
            set_integer_kind();
            break;
        case TypeId::INT_N:
            layout = Layout::ByteLength;
            set_integer_kind();
            break;

        case TypeId::BIT:
            layout = Layout::Fixed;
            kind = Kind::Bit;
            break;
        case TypeId::BIT_N:
            layout = Layout::ByteLength;
            kind = Kind::Bit;
            break;

        case TypeId::FLOAT4:
        case TypeId::FLOAT8:
            layout = Layout::Fixed;
            kind = type.size == 4 ? Kind::Float32 : Kind::Float64;
            break;
        case TypeId::FLOAT_N:
            layout = Layout::ByteLength;
            kind = type.size == 4 ? Kind::Float32 : Kind::Float64;
            break;

        case TypeId::MONEY:
        case TypeId::MONEY4:
            layout = Layout::Fixed;
            kind = type.size == 4 ? Kind::SmallMoney : Kind::Money;
            break;
        case TypeId::MONEY_N:
            layout = Layout::ByteLength;
            kind = type.size == 4 ? Kind::SmallMoney : Kind::Money;
            break;

        case TypeId::DATETIME:
        case TypeId::DATETIME4:
            layout = Layout::Fixed;
            kind = type.size == 4 ? Kind::SmallDateTime : Kind::DateTime;
            break;
        case TypeId::DATETIME_N:
            layout = Layout::ByteLength;
            kind = type.size == 4 ? Kind::SmallDateTime : Kind::DateTime;
            break;

        case TypeId::DATE_N:
            layout = Layout::ByteLength;
            kind = Kind::Date;
            break;
        case TypeId::TIME_N:
            layout = Layout::ByteLength;
            kind = Kind::Time;
            scale_multiplier = POWERS_OF_TEN[type.scale];
            break;
        case TypeId::DATETIME2_N:
            layout = Layout::ByteLength;
            kind = Kind::DateTime2;
            scale_multiplier = POWERS_OF_TEN[type.scale];
            break;
        case TypeId::DATETIMEOFFSET_N:
            layout = Layout::ByteLength;
            kind = Kind::DateTimeOffset;
            scale_multiplier = POWERS_OF_TEN[type.scale];
            break;

        case TypeId::GUID:
            layout = Layout::ByteLength;
            kind = Kind::UUID;
            break;

        case TypeId::DECIMAL_N:
        case TypeId::NUMERIC_N:
            layout = Layout::ByteLength;
            kind = type.precision <= 9 ? Kind::Decimal32 : (type.precision <= 18 ? Kind::Decimal64 : Kind::Decimal128);
            break;

        case TypeId::BIG_VARCHAR:
        case TypeId::BIG_CHAR:
            set_string_layout();
            kind = Kind::CodePageString;
            break;
        case TypeId::NVARCHAR:
        case TypeId::NCHAR:
            set_string_layout();
            kind = Kind::UnicodeString;
            break;
        case TypeId::BIG_VARBINARY:
        case TypeId::BIG_BINARY:
            set_string_layout();
            kind = Kind::Binary;
            break;

        case TypeId::TEXT:
            layout = Layout::LongLength;
            kind = Kind::CodePageString;
            break;
        case TypeId::NTEXT:
            layout = Layout::LongLength;
            kind = Kind::UnicodeString;
            break;
        case TypeId::IMAGE:
            layout = Layout::LongLength;
            kind = Kind::Binary;
            break;

        case TypeId::XML:
            layout = Layout::Chunked;
            kind = Kind::UnicodeString;
            break;
        case TypeId::UDT:
            layout = Layout::Chunked;
            kind = Kind::Binary;
            break;

        case TypeId::VARIANT:
            layout = Layout::VariantLength;
            kind = Kind::Binary;
            break;

        default:
            throwUnsupportedType(type, column_name);
    }

    if (kind == Kind::CodePageString)
        code_page_decoder.emplace(getCodePage(type.collation));
}

bool ValueReader::read(ReadBuffer & in, IColumn & column)
{
    switch (layout)
    {
        case Layout::Fixed:
        {
            char data[8];
            in.readStrict(data, fixed_size);
            readSmallValue(data, fixed_size, column);
            return true;
        }
        case Layout::ByteLength:
        {
            UInt8 size = 0;
            readBinaryLittleEndian(size, in);
            if (size == 0)
                return false;

            /// The longest is `decimal`: a byte of the sign and 16 bytes of the value.
            char data[17];
            if (size > sizeof(data))
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "SQL Server sent a value of the size {} for the column {} of the type {}", static_cast<UInt32>(size), backQuote(column_name), type.getName());

            in.readStrict(data, size);
            readSmallValue(data, size, column);
            return true;
        }
        case Layout::ShortLength:
        {
            UInt16 size = 0;
            readBinaryLittleEndian(size, in);
            if (size == 0xFFFF)
                return false;

            readString(in, size, column);
            return true;
        }
        case Layout::LongLength:
        {
            UInt8 text_pointer_size = 0;
            readBinaryLittleEndian(text_pointer_size, in);
            if (text_pointer_size == 0)
                return false;

            /// The text pointer and the timestamp of the value are of no use.
            in.ignore(static_cast<size_t>(text_pointer_size) + 8);

            UInt32 size = 0;
            readBinaryLittleEndian(size, in);
            if (size > MAX_VALUE_SIZE)
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE,
                    "SQL Server sent a value of the size {} for the column {}", size, backQuote(column_name));

            readString(in, size, column);
            return true;
        }
        case Layout::VariantLength:
            throwUnsupportedType(type, column_name);
        case Layout::Chunked:
        {
            UInt64 total_size = 0;
            readBinaryLittleEndian(total_size, in);
            if (total_size == PLP_NULL)
                return false;

            readChunkedString(in, column);
            return true;
        }
    }
}

void ValueReader::skip(ReadBuffer & in) const
{
    switch (layout)
    {
        case Layout::Fixed:
            in.ignore(fixed_size);
            break;
        case Layout::ByteLength:
        {
            UInt8 size = 0;
            readBinaryLittleEndian(size, in);
            in.ignore(size);
            break;
        }
        case Layout::ShortLength:
        {
            UInt16 size = 0;
            readBinaryLittleEndian(size, in);
            if (size != 0xFFFF)
                in.ignore(size);
            break;
        }
        case Layout::LongLength:
        {
            UInt8 text_pointer_size = 0;
            readBinaryLittleEndian(text_pointer_size, in);
            if (text_pointer_size == 0)
                break;

            in.ignore(static_cast<size_t>(text_pointer_size) + 8);

            UInt32 size = 0;
            readBinaryLittleEndian(size, in);
            in.ignore(size);
            break;
        }
        case Layout::VariantLength:
        {
            UInt32 size = 0;
            readBinaryLittleEndian(size, in);
            in.ignore(size);
            break;
        }
        case Layout::Chunked:
        {
            UInt64 total_size = 0;
            readBinaryLittleEndian(total_size, in);
            if (total_size == PLP_NULL)
                break;

            while (true)
            {
                UInt32 chunk_size = 0;
                readBinaryLittleEndian(chunk_size, in);
                if (chunk_size == 0)
                    break;
                in.ignore(chunk_size);
            }
            break;
        }
    }
}

void ValueReader::readSmallValue(const char * data, size_t size, IColumn & column) const
{
    auto check_size = [&](size_t expected)
    {
        if (size != expected)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                "SQL Server sent a value of the size {} instead of {} for the column {} of the type {}",
                size, expected, backQuote(column_name), type.getName());
    };

    auto to_epoch_seconds = [&](Int64 days_since_epoch, UInt32 seconds_of_day)
    {
        if (time_zone_is_utc)
            return days_since_epoch * SECONDS_PER_DAY + seconds_of_day;

        const auto date = getCivilDate(days_since_epoch);
        return time_zone.makeDateTime(
            static_cast<Int16>(date.year), date.month, date.day,
            static_cast<UInt8>(seconds_of_day / 3600), static_cast<UInt8>(seconds_of_day / 60 % 60), static_cast<UInt8>(seconds_of_day % 60));
    };

    auto throw_invalid = [&]
    {
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "SQL Server sent an invalid value for the column {} of the type {}", backQuote(column_name), type.getName());
    };

    switch (kind)
    {
        case Kind::UInt8:
            check_size(1);
            assert_cast<ColumnUInt8 &>(column).getData().push_back(static_cast<UInt8>(data[0]));
            break;
        case Kind::Int16:
            check_size(2);
            assert_cast<ColumnInt16 &>(column).getData().push_back(unalignedLoadLittleEndian<Int16>(data));
            break;
        case Kind::Int32:
            check_size(4);
            assert_cast<ColumnInt32 &>(column).getData().push_back(unalignedLoadLittleEndian<Int32>(data));
            break;
        case Kind::Int64:
            check_size(8);
            assert_cast<ColumnInt64 &>(column).getData().push_back(unalignedLoadLittleEndian<Int64>(data));
            break;
        case Kind::Bit:
            check_size(1);
            assert_cast<ColumnUInt8 &>(column).getData().push_back(data[0] != 0);
            break;
        case Kind::Float32:
            check_size(4);
            assert_cast<ColumnFloat32 &>(column).getData().push_back(unalignedLoadLittleEndian<Float32>(data));
            break;
        case Kind::Float64:
            check_size(8);
            assert_cast<ColumnFloat64 &>(column).getData().push_back(unalignedLoadLittleEndian<Float64>(data));
            break;

        case Kind::Money:
        {
            /// The more significant half goes first.
            check_size(8);
            const Int64 value = static_cast<Int64>(
                (static_cast<UInt64>(unalignedLoadLittleEndian<UInt32>(data)) << 32) | unalignedLoadLittleEndian<UInt32>(data + 4));
            assert_cast<ColumnDecimal<Decimal128> &>(column).getData().push_back(Decimal128(static_cast<Int128>(value)));
            break;
        }
        case Kind::SmallMoney:
            check_size(4);
            assert_cast<ColumnDecimal<Decimal64> &>(column).getData().push_back(Decimal64(unalignedLoadLittleEndian<Int32>(data)));
            break;

        case Kind::DateTime:
        {
            /// Days from 1900-01-01 and the time of day in units of 1/300 of a second.
            check_size(8);
            const Int32 days = unalignedLoadLittleEndian<Int32>(data);
            const UInt32 ticks = unalignedLoadLittleEndian<UInt32>(data + 4);
            if (ticks >= SECONDS_PER_DAY * DATETIME_TICKS_PER_SECOND)
                throw_invalid();

            /// SQL Server shows these values rounded to a millisecond: .000, .003, .007.
            const UInt32 milliseconds = (ticks * 10 + 1) / 3;
            const Int64 seconds = to_epoch_seconds(days - DAYS_FROM_YEAR_1900_TO_EPOCH, milliseconds / 1000);
            assert_cast<ColumnDecimal<DateTime64> &>(column).getData().push_back(DateTime64(seconds * 1000 + milliseconds % 1000));
            break;
        }
        case Kind::SmallDateTime:
        {
            /// Days from 1900-01-01 and the minute of day.
            check_size(4);
            const UInt16 days = unalignedLoadLittleEndian<UInt16>(data);
            const UInt16 minutes = unalignedLoadLittleEndian<UInt16>(data + 2);
            if (minutes >= 1440)
                throw_invalid();

            const Int64 seconds = to_epoch_seconds(static_cast<Int64>(days) - DAYS_FROM_YEAR_1900_TO_EPOCH, static_cast<UInt32>(minutes) * 60);
            assert_cast<ColumnDecimal<DateTime64> &>(column).getData().push_back(DateTime64(seconds));
            break;
        }

        case Kind::Date:
        {
            check_size(3);
            const Int64 days = static_cast<Int64>(loadLittleEndian(data, 3));
            if (days > MAX_DAYS_FROM_YEAR_1)
                throw_invalid();
            assert_cast<ColumnInt32 &>(column).getData().push_back(static_cast<Int32>(days - DAYS_FROM_YEAR_1_TO_EPOCH));
            break;
        }
        case Kind::Time:
        {
            const size_t time_size = getTimeSize(type.scale);
            check_size(time_size);
            const Int64 value = static_cast<Int64>(loadLittleEndian(data, time_size));
            if (value >= SECONDS_PER_DAY * scale_multiplier)
                throw_invalid();
            assert_cast<ColumnDecimal<Time64> &>(column).getData().push_back(Time64(value));
            break;
        }
        case Kind::DateTime2:
        case Kind::DateTimeOffset:
        {
            /// The time of day in units of the scale, then days from 0001-01-01.
            /// `datetimeoffset` has the time in UTC, followed by the offset of its time zone in minutes.
            const size_t time_size = getTimeSize(type.scale);
            check_size(time_size + (kind == Kind::DateTime2 ? 3 : 5));
            const Int64 time = static_cast<Int64>(loadLittleEndian(data, time_size));
            const Int64 days = static_cast<Int64>(loadLittleEndian(data + time_size, 3));
            if (time >= SECONDS_PER_DAY * scale_multiplier || days > MAX_DAYS_FROM_YEAR_1)
                throw_invalid();

            const UInt32 seconds_of_day = static_cast<UInt32>(time / scale_multiplier);
            const Int64 seconds = kind == Kind::DateTime2
                ? to_epoch_seconds(days - DAYS_FROM_YEAR_1_TO_EPOCH, seconds_of_day)
                : (days - DAYS_FROM_YEAR_1_TO_EPOCH) * SECONDS_PER_DAY + seconds_of_day;
            assert_cast<ColumnDecimal<DateTime64> &>(column).getData().push_back(
                DateTime64(seconds * scale_multiplier + time % scale_multiplier));
            break;
        }

        case Kind::UUID:
        {
            /// The first three groups are little-endian, the rest is in the order of the text representation.
            check_size(16);
            const auto * bytes = reinterpret_cast<const UInt8 *>(data);
            const UInt64 high = (static_cast<UInt64>(unalignedLoadLittleEndian<UInt32>(bytes)) << 32)
                | (static_cast<UInt64>(unalignedLoadLittleEndian<UInt16>(bytes + 4)) << 16)
                | unalignedLoadLittleEndian<UInt16>(bytes + 6);
            const UInt64 low = unalignedLoadBigEndian<UInt64>(bytes + 8);

            UUID uuid;
            UUIDHelpers::getHighBytes(uuid) = high;
            UUIDHelpers::getLowBytes(uuid) = low;
            assert_cast<ColumnUUID &>(column).getData().push_back(uuid);
            break;
        }

        case Kind::Decimal32:
        case Kind::Decimal64:
        case Kind::Decimal128:
        {
            /// A byte of the sign (1 for non-negative), then the absolute value in 4, 8, 12 or 16 bytes.
            if (size != 5 && size != 9 && size != 13 && size != 17)
                throw_invalid();

            const bool negative = data[0] == 0;
            UInt128 magnitude = static_cast<UInt128>(loadLittleEndian(data + 1, std::min<size_t>(size - 1, 8)));
            if (size > 9)
                magnitude |= static_cast<UInt128>(loadLittleEndian(data + 9, size - 9)) << 64;

            if (kind == Kind::Decimal32)
            {
                if (magnitude > static_cast<UInt128>(std::numeric_limits<Int32>::max()))
                    throw_invalid();
                const Int32 value = static_cast<Int32>(magnitude);
                assert_cast<ColumnDecimal<Decimal32> &>(column).getData().push_back(Decimal32(negative ? -value : value));
            }
            else if (kind == Kind::Decimal64)
            {
                if (magnitude > static_cast<UInt128>(std::numeric_limits<Int64>::max()))
                    throw_invalid();
                const Int64 value = static_cast<Int64>(magnitude);
                assert_cast<ColumnDecimal<Decimal64> &>(column).getData().push_back(Decimal64(negative ? -value : value));
            }
            else
            {
                if (magnitude > static_cast<UInt128>(std::numeric_limits<Int128>::max()))
                    throw_invalid();
                const Int128 value = static_cast<Int128>(magnitude);
                assert_cast<ColumnDecimal<Decimal128> &>(column).getData().push_back(Decimal128(negative ? -value : value));
            }
            break;
        }

        case Kind::CodePageString:
        case Kind::UnicodeString:
        case Kind::Binary:
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "Unexpected layout of a string value from SQL Server");
    }
}

void ValueReader::appendString(const char * data, size_t size, ColumnString::Chars & chars)
{
    if (kind == Kind::UnicodeString)
        appendUTF16AsUTF8(data, size, chars);
    else
        code_page_decoder->append(data, size, chars);
}

void ValueReader::readString(ReadBuffer & in, size_t size, IColumn & column)
{
    auto & column_string = assert_cast<ColumnString &>(column);
    auto & chars = column_string.getChars();

    if (kind == Kind::Binary)
    {
        readIncrementally(in, size, chars);
    }
    else if (in.available() >= size)
    {
        /// The usual case: the value is inside one packet.
        appendString(in.position(), size, chars);
        in.position() += size;
    }
    else
    {
        buffer.resize(0);
        readStringInPieces(in, size, chars);
        finishStringInPieces(chars);
    }

    column_string.getOffsets().push_back(chars.size());
}

/// Reads a text, or a part of it, and converts it as it arrives, a piece at a time: a value can be as large as 2 GiB,
/// and it is not kept in memory in the encoding of SQL Server next to the result of its conversion.
/// A piece may end in the middle of a character: its bytes are kept in `buffer` and go before the next piece.
void ValueReader::readStringInPieces(ReadBuffer & in, size_t size, ColumnString::Chars & chars)
{
    while (size)
    {
        if (in.eof())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Unexpected end of a response of SQL Server inside a value");

        const size_t part = std::min(size, in.available());
        const char * piece = in.position();
        size_t piece_size = part;

        /// A few bytes of the previous piece are waiting: at most a packet is copied to be after them.
        const bool has_rest_of_previous_piece = !buffer.empty();
        if (has_rest_of_previous_piece)
        {
            buffer.insert(piece, piece + part);
            piece = buffer.data();
            piece_size = buffer.size();
        }

        const size_t whole_characters_size = kind == Kind::UnicodeString
            ? getSizeOfWholeUTF16Characters(piece, piece_size)
            : code_page_decoder->getSizeOfWholeCharacters(piece, piece_size);

        appendString(piece, whole_characters_size, chars);

        /// What remains is at most three bytes: a byte of a code unit of UTF-16 after a high surrogate.
        const size_t rest_size = piece_size - whole_characters_size;
        if (has_rest_of_previous_piece)
        {
            memmove(buffer.data(), piece + whole_characters_size, rest_size);
            buffer.resize(rest_size);
        }
        else
            buffer.assign(piece + whole_characters_size, piece + piece_size);

        in.position() += part;
        size -= part;
    }
}

/// The end of a text that was read in pieces: what remains is a character that is not complete.
/// It is converted as it is at the end of a text that is converted as a whole.
void ValueReader::finishStringInPieces(ColumnString::Chars & chars)
{
    appendString(buffer.data(), buffer.size(), chars);
    buffer.resize(0);
}

void ValueReader::readChunkedString(ReadBuffer & in, IColumn & column)
{
    auto & column_string = assert_cast<ColumnString &>(column);
    auto & chars = column_string.getChars();

    /// The total size sent before the chunks is only a hint: the value is what the chunks contain.
    UInt64 value_size = 0;
    buffer.resize(0);

    while (true)
    {
        UInt32 chunk_size = 0;
        readBinaryLittleEndian(chunk_size, in);
        if (chunk_size == 0)
            break;

        value_size += chunk_size;
        if (value_size > MAX_VALUE_SIZE)
            throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE,
                "SQL Server sent a value larger than {} bytes for the column {}", MAX_VALUE_SIZE, backQuote(column_name));

        if (kind == Kind::Binary)
            readIncrementally(in, chunk_size, chars);
        else
            readStringInPieces(in, chunk_size, chars);
    }

    if (kind != Kind::Binary)
        finishStringInPieces(chars);

    column_string.getOffsets().push_back(chars.size());
}


ValueWriter::ValueWriter(
    const DataTypePtr & source_type, const TypeInfo & destination, const Collation & default_collation,
    const String & column_name_, const DateLUTImpl & time_zone_)
    : column_name(column_name_)
    , time_zone(time_zone_)
    , time_zone_is_utc(time_zone_.getTimeZone() == "UTC")
{
    const DataTypePtr type = removeLowCardinalityAndNullable(source_type);
    const WhichDataType which(type);

    auto set_integer = [&](UInt32 size, Kind kind_, DataTypePtr input_type_)
    {
        bulk_type.id = TypeId::INT_N;
        bulk_type.size = size;
        kind = kind_;
        input_type = std::move(input_type_);
    };

    auto set_decimal = [&](UInt32 precision, UInt32 scale)
    {
        bulk_type.id = TypeId::DECIMAL_N;
        bulk_type.precision = static_cast<UInt8>(precision);
        bulk_type.scale = static_cast<UInt8>(scale);
        bulk_type.size = precision <= 9 ? 5 : (precision <= 19 ? 9 : (precision <= 28 ? 13 : 17));
        kind = precision <= 9 ? Kind::Decimal32 : (precision <= 18 ? Kind::Decimal64 : Kind::Decimal128);
        input_type = createDecimal<DataTypeDecimal>(precision, scale);
    };

    if (type->getName() == "Bool")
    {
        bulk_type.id = TypeId::BIT_N;
        bulk_type.size = 1;
        kind = Kind::Bit;
        input_type = type;
    }
    else if (which.isUInt8())
    {
        set_integer(1, Kind::UInt8, type);
    }
    else if (which.isInt8() || which.isInt16())
    {
        /// `tinyint` has no sign.
        set_integer(2, Kind::Int16, make_intrusive<DataTypeInt16>());
    }
    else if (which.isUInt16() || which.isInt32())
    {
        set_integer(4, Kind::Int32, make_intrusive<DataTypeInt32>());
    }
    else if (which.isUInt32() || which.isInt64())
    {
        set_integer(8, Kind::Int64, make_intrusive<DataTypeInt64>());
    }
    else if (which.isUInt64())
    {
        set_decimal(20, 0);
    }
    else if (which.isFloat32() || which.isFloat64())
    {
        bulk_type.id = TypeId::FLOAT_N;
        bulk_type.size = which.isFloat32() ? 4 : 8;
        kind = which.isFloat32() ? Kind::Float32 : Kind::Float64;
        input_type = type;
    }
    else if (isDecimal(type) && getDecimalPrecision(*type) <= 38)
    {
        set_decimal(getDecimalPrecision(*type), getDecimalScale(*type));
    }
    else if (which.isDate() || which.isDate32())
    {
        bulk_type.id = TypeId::DATE_N;
        kind = Kind::Date;
        input_type = make_intrusive<DataTypeDate32>();
    }
    else if (which.isDateTime() || which.isDateTime64())
    {
        /// A point in time for `datetimeoffset`, a local time for all other types.
        const UInt32 scale = which.isDateTime() ? 0 : std::min<UInt32>(assert_cast<const DataTypeDateTime64 &>(*type).getScale(), MAX_TIME_SCALE);
        const bool is_point_in_time = destination.id == TypeId::DATETIMEOFFSET_N;

        bulk_type.id = is_point_in_time ? TypeId::DATETIMEOFFSET_N : TypeId::DATETIME2_N;
        bulk_type.scale = static_cast<UInt8>(scale);
        kind = is_point_in_time ? Kind::DateTimeOffset : Kind::DateTime2;
        scale_multiplier = POWERS_OF_TEN[scale];
        input_type = make_intrusive<DataTypeDateTime64>(scale);
    }
    else if (which.isTime() || which.isTime64())
    {
        const UInt32 scale = which.isTime() ? 0 : std::min<UInt32>(assert_cast<const DataTypeTime64 &>(*type).getScale(), MAX_TIME_SCALE);

        bulk_type.id = TypeId::TIME_N;
        bulk_type.scale = static_cast<UInt8>(scale);
        kind = Kind::Time;
        scale_multiplier = POWERS_OF_TEN[scale];
        input_type = make_intrusive<DataTypeTime64>(scale);
    }
    else if (which.isUUID() || which.isUUID2())
    {
        bulk_type.id = TypeId::GUID;
        bulk_type.size = 16;
        kind = Kind::UUID;
        /// A `UUID2` value is converted to the layout of `UUID` by the cast to the input type.
        input_type = which.isUUID() ? type : make_intrusive<DataTypeUUID>();
    }
    else if (which.isString() || which.isFixedString() || which.isEnum() || which.isIPv4() || which.isIPv6()
        || which.isInt128() || which.isUInt128() || which.isInt256() || which.isUInt256() || isDecimal(type))
    {
        /// Apart from strings, these are the types whose values are sent as their text: SQL Server has no numbers
        /// of more than 38 digits, so such a number is for SQL Server to convert to the type of the column, or to refuse.
        const bool destination_is_binary = destination.id == TypeId::BIG_VARBINARY || destination.id == TypeId::BIG_BINARY
            || destination.id == TypeId::IMAGE || destination.id == TypeId::UDT;

        if (destination_is_binary && (which.isString() || which.isFixedString()))
        {
            /// The bytes as they are. SQL Server does not convert a character string to a binary one by itself.
            bulk_type.id = TypeId::BIG_VARBINARY;
            kind = Kind::Binary;
        }
        else
        {
            /// A string is sent in UTF-16: SQL Server converts it to the type and to the code page of the column.
            bulk_type.id = TypeId::NVARCHAR;
            bulk_type.collation = destination.collation.info ? destination.collation : default_collation;
            kind = Kind::UnicodeString;
        }

        bulk_type.size = PLP_MARKER;
        input_type = make_intrusive<DataTypeString>();
    }
    else
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Values of the type {} cannot be inserted into SQL Server (the column {}). Convert them to a type of numbers, dates or strings",
            type->getName(), backQuote(column_name));
}

void ValueWriter::writeNull(WriteBuffer & out) const
{
    if (bulk_type.isPartiallyLengthPrefixed())
        writeBinaryLittleEndian(PLP_NULL, out);
    else
        writeBinaryLittleEndian(static_cast<UInt8>(0), out);
}

void ValueWriter::write(const IColumn & column, size_t row, WriteBuffer & out)
{
    auto throw_out_of_range = [&]
    {
        throw Exception(ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
            "A value in the row {} is out of range of the SQL Server data type {} (the column {})",
            row, bulk_type.getName(), backQuote(column_name));
    };

    auto write_size = [&](size_t size)
    {
        writeBinaryLittleEndian(static_cast<UInt8>(size), out);
    };

    auto write_decimal = [&](bool negative, UInt128 magnitude)
    {
        /// A byte of the sign, then the absolute value.
        const size_t size = bulk_type.size;
        const size_t magnitude_size = size - 1;
        if (magnitude_size < sizeof(magnitude) && (magnitude >> (8 * magnitude_size)))
            throw_out_of_range();

        char data[17];
        data[0] = negative ? 0 : 1;
        storeLittleEndian(static_cast<UInt64>(magnitude), data + 1, std::min<size_t>(magnitude_size, 8));
        if (magnitude_size > 8)
            storeLittleEndian(static_cast<UInt64>(magnitude >> 64), data + 9, magnitude_size - 8);

        write_size(size);
        out.write(data, size);
    };

    switch (kind)
    {
        case Kind::UInt8:
            write_size(1);
            writeBinaryLittleEndian(assert_cast<const ColumnUInt8 &>(column).getData()[row], out);
            break;
        case Kind::Int16:
            write_size(2);
            writeBinaryLittleEndian(assert_cast<const ColumnInt16 &>(column).getData()[row], out);
            break;
        case Kind::Int32:
            write_size(4);
            writeBinaryLittleEndian(assert_cast<const ColumnInt32 &>(column).getData()[row], out);
            break;
        case Kind::Int64:
            write_size(8);
            writeBinaryLittleEndian(assert_cast<const ColumnInt64 &>(column).getData()[row], out);
            break;
        case Kind::Bit:
            write_size(1);
            writeBinaryLittleEndian(static_cast<UInt8>(assert_cast<const ColumnUInt8 &>(column).getData()[row] != 0), out);
            break;
        case Kind::Float32:
            write_size(4);
            writeBinaryLittleEndian(assert_cast<const ColumnFloat32 &>(column).getData()[row], out);
            break;
        case Kind::Float64:
            write_size(8);
            writeBinaryLittleEndian(assert_cast<const ColumnFloat64 &>(column).getData()[row], out);
            break;

        case Kind::Date:
        {
            const Int64 days = static_cast<Int64>(assert_cast<const ColumnInt32 &>(column).getData()[row]) + DAYS_FROM_YEAR_1_TO_EPOCH;
            if (days < 0 || days > MAX_DAYS_FROM_YEAR_1)
                throw_out_of_range();

            char data[3];
            storeLittleEndian(static_cast<UInt64>(days), data, 3);
            write_size(3);
            out.write(data, 3);
            break;
        }
        case Kind::Time:
        {
            const Int64 value = assert_cast<const ColumnDecimal<Time64> &>(column).getData()[row].value;
            if (value < 0 || value >= SECONDS_PER_DAY * scale_multiplier)
                throw_out_of_range();

            const size_t time_size = getTimeSize(bulk_type.scale);
            char data[5];
            storeLittleEndian(static_cast<UInt64>(value), data, time_size);
            write_size(time_size);
            out.write(data, time_size);
            break;
        }
        case Kind::DateTime2:
        case Kind::DateTimeOffset:
        {
            const Int64 value = assert_cast<const ColumnDecimal<DateTime64> &>(column).getData()[row].value;
            const Int64 seconds = floorDivide(value, scale_multiplier);
            const Int64 fraction = value - seconds * scale_multiplier;

            /// The date and the second of the day: local in the time zone, or in UTC for a point in time.
            Int64 days = 0;
            Int64 seconds_of_day = 0;
            if (kind == Kind::DateTimeOffset || time_zone_is_utc)
            {
                days = floorDivide(seconds, SECONDS_PER_DAY);
                seconds_of_day = seconds - days * SECONDS_PER_DAY;
            }
            else
            {
                days = time_zone.toDayNum(seconds).toUnderType();
                seconds_of_day = static_cast<Int64>(time_zone.toHour(seconds)) * 3600
                    + static_cast<Int64>(time_zone.toMinute(seconds)) * 60 + static_cast<Int64>(time_zone.toSecond(seconds));
            }

            days += DAYS_FROM_YEAR_1_TO_EPOCH;
            if (days < 0 || days > MAX_DAYS_FROM_YEAR_1)
                throw_out_of_range();

            const size_t time_size = getTimeSize(bulk_type.scale);
            char data[10];
            storeLittleEndian(static_cast<UInt64>(seconds_of_day * scale_multiplier + fraction), data, time_size);
            storeLittleEndian(static_cast<UInt64>(days), data + time_size, 3);

            size_t size = time_size + 3;
            if (kind == Kind::DateTimeOffset)
            {
                /// The time zone offset is zero.
                data[size] = 0;
                data[size + 1] = 0;
                size += 2;
            }

            write_size(size);
            out.write(data, size);
            break;
        }

        case Kind::UUID:
        {
            const UUID & uuid = assert_cast<const ColumnUUID &>(column).getData()[row];
            const UInt64 high = UUIDHelpers::getHighBytes(uuid);
            const UInt64 low = UUIDHelpers::getLowBytes(uuid);

            /// The first three groups are little-endian, the rest is in the order of the text representation.
            char data[16];
            unalignedStoreLittleEndian<UInt32>(data, static_cast<UInt32>(high >> 32));
            unalignedStoreLittleEndian<UInt16>(data + 4, static_cast<UInt16>(high >> 16));
            unalignedStoreLittleEndian<UInt16>(data + 6, static_cast<UInt16>(high));
            unalignedStoreBigEndian<UInt64>(data + 8, low);

            write_size(16);
            out.write(data, 16);
            break;
        }

        case Kind::Decimal32:
        {
            const Int64 value = assert_cast<const ColumnDecimal<Decimal32> &>(column).getData()[row].value;
            write_decimal(value < 0, static_cast<UInt128>(value < 0 ? -value : value));
            break;
        }
        case Kind::Decimal64:
        {
            const Int128 value = assert_cast<const ColumnDecimal<Decimal64> &>(column).getData()[row].value;
            write_decimal(value < 0, static_cast<UInt128>(value < 0 ? -value : value));
            break;
        }
        case Kind::Decimal128:
        {
            const Int128 value = assert_cast<const ColumnDecimal<Decimal128> &>(column).getData()[row].value;
            /// The absolute value is taken so that the least value does not overflow.
            write_decimal(value < 0, value < 0 ? static_cast<UInt128>(-(value + 1)) + 1 : static_cast<UInt128>(value));
            break;
        }

        case Kind::UnicodeString:
        case Kind::Binary:
        {
            const auto value = assert_cast<const ColumnString &>(column).getDataAt(row);

            const char * data = value.data();
            size_t size = value.size();
            if (kind == Kind::UnicodeString)
            {
                buffer.resize(0);
                appendUTF8AsUTF16(std::string_view(value.data(), value.size()), buffer, /* throw_on_invalid= */ true);
                data = buffer.data();
                size = buffer.size();
            }

            if (size > MAX_VALUE_SIZE)
                throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE,
                    "A value in the row {} of the column {} is too large for SQL Server: {} bytes", row, backQuote(column_name), size);

            /// The value in one chunk, and the terminating empty chunk. The total size that goes first is sent
            /// as "unknown": SQL Server does not accept a bulk load with the actual size there.
            writeBinaryLittleEndian(PLP_UNKNOWN_LENGTH, out);
            if (size)
            {
                writeBinaryLittleEndian(static_cast<UInt32>(size), out);
                out.write(data, size);
            }
            writeBinaryLittleEndian(static_cast<UInt32>(0), out);
            break;
        }
    }
}

}

}
