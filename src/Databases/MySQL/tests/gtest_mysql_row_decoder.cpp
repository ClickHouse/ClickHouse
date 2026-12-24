#include <gtest/gtest.h>

#include <Columns/ColumnArray.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Core/MySQL/MySQLBinlogEvents.h>
#include <Core/MySQL/MySQLReplicationReader.h>
#include <Databases/MySQL/MySQLDDLParser.h>
#include <Databases/MySQL/MySQLRowDecoder.h>

using namespace DB;
using namespace DB::MySQLReplication;

TEST(MySQLRowDecoder, DateTimeWhichIsNotNegative)
{
    ColumnDefinition definition;
    definition.name = "d";
    definition.type = parseColumnDataType("datetime");

    ValueConverter converter(definition);
    auto column = converter.getType()->createColumn();

    /// The packed value has the sign in its first bit: the zero value of the servers and `0001-01-01 00:00:00`.
    for (const std::string_view bytes : {std::string_view("\x80\x00\x00\x00\x00", 5), std::string_view("\x80\x03\x82\x00\x00", 5)})
    {
        PayloadReader in(bytes);
        converter.insertFromBinary(*column, in, ColumnType::DateTime2, 0);
        EXPECT_TRUE(in.eof());
    }
    EXPECT_EQ(column->size(), 2);

    /// A value which is less than zero is not a value of a server.
    for (const std::string_view bytes : {std::string_view("\x00\x00\x00\x00\x00", 5), std::string_view("\x7f\xff\xff\xff\xff", 5)})
    {
        PayloadReader in(bytes);
        EXPECT_THROW(converter.insertFromBinary(*column, in, ColumnType::DateTime2, 0), Exception);
    }
}

TEST(MySQLRowDecoder, TemporalPartsOutOfTheirRanges)
{
    auto insert = [](const char * type, ColumnType binlog_type, const String & bytes)
    {
        ColumnDefinition definition;
        definition.name = "t";
        definition.type = parseColumnDataType(type);

        ValueConverter converter(definition);
        auto column = converter.getType()->createColumn();
        PayloadReader in(bytes);
        converter.insertFromBinary(*column, in, binlog_type, 0);
        EXPECT_TRUE(in.eof());
    };
    auto big_endian = [](UInt64 value, size_t bytes)
    {
        String res;
        for (size_t i = bytes; i > 0; --i)
            res += static_cast<char>(value >> (8 * (i - 1)));
        return res;
    };
    auto little_endian = [](UInt64 value, size_t bytes)
    {
        String res;
        for (size_t i = 0; i < bytes; ++i)
            res += static_cast<char>(value >> (8 * i));
        return res;
    };
    /// The forms of the binary log: the numbers with an offset in big endian, and the old form of `DATE`.
    auto date_time = [&](UInt64 year, UInt64 month, UInt64 day, UInt64 hour, UInt64 minute, UInt64 second)
    {
        return big_endian(0x8000000000ULL + (((((year * 13 + month) << 5) | day) << 17) | (hour << 12) | (minute << 6) | second), 5);
    };
    auto time = [&](UInt64 hour, UInt64 minute, UInt64 second)
    {
        return big_endian(0x800000ULL + ((hour << 12) | (minute << 6) | second), 3);
    };
    auto date = [&](UInt64 year, UInt64 month, UInt64 day)
    {
        return little_endian(day | (month << 5) | (year << 9), 3);
    };

    /// The edges of the ranges of the servers, and the dates which they store (`ALLOW_INVALID_DATES`, zero parts).
    EXPECT_NO_THROW(insert("datetime", ColumnType::DateTime2, date_time(9999, 12, 31, 23, 59, 59)));
    EXPECT_NO_THROW(insert("datetime", ColumnType::DateTime2, date_time(2024, 2, 31, 0, 0, 0)));
    EXPECT_NO_THROW(insert("datetime", ColumnType::DateTime2, date_time(2024, 0, 0, 0, 0, 0)));
    EXPECT_NO_THROW(insert("datetime(6)", ColumnType::DateTime2, date_time(2024, 1, 1, 0, 0, 0) + big_endian(999999, 3)));
    EXPECT_NO_THROW(insert("datetime(2)", ColumnType::DateTime2, date_time(2024, 1, 1, 0, 0, 0) + big_endian(99, 1)));
    EXPECT_NO_THROW(insert("datetime(3)", ColumnType::DateTime2, date_time(2024, 1, 1, 0, 0, 0) + big_endian(9990, 2)));
    EXPECT_NO_THROW(insert("time", ColumnType::Time2, time(838, 59, 59)));
    EXPECT_NO_THROW(insert("time", ColumnType::Time2, big_endian(0x800000ULL - ((838ULL << 12) | (59 << 6) | 59), 3)));
    EXPECT_NO_THROW(insert("time(6)", ColumnType::Time2, big_endian(0x800000000000ULL + 999999, 6)));
    EXPECT_NO_THROW(insert("time(6)", ColumnType::Time2, big_endian(0x800000000000ULL - 1, 6)));
    EXPECT_NO_THROW(insert("date", ColumnType::Date, date(9999, 12, 31)));
    EXPECT_NO_THROW(insert("date", ColumnType::Date, date(0, 0, 0)));
    EXPECT_NO_THROW(insert("timestamp(6)", ColumnType::Timestamp2, big_endian(1, 4) + big_endian(999999, 3)));

    /// The forms have more bits than the ranges need.
    EXPECT_THROW(insert("datetime", ColumnType::DateTime2, date_time(10000, 1, 1, 0, 0, 0)), Exception);
    EXPECT_THROW(insert("datetime", ColumnType::DateTime2, date_time(2024, 1, 1, 24, 0, 0)), Exception);
    EXPECT_THROW(insert("datetime", ColumnType::DateTime2, date_time(2024, 1, 1, 0, 60, 0)), Exception);
    EXPECT_THROW(insert("datetime", ColumnType::DateTime2, date_time(2024, 1, 1, 0, 0, 63)), Exception);
    EXPECT_THROW(insert("datetime(6)", ColumnType::DateTime2, date_time(2024, 1, 1, 0, 0, 0) + big_endian(1000000, 3)), Exception);
    EXPECT_THROW(insert("datetime(2)", ColumnType::DateTime2, date_time(2024, 1, 1, 0, 0, 0) + big_endian(100, 1)), Exception);
    EXPECT_THROW(insert("datetime(3)", ColumnType::DateTime2, date_time(2024, 1, 1, 0, 0, 0) + big_endian(10000, 2)), Exception);
    EXPECT_THROW(insert("time", ColumnType::Time2, time(839, 0, 0)), Exception);
    /// The bit above the ten bits of the hours.
    EXPECT_THROW(insert("time", ColumnType::Time2, time(1024, 0, 0)), Exception);
    EXPECT_THROW(insert("time", ColumnType::Time2, time(0, 63, 0)), Exception);
    EXPECT_THROW(insert("time", ColumnType::Time2, time(0, 0, 60)), Exception);
    EXPECT_THROW(insert("time(6)", ColumnType::Time2, big_endian(0x800000000000ULL + 1000000, 6)), Exception);
    EXPECT_THROW(insert("time(2)", ColumnType::Time2, time(1, 0, 0) + big_endian(100, 1)), Exception);
    EXPECT_THROW(insert("date", ColumnType::Date, date(2024, 13, 1)), Exception);
    EXPECT_THROW(insert("date", ColumnType::Date, date(10000, 1, 1)), Exception);
    EXPECT_THROW(insert("timestamp(6)", ColumnType::Timestamp2, big_endian(1, 4) + big_endian(1000000, 3)), Exception);
    /// The old forms: the decimal numbers hhmmss and YYYYMMDDhhmmss.
    EXPECT_NO_THROW(insert("time", ColumnType::Time, little_endian(8385959, 3)));
    EXPECT_THROW(insert("time", ColumnType::Time, little_endian(8386000, 3)), Exception);
    EXPECT_NO_THROW(insert("datetime", ColumnType::DateTime, little_endian(99991231235959ULL, 8)));
    EXPECT_THROW(insert("datetime", ColumnType::DateTime, little_endian(20241301000000ULL, 8)), Exception);
    EXPECT_THROW(insert("datetime", ColumnType::DateTime, little_endian(20240101246000ULL, 8)), Exception);
}

TEST(MySQLRowDecoder, SizeOfVector)
{
    ColumnDefinition definition;
    definition.name = "v";
    definition.type = parseColumnDataType("vector(3)");

    ValueConverter converter(definition);
    auto column = converter.getType()->createColumn();

    /// A vector of MySQL has up to as many elements as its type tells: two and three for `VECTOR(3)`.
    converter.insertFromText(*column, std::string_view("\0\0\x80\x3f\0\0\0\x40", 8));
    converter.insertFromText(*column, std::string_view("\0\0\x80\x3f\0\0\0\x40\0\0\x40\x40", 12));
    ASSERT_EQ(column->size(), 2);
    const auto & offsets = assert_cast<const ColumnArray &>(*column).getOffsets();
    EXPECT_EQ(offsets[0], 2);
    EXPECT_EQ(offsets[1], 5);

    /// More elements, or a part of an element, is a damaged value.
    const String four_elements(16, '\0');
    EXPECT_THROW(converter.insertFromText(*column, four_elements), Exception);
    EXPECT_THROW(converter.insertFromText(*column, std::string_view("\0\0\x80", 3)), Exception);
    EXPECT_EQ(column->size(), 2);
}

TEST(MySQLRowDecoder, RoundingOfFloatWithScale)
{
    auto round = [](const char * type, std::string_view text)
    {
        ColumnDefinition definition;
        definition.name = "f";
        definition.type = parseColumnDataType(type);

        ValueConverter converter(definition);
        auto column = converter.getType()->createColumn();
        converter.insertFromText(*column, text);
        return (*column)[0].safeGet<Float64>();
    };

    /// As MySQL rounds the values of `DOUBLE(M, D)`: to the nearest, to the even one of the two nearest,
    /// in the same way for the negative values.
    EXPECT_EQ(round("double(10,0)", "2.5"), 2.0);
    EXPECT_EQ(round("double(10,0)", "3.5"), 4.0);
    EXPECT_EQ(round("double(10,0)", "-2.5"), -2.0);
    EXPECT_EQ(round("double(10,0)", "-3.5"), -4.0);
    EXPECT_EQ(round("double(10,0)", "-4.5"), -4.0);
    EXPECT_EQ(round("double(10,0)", "-4.6"), -5.0);
    EXPECT_EQ(round("double(10,2)", "-1.125"), -1.12);
    EXPECT_EQ(round("double(10,2)", "1.375"), 1.38);
}

TEST(MySQLRowDecoder, FloatWithScaleInKey)
{
    ColumnDefinition definition;
    definition.name = "k";
    definition.type = parseColumnDataType("double(10,1)");
    /// The columns of a key are not nullable.
    definition.nullable = false;

    ValueConverter converter(definition);
    converter.setKeyColumn(true);
    auto column = converter.getType()->createColumn();

    /// A value of the scale of the column is kept. A value with more digits (MySQL keeps it when the scale is made
    /// smaller in place) is not rounded: two such values would be one row.
    converter.insertFromText(*column, "1.2");
    EXPECT_EQ((*column)[0].safeGet<Float64>(), 1.2);
    EXPECT_THROW(converter.insertFromText(*column, "1.21"), Exception);
    EXPECT_EQ(column->size(), 1);
}
