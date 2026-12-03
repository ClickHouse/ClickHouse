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
