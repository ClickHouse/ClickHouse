#include <Columns/ColumnNothing.h>
#include <Core/Field.h>
#include <DataTypes/Serializations/SerializationNothing.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <gtest/gtest.h>

using namespace DB;

TEST(SerializationNothing, SingleValueBinary)
{
    auto serialization = SerializationNothing::create();
    FormatSettings settings;

    WriteBufferFromOwnString out;
    serialization->serializeBinary(Field(), out, settings);
    auto column = ColumnNothing::create(1);
    serialization->serializeBinary(*column, 0, out, settings);
    EXPECT_TRUE(out.str().empty());

    ReadBufferFromString in(std::string_view("x"));
    Field field = UInt64(1);
    serialization->deserializeBinary(field, in, settings);
    EXPECT_TRUE(field.isNull());
    serialization->deserializeBinary(*column, in, settings);
    EXPECT_EQ(column->size(), 2u);
    EXPECT_EQ(in.count(), 0u);
}
