#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeFactory.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

ColumnWithTypeAndName makeColumn(const String & type_name, const String & name, const std::vector<Field> & values)
{
    auto type = DataTypeFactory::instance().get(type_name);
    auto column = type->createColumn();
    for (const auto & value : values)
        column->insert(value);
    return {std::move(column), type, name};
}

Block makeBlock()
{
    return Block{
        /// [1, 2], NULL, [], NULL
        makeColumn("Nullable(Array(UInt8))", "a", {Array{UInt64(1), UInt64(2)}, Field(), Array{}, Field()}),
        /// [NULL, [NULL, 'x']], [], [[]], NULL
        makeColumn("Array(Nullable(Array(Nullable(String))))", "b",
            {Array{Field(), Array{Field(), String("x")}}, Array{}, Array{Array{}}, Array{Field()}}),
        /// (NULL, 1), ([3], 2), ([], 3), (NULL, 4)
        makeColumn("Tuple(x Nullable(Array(UInt8)), y UInt8)", "c",
            {Tuple{Field(), UInt64(1)}, Tuple{Array{UInt64(3)}, UInt64(2)}, Tuple{Array{}, UInt64(3)}, Tuple{Field(), UInt64(4)}}),
    };
}

}

/// The native protocol and `FORMAT Native` carry `Nullable(Array(T))` as a null map followed by the array, and read
/// the type name back through `DataTypeFactory`, which accepts it.
TEST(NullableArrayNative, Roundtrip)
{
    for (UInt64 revision : {UInt64(0), UInt64(DBMS_TCP_PROTOCOL_VERSION)})
    {
        SCOPED_TRACE(revision);
        const Block block = makeBlock();

        WriteBufferFromOwnString out;
        NativeWriter writer(out, revision, std::make_shared<const Block>(block.cloneEmpty()));
        writer.write(block);
        out.finalize();

        ReadBufferFromString in(out.str());
        NativeReader reader(in, revision);
        const Block restored = reader.read();

        ASSERT_EQ(restored.columns(), block.columns());
        ASSERT_EQ(restored.rows(), block.rows());
        for (size_t i = 0; i < block.columns(); ++i)
        {
            const auto & expected = block.getByPosition(i);
            const auto & actual = restored.getByPosition(i);
            SCOPED_TRACE(expected.name);

            EXPECT_EQ(actual.name, expected.name);
            EXPECT_TRUE(actual.type->equals(*expected.type));
            for (size_t row = 0; row < block.rows(); ++row)
            {
                SCOPED_TRACE(row);
                EXPECT_EQ(actual.column->isNullAt(row), expected.column->isNullAt(row));
                EXPECT_EQ((*actual.column)[row], (*expected.column)[row]);
            }
        }
    }
}
