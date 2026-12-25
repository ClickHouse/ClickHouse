#include <gtest/gtest.h>

#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationSparse.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Common/assert_cast.h>

using namespace DB;

namespace
{

/// Streams of three rows of `Nullable(Nothing)` whose null flags are 0, 1, 0.
struct StreamsWithZeroNullFlags
{
    ReadBufferFromString null_map{std::string_view("\x00\x01\x00", 3)};
    ReadBufferFromString elements{std::string_view("000")};

    ReadBuffer * get(const ISerialization::SubstreamPath & path)
    {
        for (const auto & substream : path)
            if (substream.type == ISerialization::Substream::NullMap || substream.type == ISerialization::Substream::NamedNullMap)
                return &null_map;
        return &elements;
    }
};

void expectAllNull(const ColumnUInt8 & null_map)
{
    ASSERT_EQ(null_map.size(), 3);
    for (UInt8 flag : null_map.getData())
        EXPECT_EQ(flag, 1);
}

bool isSparseOffsets(const ISerialization::SubstreamPath & path)
{
    for (const auto & substream : path)
        if (substream.type == ISerialization::Substream::SparseOffsets)
            return true;
    return false;
}

}

TEST(SerializationNullable, NothingNullSubcolumnIsNull)
{
    DataTypePtr type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>());
    auto serialization = type->getSubcolumnSerialization("null", type->getDefaultSerialization());

    StreamsWithZeroNullFlags streams;
    ISerialization::DeserializeBinaryBulkSettings settings;
    settings.getter = [&](const ISerialization::SubstreamPath & path) { return streams.get(path); };

    auto null_map = ColumnUInt8::create();
    ISerialization::DeserializeBinaryBulkStatePtr state;
    serialization->deserializeBinaryBulkStatePrefix(settings, state, nullptr);
    serialization->deserializeBinaryBulkWithMultipleStreams(*null_map, 3, settings, state, nullptr);
    expectAllNull(*null_map);
}

TEST(SerializationNullable, NothingNullSubcolumnFromCacheIsNull)
{
    DataTypePtr type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>());
    auto serialization = type->getDefaultSerialization();

    StreamsWithZeroNullFlags streams;
    ISerialization::DeserializeBinaryBulkSettings settings;
    settings.getter = [&](const ISerialization::SubstreamPath & path) { return streams.get(path); };
    ISerialization::SubstreamsCache cache;

    auto column = type->createColumn();
    ISerialization::DeserializeBinaryBulkStatePtr state;
    serialization->deserializeBinaryBulkStatePrefix(settings, state, nullptr);
    serialization->deserializeBinaryBulkWithMultipleStreams(*column, 3, settings, state, &cache);
    ASSERT_EQ(column->size(), 3);
    for (size_t i = 0; i < column->size(); ++i)
        EXPECT_TRUE(column->isNullAt(i));

    /// No stream is left, so the subcolumn can only come from the cache.
    settings.getter = [](const ISerialization::SubstreamPath &) -> ReadBuffer * { return nullptr; };
    auto null_map_serialization = type->getSubcolumnSerialization("null", serialization);
    auto null_map = ColumnUInt8::create();
    ISerialization::DeserializeBinaryBulkStatePtr null_map_state;
    null_map_serialization->deserializeBinaryBulkWithMultipleStreams(*null_map, 3, settings, null_map_state, &cache);
    expectAllNull(*null_map);
}

TEST(SerializationNullable, NothingSparseNullSubcolumnIsNull)
{
    DataTypePtr type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>());
    auto serialization = SerializationSparse::create(type->getDefaultSerialization());

    /// Row 1 is a stored value, the layout of a row whose null flag is 0.
    ColumnPtr column = ColumnSparse::create(ColumnNullable::create(ColumnNothing::create(2)), ColumnUInt64::create(1, 1), 3);

    String offsets_data;
    String elements_data;
    {
        WriteBufferFromString offsets_out(offsets_data);
        WriteBufferFromString elements_out(elements_data);
        ISerialization::SerializeBinaryBulkSettings settings;
        settings.getter = [&](const ISerialization::SubstreamPath & path) -> WriteBuffer *
        { return isSparseOffsets(path) ? &offsets_out : &elements_out; };
        ISerialization::SerializeBinaryBulkStatePtr state;
        serialization->serializeBinaryBulkStatePrefix(*column, settings, state);
        serialization->serializeBinaryBulkWithMultipleStreams(*column, 0, column->size(), settings, state);
        serialization->serializeBinaryBulkStateSuffix(settings, state);
        offsets_out.finalize();
        elements_out.finalize();
    }

    ReadBufferFromString offsets_in(offsets_data);
    ReadBufferFromString elements_in(elements_data);
    ISerialization::DeserializeBinaryBulkSettings settings;
    settings.getter = [&](const ISerialization::SubstreamPath & path) -> ReadBuffer *
    { return isSparseOffsets(path) ? &offsets_in : &elements_in; };

    auto null_map_serialization = type->getSubcolumnSerialization("null", serialization);
    auto null_map = ColumnUInt8::create();
    ISerialization::DeserializeBinaryBulkStatePtr state;
    null_map_serialization->deserializeBinaryBulkStatePrefix(settings, state, nullptr);
    null_map_serialization->deserializeBinaryBulkWithMultipleStreams(*null_map, 3, settings, state, nullptr);
    expectAllNull(*null_map);
}
