#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Core/Field.h>
#include <Core/MergeTreeSerializationEnums.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationInfoSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <map>
#include <memory>
#include <set>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int INCORRECT_DATA;
}

namespace
{

constexpr size_t NUM_BUCKETS = 4;

/// A set of in-memory substreams, keyed by the substream name that a real data part would use
/// as a file name. It plays the role of the on-disk streams of a single column.
using Streams = std::map<String, String>;

DataTypePtr getMapType()
{
    return DataTypeFactory::instance().get("Map(String, UInt64)");
}

SerializationPtr getBucketedSerialization(const DataTypePtr & type)
{
    SerializationInfoSettings info_settings;
    info_settings.map_serialization_version = MergeTreeMapSerializationVersion::WITH_BUCKETS;
    return type->getSerialization(info_settings);
}

/// A `Map` column where every row has a different number of key-value pairs and the keys of a
/// single row land in several buckets in an order that is not the bucket order. Both properties
/// are needed to notice a bucket index stream that is out of sync with the bucket streams.
ColumnPtr makeTestColumn(const DataTypePtr & type, size_t num_rows)
{
    auto column = type->createColumn();
    for (size_t row = 0; row != num_rows; ++row)
    {
        Map map;
        for (size_t i = 0; i != 1 + row % 7; ++i)
            map.push_back(Tuple{"key_" + std::to_string(row) + "_" + std::to_string(i), UInt64(row * 100 + i)});
        column->insert(map);
    }
    return std::move(column);
}

Streams serializeWithBuckets(const DataTypePtr & type, const IColumn & column)
{
    std::map<String, std::unique_ptr<WriteBufferFromOwnString>> buffers;

    ISerialization::SerializeBinaryBulkSettings settings;
    settings.write_statistics = ISerialization::SerializeBinaryBulkSettings::StatisticsMode::PREFIX;
    settings.max_buckets_in_map = NUM_BUCKETS;
    settings.map_buckets_strategy = MergeTreeMapBucketsStrategy::CONSTANT;
    settings.getter = [&](const ISerialization::SubstreamPath & path) -> WriteBuffer *
    {
        auto name = ISerialization::getSubcolumnNameForStream(path);
        auto it = buffers.find(name);
        if (it == buffers.end())
            it = buffers.emplace(name, std::make_unique<WriteBufferFromOwnString>()).first;
        return it->second.get();
    };

    auto serialization = getBucketedSerialization(type);
    ISerialization::SerializeBinaryBulkStatePtr state;
    serialization->serializeBinaryBulkStatePrefix(column, settings, state);
    serialization->serializeBinaryBulkWithMultipleStreams(column, 0, column.size(), settings, state);
    serialization->serializeBinaryBulkStateSuffix(settings, state);

    Streams streams;
    for (auto & [name, buffer] : buffers)
    {
        buffer->finalize();
        streams[name] = buffer->str();
    }
    return streams;
}

/// Reads `limit` rows out of the serialized streams, `chunk_size` rows per call (all of them in one call if 0).
/// `serialization` is either the whole-column serialization or a subcolumn one.
ColumnPtr deserializeRange(
    const SerializationPtr & serialization, const DataTypePtr & column_type, const Streams & streams, size_t limit, size_t chunk_size = 0)
{
    std::map<String, std::unique_ptr<ReadBufferFromString>> buffers;

    ISerialization::DeserializeBinaryBulkSettings settings;
    settings.read_statistics = true;
    settings.getter = [&](const ISerialization::SubstreamPath & path) -> ReadBuffer *
    {
        auto name = ISerialization::getSubcolumnNameForStream(path);
        auto stream_it = streams.find(name);
        if (stream_it == streams.end())
            return nullptr;

        auto it = buffers.find(name);
        if (it == buffers.end())
            it = buffers.emplace(name, std::make_unique<ReadBufferFromString>(stream_it->second)).first;
        return it->second.get();
    };
    settings.check_stream_exists_callback = [&](const ISerialization::SubstreamPath & path)
    {
        return streams.contains(ISerialization::getSubcolumnNameForStream(path));
    };

    ISerialization::DeserializeBinaryBulkStatePtr state;
    serialization->deserializeBinaryBulkStatePrefix(settings, state, nullptr);

    auto column = column_type->createColumn();
    size_t rows_per_call = chunk_size ? chunk_size : limit;
    for (size_t requested = 0; requested < limit; requested += rows_per_call)
        serialization->deserializeBinaryBulkWithMultipleStreams(*column, rows_per_call, settings, state, nullptr);
    return std::move(column);
}

void assertColumnsEqual(const IColumn & expected, const IColumn & actual)
{
    ASSERT_EQ(expected.size(), actual.size());
    for (size_t row = 0; row != actual.size(); ++row)
        ASSERT_EQ(expected[row], actual[row]) << "at row " << row;
}

/// The whole `Map` or one of its subcolumns: each one reassembles the buckets on its own.
struct ReadTarget
{
    String name;
    DataTypePtr type;
    SerializationPtr serialization;
};

std::vector<ReadTarget> getReadTargets(const DataTypePtr & type, const std::vector<String> & subcolumns)
{
    auto serialization = getBucketedSerialization(type);
    std::vector<ReadTarget> targets{{"map", type, serialization}};
    for (const auto & subcolumn : subcolumns)
        targets.push_back({subcolumn, type->getSubcolumnType(subcolumn), type->getSubcolumnSerialization(subcolumn, serialization)});
    return targets;
}

void expectReadError(
    const SerializationPtr & serialization, const DataTypePtr & column_type, const Streams & streams, size_t limit, int code)
{
    try
    {
        deserializeRange(serialization, column_type, streams, limit);
        FAIL() << "Expected an exception with code " << code;
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), code) << e.message();
    }
}

}

/// A multi-bucket `Map` round-trips through the in-memory substreams: the `bucket_indexes` stream
/// restores the original key order across all buckets.
TEST(MapBucketedSerialization, RoundTrip)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBuckets(type, *column);

    /// More than one bucket is what makes the bucket index stream necessary in the first place.
    ASSERT_TRUE(streams.contains("bucket_indexes"));

    auto serialization = getBucketedSerialization(type);
    auto result = deserializeRange(serialization, type, streams, num_rows);
    assertColumnsEqual(*column, *result);
}

/// The same holds for the `keys` subcolumn, which reassembles the keys of all buckets on its own.
TEST(MapBucketedSerialization, ReadKeysSubcolumn)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBuckets(type, *column);

    auto keys_type = type->getSubcolumnType("keys");
    auto keys_serialization = type->getSubcolumnSerialization("keys", getBucketedSerialization(type));
    auto result = deserializeRange(keys_serialization, keys_type, streams, num_rows);

    /// Ground truth: the keys subcolumn extracted directly from the source column.
    auto expected_keys = type->getSubcolumn("keys", column);
    assertColumnsEqual(*expected_keys, *result);
}

/// Every bucket stores one size per row, so a bucket stream that ends before the others is a read error for every
/// reader of the buckets, with the `bucket_indexes` stream and without it (parts written before it existed).
TEST(MapBucketedSerialization, RejectsBucketsWithDifferentNumberOfRows)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBuckets(type, *column);

    /// A shorter bucket 1 makes the readers index past its rows, a shorter bucket 0 makes them drop rows.
    for (size_t bucket = 0; bucket != 2; ++bucket)
    {
        SCOPED_TRACE("bucket " + std::to_string(bucket));
        auto damaged = streams;
        auto sizes_stream = std::to_string(bucket) + ".size0";
        ASSERT_TRUE(damaged.contains(sizes_stream));
        ASSERT_EQ(damaged[sizes_stream].size(), sizeof(UInt64) * num_rows);
        damaged[sizes_stream].resize(sizeof(UInt64) * num_rows / 2);

        ASSERT_TRUE(damaged.contains("bucket_indexes"));
        for (const auto & target : getReadTargets(type, {"keys", "values", "size0"}))
        {
            SCOPED_TRACE(target.name);
            expectReadError(target.serialization, target.type, damaged, num_rows, ErrorCodes::CANNOT_READ_ALL_DATA);
        }

        damaged.erase("bucket_indexes");
        for (const auto & target : getReadTargets(type, {"keys", "values"}))
        {
            SCOPED_TRACE(target.name + " without bucket_indexes");
            expectReadError(target.serialization, target.type, damaged, num_rows, ErrorCodes::CANNOT_READ_ALL_DATA);
        }
    }
}

/// `bucket_indexes` holds one index per key-value pair of the buckets, so a shorter stream is a read error.
TEST(MapBucketedSerialization, RejectsTruncatedBucketIndexes)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBuckets(type, *column);

    ASSERT_TRUE(streams.contains("bucket_indexes"));
    auto & indexes = streams["bucket_indexes"];
    indexes.resize(indexes.size() / 2);

    for (const auto & target : getReadTargets(type, {"keys", "values"}))
    {
        SCOPED_TRACE(target.name);
        expectReadError(target.serialization, target.type, streams, num_rows, ErrorCodes::CANNOT_READ_ALL_DATA);
    }
}

/// Indexes that are in range and as many as the key-value pairs, but refer to a bucket of a row more times than it
/// has pairs in that row, are a read error rather than a read of the pairs of the next row.
TEST(MapBucketedSerialization, RejectsBucketIndexesThatDoNotMatchBucketSizes)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBuckets(type, *column);

    /// With 4 buckets an index is one byte.
    ASSERT_TRUE(streams.contains("bucket_indexes"));
    auto & indexes = streams["bucket_indexes"];
    const auto & offsets = assert_cast<const ColumnMap &>(*column).getNestedColumn().getOffsets();
    ASSERT_EQ(indexes.size(), offsets.back());

    /// Point all indexes of the first row whose pairs are in several buckets to the bucket of its first pair.
    bool found = false;
    for (size_t row = 0; row != num_rows && !found; ++row)
    {
        auto begin = indexes.begin() + offsets[ssize_t(row) - 1];
        auto end = indexes.begin() + offsets[ssize_t(row)];
        char first = *begin;
        if (std::any_of(begin, end, [first](char index) { return index != first; }))
        {
            std::fill(begin, end, first);
            found = true;
        }
    }
    ASSERT_TRUE(found);

    for (const auto & target : getReadTargets(type, {"keys", "values"}))
    {
        SCOPED_TRACE(target.name);
        expectReadError(target.serialization, target.type, streams, num_rows, ErrorCodes::INCORRECT_DATA);
    }
}

/// A valid read that stops at the end of the streams passes the checks: reading 20 rows 7 at a time ends with a call
/// that gets 6 rows from every stream.
TEST(MapBucketedSerialization, ReadsInChunks)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBuckets(type, *column);

    auto serialization = getBucketedSerialization(type);
    auto result = deserializeRange(serialization, type, streams, num_rows, 7);
    assertColumnsEqual(*column, *result);
}

namespace
{

SerializationPtr getBasicSerialization(const DataTypePtr & type)
{
    SerializationInfoSettings info_settings;
    info_settings.map_serialization_version = MergeTreeMapSerializationVersion::BASIC;
    return type->getSerialization(info_settings);
}

Streams serializeWithBasic(const DataTypePtr & type, const IColumn & column)
{
    std::map<String, std::unique_ptr<WriteBufferFromOwnString>> buffers;

    ISerialization::SerializeBinaryBulkSettings settings;
    settings.getter = [&](const ISerialization::SubstreamPath & path) -> WriteBuffer *
    {
        auto name = ISerialization::getSubcolumnNameForStream(path);
        auto it = buffers.find(name);
        if (it == buffers.end())
            it = buffers.emplace(name, std::make_unique<WriteBufferFromOwnString>()).first;
        return it->second.get();
    };

    auto serialization = getBasicSerialization(type);
    ISerialization::SerializeBinaryBulkStatePtr state;
    serialization->serializeBinaryBulkStatePrefix(column, settings, state);
    serialization->serializeBinaryBulkWithMultipleStreams(column, 0, column.size(), settings, state);
    serialization->serializeBinaryBulkStateSuffix(settings, state);

    Streams streams;
    for (auto & [name, buffer] : buffers)
    {
        buffer->finalize();
        streams[name] = buffer->str();
    }
    return streams;
}

ColumnPtr deserializeTrackingStreams(
    const SerializationPtr & serialization,
    const DataTypePtr & column_type,
    const Streams & streams,
    size_t limit,
    std::set<String> & accessed_streams,
    size_t chunk_size = 0)
{
    std::map<String, std::unique_ptr<ReadBufferFromString>> buffers;

    ISerialization::DeserializeBinaryBulkSettings settings;
    settings.read_statistics = true;
    settings.getter = [&](const ISerialization::SubstreamPath & path) -> ReadBuffer *
    {
        auto name = ISerialization::getSubcolumnNameForStream(path);
        auto stream_it = streams.find(name);
        if (stream_it == streams.end())
            return nullptr;
        accessed_streams.insert(name);
        auto it = buffers.find(name);
        if (it == buffers.end())
            it = buffers.emplace(name, std::make_unique<ReadBufferFromString>(stream_it->second)).first;
        return it->second.get();
    };
    settings.check_stream_exists_callback = [&](const ISerialization::SubstreamPath & path)
    {
        return streams.contains(ISerialization::getSubcolumnNameForStream(path));
    };

    ISerialization::DeserializeBinaryBulkStatePtr state;
    serialization->deserializeBinaryBulkStatePrefix(settings, state, nullptr);

    auto column = column_type->createColumn();
    size_t rows_per_call = chunk_size ? chunk_size : limit;
    for (size_t requested = 0; requested < limit; requested += rows_per_call)
        serialization->deserializeBinaryBulkWithMultipleStreams(*column, rows_per_call, settings, state, nullptr);
    return std::move(column);
}

}

/// Reading `exists_<k>` from a bucketed `Map` opens only `buckets_info` and the single bucket's
/// `size0` + `keys` streams: no `values` stream, no `bucket_indexes` stream, and no other buckets.
TEST(MapBucketedSerialization, ReadExistsSubcolumnSingleBucketNoValues)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBuckets(type, *column);
    auto map_serialization = getBucketedSerialization(type);

    for (const String & subcolumn : {"exists_key_0_0", "exists_key_13_2", "exists_absent_key"})
    {
        SCOPED_TRACE(subcolumn);
        auto sub_type = type->getSubcolumnType(subcolumn);
        auto sub_ser = type->getSubcolumnSerialization(subcolumn, map_serialization);
        std::set<String> accessed;
        auto actual = deserializeTrackingStreams(sub_ser, sub_type, streams, num_rows, accessed, /*chunk_size=*/ 7);
        auto expected = type->getSubcolumn(subcolumn, column);
        assertColumnsEqual(*expected, *actual);

        ASSERT_EQ(accessed.size(), 3u);
        ASSERT_TRUE(accessed.contains("buckets_info"));
        ASSERT_FALSE(accessed.contains("bucket_indexes"));
        size_t size_streams = 0;
        size_t key_streams = 0;
        for (const auto & s : accessed)
        {
            ASSERT_EQ(s.find("values"), String::npos) << "Unexpected values stream read: " << s;
            if (s.ends_with(".size0"))
                ++size_streams;
            if (s.ends_with(".keys"))
                ++key_streams;
        }
        ASSERT_EQ(size_streams, 1u);
        ASSERT_EQ(key_streams, 1u);
    }
}

/// Reading `exists_<k>` from a `BASIC` `Map` reads only `size0` + `keys` and never opens `values`.
TEST(MapBucketedSerialization, ReadExistsSubcolumnBasicNoValues)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBasic(type, *column);
    auto map_serialization = getBasicSerialization(type);

    for (const String & subcolumn : {"exists_key_5_0", "exists_absent"})
    {
        SCOPED_TRACE(subcolumn);
        auto sub_type = type->getSubcolumnType(subcolumn);
        auto sub_ser = type->getSubcolumnSerialization(subcolumn, map_serialization);
        std::set<String> accessed;
        auto actual = deserializeTrackingStreams(sub_ser, sub_type, streams, num_rows, accessed);
        auto expected = type->getSubcolumn(subcolumn, column);
        assertColumnsEqual(*expected, *actual);

        ASSERT_EQ(accessed, (std::set<String>{"size0", "keys"}));
    }
}

/// For float-zero keys on `WITH_BUCKETS`, `-0.0` and `+0.0` may hash to different buckets.
/// `exists_0` and `exists_-0` must read all buckets' keys without touching `values` or `bucket_indexes`
/// (key presence is order-independent), match both signs of zero, and reject truncated buckets.
TEST(MapBucketedSerialization, ReadExistsSubcolumnFloatZeroReadsAllBucketsWithoutValuesOrBucketIndexes)
{
    auto type = DataTypeFactory::instance().get("Map(Float64, String)");
    auto column = type->createColumn();
    column->insert(Map{Tuple{Float64(-0.0), String("neg_zero")}, Tuple{Float64(1.5), String("one_half")}});
    column->insert(Map{Tuple{Float64(+0.0), String("pos_zero")}});
    column->insert(Map{Tuple{Float64(2.5), String("two_half")}});
    column->insert(Map{});

    auto streams = serializeWithBuckets(type, *column);
    ColumnPtr col_ptr = std::move(column);
    auto map_serialization = getBucketedSerialization(type);

    for (const String & subcolumn : {"exists_0", "exists_-0", "exists_1.5"})
    {
        SCOPED_TRACE(subcolumn);
        auto sub_type = type->getSubcolumnType(subcolumn);
        auto sub_ser = type->getSubcolumnSerialization(subcolumn, map_serialization);
        std::set<String> accessed;
        auto actual = deserializeTrackingStreams(sub_ser, sub_type, streams, col_ptr->size(), accessed, /*chunk_size=*/ 2);
        auto expected = type->getSubcolumn(subcolumn, col_ptr);
        assertColumnsEqual(*expected, *actual);

        ASSERT_FALSE(accessed.contains("bucket_indexes"));
        for (const auto & s : accessed)
            ASSERT_EQ(s.find("values"), String::npos) << "Unexpected values stream read: " << s;
    }

    /// Truncated bucket sizes must fail with `CANNOT_READ_ALL_DATA` on multi-bucket `exists_0`.
    auto damaged = streams;
    damaged["1.size0"].resize(sizeof(UInt64) * 2);
    auto sub_type = type->getSubcolumnType("exists_0");
    auto sub_ser = type->getSubcolumnSerialization("exists_0", map_serialization);
    expectReadError(sub_ser, sub_type, damaged, col_ptr->size(), ErrorCodes::CANNOT_READ_ALL_DATA);
}

/// Enumerating streams of `exists_<k>` on a `Tuple`-keyed `Map` with a non-null `SerializationInfo`
/// must not forward the output `UInt8` `SerializationInfo` to the nested `Tuple` key serialization.
TEST(MapBucketedSerialization, EnumerateExistsSubcolumnTupleKeyWithSerializationInfo)
{
    auto type = DataTypeFactory::instance().get("Map(Tuple(Int64, String, UInt64), String)");
    auto column = type->createColumn();
    column->insert(Map{Tuple{Tuple{Int64(1), String("a"), UInt64(2)}, String("v1")}});
    auto streams = serializeWithBuckets(type, *column);

    auto map_ser = getBucketedSerialization(type);
    auto sub_type = type->getSubcolumnType("exists_(1,'a',2)");
    auto sub_ser = type->getSubcolumnSerialization("exists_(1,'a',2)", map_ser);
    auto uint8_info = sub_type->createSerializationInfo({});

    /// Initialize bucketed deserialize state so `enumerateStreams` actually delegates into `SerializationTuple`.
    std::map<String, std::unique_ptr<ReadBufferFromString>> buffers;
    ISerialization::DeserializeBinaryBulkSettings read_settings;
    read_settings.read_statistics = true;
    read_settings.getter = [&](const ISerialization::SubstreamPath & path) -> ReadBuffer *
    {
        auto name = ISerialization::getSubcolumnNameForStream(path);
        auto stream_it = streams.find(name);
        if (stream_it == streams.end())
            return nullptr;
        auto it = buffers.find(name);
        if (it == buffers.end())
            it = buffers.emplace(name, std::make_unique<ReadBufferFromString>(stream_it->second)).first;
        return it->second.get();
    };
    ISerialization::DeserializeBinaryBulkStatePtr bucketed_state;
    sub_ser->deserializeBinaryBulkStatePrefix(read_settings, bucketed_state, nullptr);

    ISerialization::EnumerateStreamsSettings enum_settings;
    ISerialization::SubstreamData data(sub_ser);
    data.type = sub_type;
    data.serialization_info = uint8_info;
    data.deserialize_state = bucketed_state;

    std::vector<String> enumerated;
    EXPECT_NO_THROW(sub_ser->enumerateStreams(
        enum_settings,
        [&](const ISerialization::SubstreamPath & path)
        {
            enumerated.push_back(ISerialization::getSubcolumnNameForStream(path));
        },
        data));
    ASSERT_GT(enumerated.size(), 1u);
    for (const auto & s : enumerated)
        ASSERT_EQ(s.find("values"), String::npos) << "Unexpected values stream enumerated: " << s;

    /// Also verify BASIC serialization (which delegates immediately into `SerializationTuple::enumerateStreams`).
    auto basic_ser = getBasicSerialization(type);
    auto basic_sub_ser = type->getSubcolumnSerialization("exists_(1,'a',2)", basic_ser);
    ISerialization::SubstreamData basic_data(basic_sub_ser);
    basic_data.type = sub_type;
    basic_data.serialization_info = uint8_info;
    enumerated.clear();
    EXPECT_NO_THROW(basic_sub_ser->enumerateStreams(
        enum_settings,
        [&](const ISerialization::SubstreamPath & path)
        {
            enumerated.push_back(ISerialization::getSubcolumnNameForStream(path));
        },
        basic_data));
    ASSERT_FALSE(enumerated.empty());
    for (const auto & s : enumerated)
        ASSERT_EQ(s.find("values"), String::npos) << "Unexpected values stream enumerated: " << s;
}

/// Mixing `exists_<k>`, `key_<k>`, `size0`, and full `Map` reads through a shared `SubstreamsCache`
/// must never poison the cache entry type or corrupt results regardless of column read order.
TEST(MapBucketedSerialization, ReadExistsSubcolumnSharedSubstreamsCacheOrders)
{
    auto type = getMapType();
    constexpr size_t num_rows = 20;
    auto column = makeTestColumn(type, num_rows);
    auto streams = serializeWithBuckets(type, *column);
    auto map_ser = getBucketedSerialization(type);

    const std::vector<std::vector<String>> read_orders = {
        {"exists_key_0_0", "key_key_0_0", "exists_key_0_1"},
        {"key_key_0_0", "exists_key_0_0", "exists_absent"},
        {"size0", "exists_key_0_0", "key_key_0_0"},
        {"map", "exists_key_0_0", "key_key_0_0"},
        {"exists_key_0_0", "map", "exists_key_0_1"},
    };

    for (const auto & order : read_orders)
    {
        std::map<String, std::unique_ptr<ReadBufferFromString>> buffers;
        ISerialization::DeserializeBinaryBulkSettings settings;
        settings.read_statistics = true;
        settings.getter = [&](const ISerialization::SubstreamPath & path) -> ReadBuffer *
        {
            auto name = ISerialization::getSubcolumnNameForStream(path);
            auto stream_it = streams.find(name);
            if (stream_it == streams.end())
                return nullptr;
            auto it = buffers.find(name);
            if (it == buffers.end())
                it = buffers.emplace(name, std::make_unique<ReadBufferFromString>(stream_it->second)).first;
            return it->second.get();
        };
        settings.check_stream_exists_callback = [&](const ISerialization::SubstreamPath & path)
        {
            return streams.contains(ISerialization::getSubcolumnNameForStream(path));
        };

        std::vector<SerializationPtr> sers;
        std::vector<DataTypePtr> types;
        std::vector<ISerialization::DeserializeBinaryBulkStatePtr> states;
        std::vector<MutableColumnPtr> cols;
        ISerialization::SubstreamsDeserializeStatesCache states_cache;

        for (const auto & target : order)
        {
            types.push_back(target == "map" ? type : type->getSubcolumnType(target));
            sers.push_back(target == "map" ? map_ser : type->getSubcolumnSerialization(target, map_ser));
            states.emplace_back();
            sers.back()->deserializeBinaryBulkStatePrefix(settings, states.back(), &states_cache);
            cols.push_back(types.back()->createColumn());
        }

        /// Simulate two consecutive range reads accumulating into the same output columns.
        for (size_t chunk : {size_t(8), size_t(12)})
        {
            ISerialization::SubstreamsCache cache;
            for (size_t i = 0; i < order.size(); ++i)
                sers[i]->deserializeBinaryBulkWithMultipleStreams(*cols[i], chunk, settings, states[i], &cache);
        }

        for (size_t i = 0; i < order.size(); ++i)
        {
            SCOPED_TRACE(order[i]);
            ColumnPtr expected = order[i] == "map" ? column : type->getSubcolumn(order[i], column);
            assertColumnsEqual(*expected, *cols[i]);
        }
    }
}
