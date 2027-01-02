#include "config.h"

#include <IO/ReadBufferFromMemory.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <gtest/gtest.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeTableStateSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergDataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStateSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceDataObjectInfo.h>
#include <Core/ProtocolDefines.h>

#include <algorithm>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int ATTEMPT_TO_READ_AFTER_EOF;
}

namespace
{
std::vector<Iceberg::TableStateSnapshot> example_iceberg_states = {
    Iceberg::TableStateSnapshot{
        .metadata_file_path = "abacaba",
        .metadata_version = std::numeric_limits<Int32>::min(),
        .schema_id = std::numeric_limits<Int32>::max(),
        .snapshot_id = std::optional{std::numeric_limits<Int64>::max()},
    },
    Iceberg::TableStateSnapshot{
        .metadata_file_path = "",
        .metadata_version = 0,
        .schema_id = std::numeric_limits<Int32>::max(),
        .snapshot_id = std::nullopt,
    },
};

String serializeIcebergObjectInfo(const Iceberg::IcebergObjectSerializableInfo & info)
{
    String data;
    {
        WriteBufferFromString write_buffer{data};
        info.serializeForClusterFunctionProtocol(write_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);
    }
    return data;
}

/// The offset of a count in `serialized`: the first byte that differs in `serialized_with_one_more_element`, which is the
/// same info with one more element in the counted collection. The count is found this way, and not by its distance from
/// the end of the data, so that it does not matter what is written after the collection.
size_t getOffsetOfCount(const String & serialized, const String & serialized_with_one_more_element)
{
    return static_cast<size_t>(std::ranges::mismatch(serialized, serialized_with_one_more_element).in1 - serialized.begin());
}

/// `serialized` up to the count at `count_offset`, then a huge count, and the end of the data right after it.
String replaceCountWithHugeOneAndTruncate(const String & serialized, size_t count_offset)
{
    String malformed = serialized.substr(0, count_offset);
    {
        WriteBufferFromString write_buffer{malformed, AppendModeTag{}};
        writeVarUInt(UInt64(1) << 40, write_buffer);
    }
    return malformed;
}
}

TEST(DatalakeStateSerde, IcebergStateSerde)
{

    for (const auto & iceberg_state : example_iceberg_states)
    {
        String str;
        {
            WriteBufferFromString write_buffer{str};
            iceberg_state.serialize(write_buffer);
        }
        ReadBufferFromMemory read_buffer(str) ;
        Iceberg::TableStateSnapshot serde_state = Iceberg::TableStateSnapshot::deserialize(read_buffer, DATA_LAKE_TABLE_STATE_SNAPSHOT_PROTOCOL_VERSION);
        ASSERT_TRUE(read_buffer.eof());
        ASSERT_EQ(iceberg_state, serde_state);
    }
}


TEST(DatalakeStateSerde, DataLakeStateSerde)
{

    for (const auto & iceberg_state : example_iceberg_states)
    {
        DataLakeTableStateSnapshot initial_state = iceberg_state;
        String str;
        {
            WriteBufferFromString write_buffer{str};
            serializeDataLakeTableStateSnapshot(initial_state, write_buffer);
        }
        ReadBufferFromMemory read_buffer(str);
        DataLakeTableStateSnapshot serde_state = deserializeDataLakeTableStateSnapshot(read_buffer);
        ASSERT_TRUE(read_buffer.eof());
        ASSERT_EQ(initial_state, serde_state);
    }
}


TEST(DatalakeStateSerde, IcebergObjectSerializableInfoRoundTrip)
{
    Iceberg::IcebergObjectSerializableInfo info;
    info.data_object_file_path_key = DB::Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/path/to/file.parquet");
    info.underlying_format_read_schema_id = 42;
    info.schema_id_relevant_to_iterator = 7;
    info.sequence_number = 123456;
    info.file_format = "PARQUET";
    info.position_deletes_objects = {{"s3://bucket/deletes/pos1.parquet", "PARQUET", "s3://bucket/path/to/file.parquet", 0}};
    info.deletion_vector = Iceberg::DeletionVectorObject{"s3://bucket/deletes/dv.puffin", 123, 456};
    info.equality_deletes_objects = {{"s3://bucket/deletes/eq1.parquet", "PARQUET", std::vector<Int32>{1, 2, 3}, 42}};
    info.record_count = 100500;
    info.file_size_in_bytes = 999888777;
    info.identity_partition_columns = {
        /// A nested field, whose value may land in the flattened leaf, the intermediate tuple or the
        /// root tuple, so it carries three sites with 2, 1 and 0 remaining segments.
        Iceberg::IdentityPartitionColumn{
            "s.t.c",
            {{"s.t.c", Names{}}, {"s.t", Names{"c"}}, {"s", Names{"t", "c"}}},
            Field("x")},
        /// A top-level field: one whole-column site.
        Iceberg::IdentityPartitionColumn{"n", {{"n", Names{}}}, Field(UInt64(42))},
    };

    String str;
    {
        WriteBufferFromString write_buffer{str};
        info.serializeForClusterFunctionProtocol(write_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);
    }
    ReadBufferFromMemory read_buffer(str.data(), str.size());
    Iceberg::IcebergObjectSerializableInfo deserialized;
    deserialized.deserializeForClusterFunctionProtocol(read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);

    ASSERT_TRUE(read_buffer.eof());
    ASSERT_EQ(deserialized.data_object_file_path_key, info.data_object_file_path_key);
    ASSERT_EQ(deserialized.underlying_format_read_schema_id, info.underlying_format_read_schema_id);
    ASSERT_EQ(deserialized.schema_id_relevant_to_iterator, info.schema_id_relevant_to_iterator);
    ASSERT_EQ(deserialized.sequence_number, info.sequence_number);
    ASSERT_EQ(deserialized.file_format, info.file_format);
    ASSERT_EQ(deserialized.position_deletes_objects.size(), 1);
    ASSERT_TRUE(deserialized.deletion_vector.has_value());
    ASSERT_EQ(deserialized.deletion_vector->file_path, "s3://bucket/deletes/dv.puffin");
    ASSERT_EQ(deserialized.deletion_vector->content_offset, 123);
    ASSERT_EQ(deserialized.deletion_vector->content_size_in_bytes, 456);
    ASSERT_EQ(deserialized.equality_deletes_objects.size(), 1);
    ASSERT_TRUE(deserialized.record_count.has_value());
    ASSERT_EQ(*deserialized.record_count, 100500);
    ASSERT_TRUE(deserialized.file_size_in_bytes.has_value());
    ASSERT_EQ(*deserialized.file_size_in_bytes, 999888777);

    ASSERT_EQ(deserialized.identity_partition_columns.size(), 2);
    for (size_t i = 0; i != info.identity_partition_columns.size(); ++i)
    {
        const auto & expected = info.identity_partition_columns[i];
        const auto & actual = deserialized.identity_partition_columns[i];
        ASSERT_EQ(actual.name, expected.name);
        ASSERT_EQ(actual.value, expected.value);
        ASSERT_EQ(actual.injection_sites, expected.injection_sites);
    }
}


TEST(DatalakeStateSerde, IcebergObjectSerializableInfoWithoutFileStats)
{
    Iceberg::IcebergObjectSerializableInfo info;
    info.data_object_file_path_key = DB::Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/path/to/file.parquet");
    info.underlying_format_read_schema_id = 1;
    info.schema_id_relevant_to_iterator = 1;
    info.sequence_number = 0;
    info.file_format = "PARQUET";
    info.record_count = 42;
    info.file_size_in_bytes = 1024;

    /// Serialize at protocol version 5 (before file stats were added)
    String str;
    {
        WriteBufferFromString write_buffer{str};
        info.serializeForClusterFunctionProtocol(write_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_EXCLUDED_ROWS);
    }

    /// Deserialize at protocol version 5 — the new fields should be absent
    ReadBufferFromMemory read_buffer(str.data(), str.size());
    Iceberg::IcebergObjectSerializableInfo deserialized;
    deserialized.deserializeForClusterFunctionProtocol(read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_EXCLUDED_ROWS);

    ASSERT_TRUE(read_buffer.eof());
    ASSERT_EQ(deserialized.data_object_file_path_key, info.data_object_file_path_key);
    ASSERT_FALSE(deserialized.record_count.has_value());
    ASSERT_FALSE(deserialized.file_size_in_bytes.has_value());
}


TEST(DatalakeStateSerde, IcebergObjectSerializableInfoIdentityPartitionColumnsWithoutPaths)
{
    Iceberg::IcebergObjectSerializableInfo info;
    info.data_object_file_path_key = DB::Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/path/to/file.parquet");
    info.underlying_format_read_schema_id = 1;
    info.schema_id_relevant_to_iterator = 1;
    info.sequence_number = 0;
    info.file_format = "PARQUET";
    info.identity_partition_columns = {
        Iceberg::IdentityPartitionColumn{"s.c", {{"s.c", Names{}}, {"s", Names{"c"}}}, Field("x")},
        Iceberg::IdentityPartitionColumn{"n", {{"n", Names{}}}, Field(UInt64(42))},
    };

    /// Serialize at protocol version 10, before the injection sites were added.
    String str;
    {
        WriteBufferFromString write_buffer{str};
        info.serializeForClusterFunctionProtocol(write_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_CDC_READING);
    }
    ReadBufferFromMemory read_buffer(str.data(), str.size());
    Iceberg::IcebergObjectSerializableInfo deserialized;
    deserialized.deserializeForClusterFunctionProtocol(read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_CDC_READING);

    ASSERT_TRUE(read_buffer.eof());
    ASSERT_EQ(deserialized.identity_partition_columns.size(), 2);
    /// Names and values survive, and every entry carries exactly the whole-column site the old
    /// protocol describes implicitly, so such a read still injects top-level values.
    ASSERT_EQ(deserialized.identity_partition_columns[0].name, "s.c");
    ASSERT_EQ(deserialized.identity_partition_columns[0].value, Field("x"));
    ASSERT_EQ(
        deserialized.identity_partition_columns[0].injection_sites,
        (std::vector<std::pair<String, Names>>{{"s.c", Names{}}}));
    ASSERT_EQ(deserialized.identity_partition_columns[1].name, "n");
    ASSERT_EQ(deserialized.identity_partition_columns[1].value, Field(UInt64(42)));
    ASSERT_EQ(
        deserialized.identity_partition_columns[1].injection_sites,
        (std::vector<std::pair<String, Names>>{{"n", Names{}}}));
}


TEST(DatalakeStateSerde, IcebergObjectSerializableInfoAmbiguousColumnOmittedWithoutPaths)
{
    Iceberg::IcebergObjectSerializableInfo info;
    info.data_object_file_path_key = DB::Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/path/to/file.parquet");
    info.underlying_format_read_schema_id = 1;
    info.schema_id_relevant_to_iterator = 1;
    info.sequence_number = 0;
    info.file_format = "PARQUET";
    info.identity_partition_columns = {
        Iceberg::IdentityPartitionColumn{"s.c", {{"s.c", Names{}}, {"s", Names{"c"}}}, Field("x")},
        /// A field whose joined name the schema does not identify: no whole-column site, so the older
        /// layout cannot describe it.
        Iceberg::IdentityPartitionColumn{"s.a.b", {{"s", Names{"a.b"}}}, Field(UInt64(7))},
    };

    String str;
    {
        WriteBufferFromString write_buffer{str};
        info.serializeForClusterFunctionProtocol(write_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_CDC_READING);
    }
    ReadBufferFromMemory read_buffer(str.data(), str.size());
    Iceberg::IcebergObjectSerializableInfo deserialized;
    deserialized.deserializeForClusterFunctionProtocol(read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_ICEBERG_CDC_READING);

    ASSERT_TRUE(read_buffer.eof());
    ASSERT_EQ(deserialized.identity_partition_columns.size(), 1);
    ASSERT_EQ(deserialized.identity_partition_columns[0].name, "s.c");
    ASSERT_EQ(deserialized.identity_partition_columns[0].value, Field("x"));
    ASSERT_EQ(
        deserialized.identity_partition_columns[0].injection_sites,
        (std::vector<std::pair<String, Names>>{{"s.c", Names{}}}));
}


TEST(DatalakeStateSerde, IcebergObjectSerializableInfoTruncatedInjectionSites)
{
    Iceberg::IcebergObjectSerializableInfo info;
    info.data_object_file_path_key = DB::Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/path/to/file.parquet");
    info.underlying_format_read_schema_id = 1;
    info.schema_id_relevant_to_iterator = 1;
    info.sequence_number = 0;
    info.file_format = "PARQUET";
    info.identity_partition_columns = {Iceberg::IdentityPartitionColumn{"s.c", {{"s", Names{"c"}}}, Field("x")}};

    /// The sites of the column are: count 1, "s", segment count 1, "c".
    const String valid = serializeIcebergObjectInfo(info);

    auto with_one_more_site = info;
    with_one_more_site.identity_partition_columns[0].injection_sites.emplace_back("t", Names{});
    auto with_one_more_segment = info;
    with_one_more_segment.identity_partition_columns[0].injection_sites[0].second.push_back("d");

    /// Replace the site count, then the segment count, with a huge count, and end the data right after it.
    for (const auto & with_one_more_element : {with_one_more_site, with_one_more_segment})
    {
        const size_t count_offset = getOffsetOfCount(valid, serializeIcebergObjectInfo(with_one_more_element));
        ASSERT_LT(count_offset, valid.size());
        ASSERT_EQ(valid[count_offset], 1);

        const String malformed = replaceCountWithHugeOneAndTruncate(valid, count_offset);
        ReadBufferFromMemory read_buffer(malformed.data(), malformed.size());
        Iceberg::IcebergObjectSerializableInfo deserialized;
        ASSERT_THROW(deserialized.deserializeForClusterFunctionProtocol(read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION), Exception);
    }
}


TEST(DatalakeStateSerde, IcebergObjectSerializableInfoTruncatedOuterCounts)
{
    Iceberg::IcebergObjectSerializableInfo info;
    info.data_object_file_path_key = DB::Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/path/to/file.parquet");
    info.underlying_format_read_schema_id = 1;
    info.schema_id_relevant_to_iterator = 1;
    info.sequence_number = 0;
    info.file_format = "PARQUET";

    /// No position deletes, no equality deletes, no identity partition columns: each of the three counts is zero.
    const String valid = serializeIcebergObjectInfo(info);

    auto with_position_delete = info;
    with_position_delete.position_deletes_objects.emplace_back();
    auto with_equality_delete = info;
    with_equality_delete.equality_deletes_objects.emplace_back();
    auto with_identity_partition_column = info;
    with_identity_partition_column.identity_partition_columns = {Iceberg::IdentityPartitionColumn{"c", {{"c", Names{}}}, Field("x")}};

    /// Replace each of the three counts with a huge count, and end the data right after it: the read fails at the end of
    /// the data, before it allocates anything for the count.
    for (const auto & with_one_more_element : {with_position_delete, with_equality_delete, with_identity_partition_column})
    {
        const size_t count_offset = getOffsetOfCount(valid, serializeIcebergObjectInfo(with_one_more_element));
        ASSERT_LT(count_offset, valid.size());
        ASSERT_EQ(valid[count_offset], 0);

        const String malformed = replaceCountWithHugeOneAndTruncate(valid, count_offset);
        ReadBufferFromMemory read_buffer(malformed.data(), malformed.size());
        Iceberg::IcebergObjectSerializableInfo deserialized;
        try
        {
            deserialized.deserializeForClusterFunctionProtocol(read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);
            FAIL() << "No exception for the count at offset " << count_offset;
        }
        catch (const Exception & e)
        {
            ASSERT_EQ(e.code(), ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF) << e.message();
        }
    }
}


TEST(DatalakeStateSerde, IcebergObjectSerializableInfoNulloptFileStats)
{
    /// Test round-trip when the fields are explicitly nullopt
    Iceberg::IcebergObjectSerializableInfo info;
    info.data_object_file_path_key = DB::Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/path/to/file.parquet");
    info.underlying_format_read_schema_id = 1;
    info.schema_id_relevant_to_iterator = 1;
    info.sequence_number = 0;
    info.file_format = "PARQUET";
    info.record_count = std::nullopt;
    info.file_size_in_bytes = std::nullopt;

    String str;
    {
        WriteBufferFromString write_buffer{str};
        info.serializeForClusterFunctionProtocol(write_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);
    }
    ReadBufferFromMemory read_buffer(str.data(), str.size());
    Iceberg::IcebergObjectSerializableInfo deserialized;
    deserialized.deserializeForClusterFunctionProtocol(read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);

    ASSERT_TRUE(read_buffer.eof());
    ASSERT_FALSE(deserialized.record_count.has_value());
    ASSERT_FALSE(deserialized.file_size_in_bytes.has_value());
}

#if USE_LANCE
namespace
{
Lance::TableStateSnapshot makeLanceSnapshot(UInt64 version, UInt8 seed = 1)
{
    Lance::TableStateSnapshot snapshot;
    snapshot.version = version;
    snapshot.manifest_id.fill(seed);
    snapshot.manifest_size = 4096;
    snapshot.manifest_sha256.fill(seed + 1);
    return snapshot;
}
}

TEST(DatalakeStateSerde, LanceObjectSerializableInfoRoundTrip)
{
    Lance::LanceObjectSerializableInfo info;
    info.snapshot = makeLanceSnapshot(7);
    info.fragment_ids = {1, 3, 5, 8};
    info.pack_index = 2;
    info.pack_count = 4;

    String str;
    {
        WriteBufferFromString write_buffer{str};
        info.serializeForClusterFunctionProtocol(write_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);
    }
    ReadBufferFromMemory read_buffer(str.data(), str.size());
    Lance::LanceObjectSerializableInfo deserialized;
    deserialized.deserializeForClusterFunctionProtocol(read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);

    ASSERT_TRUE(read_buffer.eof());
    ASSERT_EQ(deserialized.snapshot, info.snapshot);
    ASSERT_EQ(deserialized.fragment_ids, info.fragment_ids);
    ASSERT_EQ(deserialized.pack_index, info.pack_index);
    ASSERT_EQ(deserialized.pack_count, info.pack_count);
}

TEST(DatalakeStateSerde, LanceObjectSerializableInfoEmptyFragments)
{
    Lance::LanceObjectSerializableInfo info;
    info.snapshot = makeLanceSnapshot(1);
    info.fragment_ids = {};
    info.pack_index = 0;
    info.pack_count = 1;

    String str;
    {
        WriteBufferFromString write_buffer{str};
        info.serializeForClusterFunctionProtocol(write_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);
    }
    ReadBufferFromMemory read_buffer(str.data(), str.size());
    Lance::LanceObjectSerializableInfo deserialized;
    deserialized.deserializeForClusterFunctionProtocol(
        read_buffer, DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION);

    ASSERT_TRUE(read_buffer.eof());
    ASSERT_EQ(deserialized.snapshot, info.snapshot);
    ASSERT_TRUE(deserialized.fragment_ids.empty());
    ASSERT_EQ(deserialized.pack_count, 1u);
}

TEST(DatalakeStateSerde, LanceObjectSerializableInfoRejectsVersionOnlyProtocol)
{
    Lance::LanceObjectSerializableInfo info;
    info.snapshot = makeLanceSnapshot(1);

    String str;
    WriteBufferFromString write_buffer{str};
    EXPECT_THROW(
        info.serializeForClusterFunctionProtocol(
            write_buffer,
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION_WITH_LANCE_METADATA),
        Exception);
}

TEST(DatalakeStateSerde, LanceObjectSerializableInfoRejectsInvalidPack)
{
    Lance::LanceObjectSerializableInfo info;
    info.snapshot = makeLanceSnapshot(1);
    info.pack_index = 1;
    info.pack_count = 1;

    String str;
    {
        WriteBufferFromString write_buffer{str};
        info.snapshot.serialize(write_buffer);
        writeVarUInt(0, write_buffer);
        writeVarUInt(1, write_buffer);
        writeVarUInt(1, write_buffer);
    }
    ReadBufferFromMemory read_buffer(str.data(), str.size());
    Lance::LanceObjectSerializableInfo deserialized;
    EXPECT_THROW(
        deserialized.deserializeForClusterFunctionProtocol(
            read_buffer,
            DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION),
        Exception);
}

TEST(DatalakeStateSerde, LanceDatasetObjectInfoFromSerializableInfo)
{
    Lance::LanceObjectSerializableInfo info;
    info.snapshot = makeLanceSnapshot(9);
    info.fragment_ids = {10, 20};
    info.pack_index = 1;
    info.pack_count = 3;

    auto object = std::make_shared<LanceDatasetObjectInfo>(RelativePathWithMetadata{"s3://b/ds.lance#v9/pack1_f10"}, info);
    ASSERT_EQ(object->snapshot.version, 9u);
    ASSERT_EQ(object->fragment_ids, info.fragment_ids);
    ASSERT_FALSE(static_cast<bool>(object->dataset));
    ASSERT_EQ(object->pack_index, 1u);
    ASSERT_EQ(object->pack_count, 3u);
    ASSERT_EQ(object->getPathForVirtualColumns(), "s3://b/ds.lance");
    ASSERT_EQ(object->getFileNameForVirtualColumns(), "ds.lance");

    auto round_trip = object->toSerializableInfo();
    ASSERT_EQ(round_trip.snapshot, info.snapshot);
    ASSERT_EQ(round_trip.fragment_ids, info.fragment_ids);
}
#endif

#if USE_AVRO
TEST(DatalakeStateSerde, PaimonStateSerde)
{
    for (const auto & index_manifest : {std::optional<String>{}, std::optional<String>{"index-manifest-1"}})
    {
        DataLakeTableStateSnapshot initial_state
            = Paimon::TableStateSnapshot(3, 1, "base", "delta", "COMPACT", 42, 10, 2, std::nullopt, 7, index_manifest);
        String str;
        {
            WriteBufferFromString write_buffer{str};
            serializeDataLakeTableStateSnapshot(initial_state, write_buffer);
        }
        ReadBufferFromMemory read_buffer(str);
        DataLakeTableStateSnapshot serde_state = deserializeDataLakeTableStateSnapshot(read_buffer);
        ASSERT_TRUE(read_buffer.eof());
        ASSERT_EQ(initial_state, serde_state);
        ASSERT_EQ(std::get<Paimon::TableStateSnapshot>(serde_state).index_manifest, index_manifest);
    }
}
#endif
