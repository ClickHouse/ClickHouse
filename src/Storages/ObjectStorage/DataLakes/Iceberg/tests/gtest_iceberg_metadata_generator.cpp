#include <gtest/gtest.h>

#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>

#if USE_AVRO

#include <Common/Exception.h>
#include <IO/CompressionMethod.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int ICEBERG_SPECIFICATION_VIOLATION;
}

namespace
{

/// Minimal V2 table metadata with all spec-optional arrays present, modelled on
/// what createEmptyMetadataFile writes for a ClickHouse-created empty table.
Poco::JSON::Object::Ptr makeMinimalV2Metadata()
{
    Poco::JSON::Object::Ptr metadata = new Poco::JSON::Object;
    metadata->set(Iceberg::f_format_version, 2);
    metadata->set(Iceberg::f_current_schema_id, 0);
    metadata->set(Iceberg::f_last_sequence_number, 0);
    metadata->set(Iceberg::f_current_snapshot_id, -1);

    metadata->set(Iceberg::f_refs, Poco::JSON::Object::Ptr(new Poco::JSON::Object));

    metadata->set(Iceberg::f_snapshots, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    metadata->set(Iceberg::f_snapshot_log, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    metadata->set(Iceberg::f_metadata_log, Poco::JSON::Array::Ptr(new Poco::JSON::Array));
    return metadata;
}

void appendSnapshot(Poco::JSON::Object::Ptr metadata, Int64 parent_snapshot_id = -1)
{
    FileNamesGenerator generator("s3://bucket/table", /*use_uuid_in_metadata=*/ false, CompressionMethod::None, "Parquet");
    generator.setVersion(1);
    MetadataGenerator(metadata, /* metadata_previous_versions_max */ std::nullopt).generateNextMetadata(
        generator,
        parent_snapshot_id,
        /*added_files=*/ 1,
        /*added_records=*/ 1,
        /*added_files_size=*/ 100,
        /*num_partitions=*/ 1,
        /*added_delete_files=*/ 0,
        /*num_deleted_rows=*/ 0);
}

/// Generate one snapshot with explicit delete-file / operation parameters and return its `operation` summary field.
String snapshotOperation(
    Poco::JSON::Object::Ptr metadata,
    Int64 added_delete_files,
    Int64 num_deleted_rows,
    MetadataGenerator::SnapshotOperation operation = MetadataGenerator::SnapshotOperation::Append)
{
    FileNamesGenerator generator("s3://bucket/table", /*use_uuid_in_metadata=*/ false, CompressionMethod::None, "Parquet");
    generator.setVersion(1);
    auto result = MetadataGenerator(metadata, /* metadata_previous_versions_max */ std::nullopt).generateNextMetadata(
        generator,
        /*parent_snapshot_id=*/ -1,
        /*added_files=*/ 1,
        /*added_records=*/ 1,
        /*added_files_size=*/ 100,
        /*num_partitions=*/ 1,
        added_delete_files,
        num_deleted_rows,
        /*user_defined_snapshot_id=*/ std::nullopt,
        /*user_defined_timestamp=*/ std::nullopt,
        operation);
    return result.snapshot->getObject(Iceberg::f_summary)->getValue<String>(Iceberg::f_operation);
}

void callManifestOnlySnapshot(Poco::JSON::Object::Ptr metadata, Int64 parent_snapshot_id)
{
    FileNamesGenerator generator("s3://bucket/table", /*use_uuid_in_metadata=*/ false, CompressionMethod::None, "Parquet");
    generator.setVersion(1);
    MetadataGenerator(metadata, /* metadata_previous_versions_max */ std::nullopt).generateManifestOnlySnapshot(generator, parent_snapshot_id);
}

}

/// A plain data append (no deleted rows) must be labelled `append`.
TEST(IcebergMetadataGenerator, AppendOperationForInsert)
{
    auto metadata = makeMinimalV2Metadata();
    EXPECT_EQ(snapshotOperation(metadata, /*added_delete_files=*/ 0, /*num_deleted_rows=*/ 0), Iceberg::f_append);
}

TEST(IcebergMetadataGenerator, RenameAfterReactivatingOlderSchema)
{
    auto metadata = Poco::JSON::Parser().parse(R"json({
        "format-version": 2,
        "last-column-id": 2,
        "current-schema-id": 0,
        "schemas": [
            {"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "type": "int", "required": true}
            ]},
            {"type": "struct", "schema-id": 1, "fields": [
                {"id": 1, "name": "id", "type": "int", "required": true},
                {"id": 2, "name": "x", "type": "int", "required": false}
            ]}
        ]
    })json").extract<Poco::JSON::Object::Ptr>();

    MetadataGenerator(metadata, std::nullopt).generateRenameColumnMetadata("id", "renamed_id");

    const auto schemas = metadata->getArray(Iceberg::f_schemas);
    ASSERT_EQ(schemas->size(), 3u);
    EXPECT_EQ(schemas->getObject(0)->getValue<Int32>(Iceberg::f_schema_id), 0);
    EXPECT_EQ(schemas->getObject(1)->getValue<Int32>(Iceberg::f_schema_id), 1);
    EXPECT_EQ(metadata->getValue<Int32>(Iceberg::f_current_schema_id), 2);
    const auto new_schema = schemas->getObject(2);
    EXPECT_EQ(new_schema->getValue<Int32>(Iceberg::f_schema_id), 2);
    const auto fields = new_schema->getArray(Iceberg::f_fields);
    ASSERT_EQ(fields->size(), 1u);
    EXPECT_EQ(fields->getObject(0)->getValue<String>(Iceberg::f_name), "renamed_id");
}

/// A merge-on-read DELETE writes position-delete files, so its snapshot must be labelled `overwrite`
/// (Iceberg spec). This is what system.iceberg_history reports and what expire_snapshots relies on.
TEST(IcebergMetadataGenerator, OverwriteOperationForDelete)
{
    auto metadata = makeMinimalV2Metadata();
    EXPECT_EQ(snapshotOperation(metadata, /*added_delete_files=*/ 1, /*num_deleted_rows=*/ 5), Iceberg::f_overwrite);
}

/// An explicit `Replace` (manifest rewrite / compaction) stays `replace` regardless of delete counters.
TEST(IcebergMetadataGenerator, ReplaceOperationIsPreserved)
{
    auto metadata = makeMinimalV2Metadata();
    EXPECT_EQ(
        snapshotOperation(
            metadata, /*added_delete_files=*/ 1, /*num_deleted_rows=*/ 5, MetadataGenerator::SnapshotOperation::Replace),
        Iceberg::f_replace);
}

/// TRUNCATE commits a metadata-only snapshot that adds nothing and removes everything, so it must be
/// labelled `delete` rather than falling through to `append` on its zeroed counters.
TEST(IcebergMetadataGenerator, DeleteOperationForTruncate)
{
    auto metadata = makeMinimalV2Metadata();
    EXPECT_EQ(
        snapshotOperation(
            metadata, /*added_delete_files=*/ 0, /*num_deleted_rows=*/ 0, MetadataGenerator::SnapshotOperation::Delete),
        Iceberg::f_delete);
}

/// snapshots / metadata-log / snapshot-log are optional per the Iceberg spec, so external
/// engines may produce empty-table metadata that omits any of them. generateNextMetadata must
/// seed snapshots and snapshot-log rather than abort: a missing snapshots throws
/// Poco::InvalidAccessException (empty Var extracted in getParentSnapshot), a missing snapshot-log
/// dereferences a null Array::Ptr (Poco::NullPointerException, "Null pointer"). metadata-log is
/// left absent by the generator; addPreviousMetadataFile writes it.
///
/// The exception is a missing `snapshots` combined with a live current snapshot: the commit
/// preserves previous table contents by locating the parent snapshot's manifest list in
/// `snapshots`, so seeding an empty list there would silently drop all previous data. Such
/// self-contradictory metadata must keep failing, with a spec-violation error.

TEST(IcebergMetadataGenerator, AppendsSnapshotWhenAllOptionalArraysPresent)
{
    auto metadata = makeMinimalV2Metadata();
    EXPECT_NO_THROW(appendSnapshot(metadata));
    EXPECT_EQ(metadata->getArray(Iceberg::f_snapshots)->size(), 1u);
}

TEST(IcebergMetadataGenerator, AppendsSnapshotWhenSnapshotsArrayMissing)
{
    auto metadata = makeMinimalV2Metadata();
    metadata->remove(Iceberg::f_snapshots);
    EXPECT_NO_THROW(appendSnapshot(metadata));
    EXPECT_EQ(metadata->getArray(Iceberg::f_snapshots)->size(), 1u);
}

TEST(IcebergMetadataGenerator, AppendsSnapshotWhenMetadataLogMissing)
{
    auto metadata = makeMinimalV2Metadata();
    metadata->remove(Iceberg::f_metadata_log);
    EXPECT_NO_THROW(appendSnapshot(metadata));
    EXPECT_FALSE(metadata->has(Iceberg::f_metadata_log));
}

TEST(IcebergMetadataGenerator, AppendsSnapshotWhenSnapshotLogMissing)
{
    auto metadata = makeMinimalV2Metadata();
    metadata->remove(Iceberg::f_snapshot_log);
    EXPECT_NO_THROW(appendSnapshot(metadata));
    EXPECT_EQ(metadata->getArray(Iceberg::f_snapshot_log)->size(), 1u);
}

TEST(IcebergMetadataGenerator, AppendsSnapshotWhenAllOptionalArraysMissing)
{
    auto metadata = makeMinimalV2Metadata();
    metadata->remove(Iceberg::f_snapshots);
    metadata->remove(Iceberg::f_metadata_log);
    metadata->remove(Iceberg::f_snapshot_log);
    EXPECT_NO_THROW(appendSnapshot(metadata));
}

TEST(IcebergMetadataGenerator, ThrowsWhenSnapshotsArrayMissingButParentSnapshotExists)
{
    auto metadata = makeMinimalV2Metadata();
    metadata->set(Iceberg::f_current_snapshot_id, 42);
    metadata->remove(Iceberg::f_snapshots);
    try
    {
        appendSnapshot(metadata, /*parent_snapshot_id=*/ 42);
        FAIL() << "Expected ICEBERG_SPECIFICATION_VIOLATION";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::ICEBERG_SPECIFICATION_VIOLATION);
    }
    EXPECT_FALSE(metadata->has(Iceberg::f_snapshots));
}

/// `refs` is optional per the Iceberg spec too, so a manifest-only rewrite (OPTIMIZE ... MANIFEST)
/// must seed it. isObject is asserted, not just the absence of a throw: it matches on the same
/// typeid(Object::Ptr) as getObject, so it also rejects seeding a raw Poco::JSON::Object pointer.
TEST(IcebergMetadataGenerator, ManifestOnlySnapshotWhenRefsMissing)
{
    auto metadata = makeMinimalV2Metadata();
    ASSERT_NO_THROW(appendSnapshot(metadata));
    ASSERT_EQ(metadata->getArray(Iceberg::f_snapshots)->size(), 1u);
    auto parent_snapshot_id
        = metadata->getArray(Iceberg::f_snapshots)->getObject(0)->getValue<Int64>(Iceberg::f_metadata_snapshot_id);

    metadata->remove(Iceberg::f_refs);
    EXPECT_NO_THROW(callManifestOnlySnapshot(metadata, parent_snapshot_id));

    EXPECT_TRUE(metadata->isObject(Iceberg::f_refs));
    ASSERT_FALSE(metadata->getObject(Iceberg::f_refs).isNull());
    ASSERT_TRUE(metadata->getObject(Iceberg::f_refs)->has(Iceberg::f_main));
    EXPECT_EQ(
        metadata->getObject(Iceberg::f_refs)->getObject(Iceberg::f_main)->getValue<Int64>(Iceberg::f_metadata_snapshot_id),
        metadata->getValue<Int64>(Iceberg::f_current_snapshot_id));
}

/// A file written by an older version lists itself last in `metadata-log`, so loading it as the base
/// must not record it a second time.
TEST(IcebergMetadataGenerator, AddPreviousMetadataFileDoesNotRepeatLegacySelfEntry)
{
    auto metadata = makeMinimalV2Metadata();
    metadata->set(Iceberg::f_last_updated_ms, Int64(1700000000000));
    Poco::JSON::Object::Ptr self_entry = new Poco::JSON::Object;
    self_entry->set(Iceberg::f_metadata_file, "s3://bucket/table/metadata/v3.metadata.json");
    self_entry->set(Iceberg::f_timestamp_ms, Int64(1700000000000));
    metadata->getArray(Iceberg::f_metadata_log)->add(self_entry);

    MetadataGenerator(metadata, /* metadata_previous_versions_max */ std::nullopt).addPreviousMetadataFile(
        Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/table/metadata/v3.metadata.json"));
    EXPECT_EQ(metadata->getArray(Iceberg::f_metadata_log)->size(), 1u);

    MetadataGenerator(metadata, /* metadata_previous_versions_max */ std::nullopt).addPreviousMetadataFile(
        Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/table/metadata/v4.metadata.json"));
    auto metadata_log = metadata->getArray(Iceberg::f_metadata_log);
    ASSERT_EQ(metadata_log->size(), 2u);
    EXPECT_EQ(metadata_log->getObject(1)->getValue<String>(Iceberg::f_metadata_file), "s3://bucket/table/metadata/v4.metadata.json");
    EXPECT_EQ(metadata_log->getObject(1)->getValue<Int64>(Iceberg::f_timestamp_ms), 1700000000000);
}

static Poco::JSON::Object::Ptr makeMetadataWithLog(size_t entries)
{
    auto metadata = makeMinimalV2Metadata();
    metadata->set(Iceberg::f_last_updated_ms, Int64(1700000000000));
    auto metadata_log = metadata->getArray(Iceberg::f_metadata_log);
    for (size_t i = 0; i < entries; ++i)
    {
        Poco::JSON::Object::Ptr entry = new Poco::JSON::Object;
        entry->set(Iceberg::f_metadata_file, "old" + std::to_string(i));
        entry->set(Iceberg::f_timestamp_ms, static_cast<Int64>(i));
        metadata_log->add(entry);
    }
    return metadata;
}

static std::vector<String> metadataLogFiles(Poco::JSON::Object::Ptr metadata)
{
    std::vector<String> files;
    auto metadata_log = metadata->getArray(Iceberg::f_metadata_log);
    for (size_t i = 0; i < metadata_log->size(); ++i)
        files.push_back(metadata_log->getObject(static_cast<UInt32>(i))->getValue<String>(Iceberg::f_metadata_file));
    return files;
}

static void addPreviousFile(Poco::JSON::Object::Ptr metadata, std::optional<UInt64> metadata_previous_versions_max)
{
    MetadataGenerator(metadata, metadata_previous_versions_max).addPreviousMetadataFile(
        Iceberg::IcebergPathFromMetadata::deserialize("s3://bucket/table/metadata/v1.metadata.json"));
}

TEST(IcebergMetadataGenerator, MetadataLogDropsOldestEntries)
{
    auto metadata = makeMetadataWithLog(5);
    addPreviousFile(metadata, /*metadata_previous_versions_max=*/ 3);
    auto files = metadataLogFiles(metadata);
    ASSERT_EQ(files.size(), 3u);
    EXPECT_EQ(files[0], "old3");
    EXPECT_EQ(files[1], "old4");
    EXPECT_NE(files[2].find("v1"), String::npos);
}

TEST(IcebergMetadataGenerator, MetadataLogDropsOneEntryAtLimit)
{
    auto metadata = makeMetadataWithLog(3);
    addPreviousFile(metadata, /*metadata_previous_versions_max=*/ 3);
    auto files = metadataLogFiles(metadata);
    ASSERT_EQ(files.size(), 3u);
    EXPECT_EQ(files[0], "old1");
    EXPECT_EQ(files[1], "old2");
    EXPECT_NE(files[2].find("v1"), String::npos);
}

TEST(IcebergMetadataGenerator, MetadataLogIsUnboundedWithoutLimit)
{
    auto metadata = makeMetadataWithLog(5);
    addPreviousFile(metadata, /*metadata_previous_versions_max=*/ std::nullopt);
    EXPECT_EQ(metadataLogFiles(metadata).size(), 6u);
}

TEST(IcebergMetadataGenerator, MetadataLogIsUnboundedWithMaxLimit)
{
    auto metadata = makeMetadataWithLog(5);
    addPreviousFile(metadata, /*metadata_previous_versions_max=*/ std::numeric_limits<UInt64>::max());
    EXPECT_EQ(metadataLogFiles(metadata).size(), 6u);
}

TEST(IcebergMetadataGenerator, MetadataLogTablePropertyTakesPrecedence)
{
    auto metadata = makeMetadataWithLog(5);
    Poco::JSON::Object::Ptr properties = new Poco::JSON::Object;
    properties->set(Iceberg::f_metadata_previous_versions_max, "2");
    metadata->set(Iceberg::f_properties, properties);
    addPreviousFile(metadata, /*metadata_previous_versions_max=*/ std::nullopt);
    auto files = metadataLogFiles(metadata);
    ASSERT_EQ(files.size(), 2u);
    EXPECT_EQ(files[0], "old4");
    EXPECT_NE(files[1].find("v1"), String::npos);
}

TEST(IcebergMetadataGenerator, MetadataLogTablePropertyKeepsAtLeastOneEntry)
{
    auto metadata = makeMetadataWithLog(5);
    Poco::JSON::Object::Ptr properties = new Poco::JSON::Object;
    properties->set(Iceberg::f_metadata_previous_versions_max, "0");
    metadata->set(Iceberg::f_properties, properties);
    addPreviousFile(metadata, /*metadata_previous_versions_max=*/ 100);
    auto files = metadataLogFiles(metadata);
    ASSERT_EQ(files.size(), 1u);
    EXPECT_NE(files[0].find("v1"), String::npos);
}

#endif
