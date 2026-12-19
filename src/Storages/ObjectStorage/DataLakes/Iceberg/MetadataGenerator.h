#pragma once

#include <pcg_random.hpp>
#include "config.h"

#include <DataTypes/IDataType.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotSummary.h>
#include <Poco/JSON/Object.h>


namespace DB
{

#if USE_AVRO

Int32 getLastAssignedFieldId(const Poco::JSON::Object::Ptr & metadata_object);

/// Appends `metadata_file` to `metadata-log` and drops the oldest entries so that at most `max_entries` remain.
/// The table property `write.metadata.previous-versions-max` takes precedence over `max_entries`.
void appendToMetadataLog(Poco::JSON::Object::Ptr metadata_object, const String & metadata_file, Int64 timestamp, std::optional<UInt64> max_entries);

class MetadataGenerator
{
public:
    /// `metadata_previous_versions_max` bounds `metadata-log` unless the table sets `write.metadata.previous-versions-max`.
    MetadataGenerator(Poco::JSON::Object::Ptr metadata_object_, std::optional<UInt64> metadata_previous_versions_max_);

    struct NextMetadataResult
    {
        Poco::JSON::Object::Ptr snapshot = nullptr;
        /// Metadata path for the manifest list file; resolve for I/O, serialize for writing into Iceberg metadata.
        Iceberg::IcebergPathFromMetadata manifest_list_path;
    };

    NextMetadataResult generateNextMetadata(
        FileNamesGenerator & generator,
        const Iceberg::IcebergPathFromMetadata & metadata_file_path,
        Int64 parent_snapshot_id,
        Iceberg::SnapshotSummaryUpdate snapshot_summary_update,
        std::optional<Int64> user_defined_snapshot_id = std::nullopt,
        std::optional<Int64> user_defined_timestamp = std::nullopt,
        /// Incremental refreshable-MV cursor to embed in the summary of an `append` snapshot (see `f_refresh_cursor`).
        const std::optional<String> & refresh_cursor = std::nullopt);

    /// `TRUNCATE`: a `delete` snapshot which removes everything the parent snapshot holds.
    NextMetadataResult generateTruncateMetadata(
        FileNamesGenerator & generator,
        const Iceberg::IcebergPathFromMetadata & metadata_file_path,
        Int64 parent_snapshot_id);

    /// Create a manifest-only rewrite snapshot (`replace` operation) carrying `total-*` counters forward so `OPTIMIZE ... MANIFEST` is idempotent.
    NextMetadataResult generateManifestOnlySnapshot(
        FileNamesGenerator & generator,
        const Iceberg::IcebergPathFromMetadata & metadata_file_path,
        Int64 parent_snapshot_id);

    /// Callers that retry a commit generate the id once so their manifests stay valid across attempts.
    Int64 generateSnapshotId();

    void generateAddColumnMetadata(const String & column_name, DataTypePtr type);
    void generateDropColumnMetadata(const String & column_name);
    void generateModifyColumnMetadata(const String & column_name, DataTypePtr type);
    void generateRenameColumnMetadata(const String & column_name, const String & new_column_name);

private:
    Poco::JSON::Object::Ptr metadata_object;
    std::optional<UInt64> metadata_previous_versions_max;

    pcg64_fast gen;
    std::uniform_int_distribution<Int64> dis;

    Int64 getMaxSequenceNumber();
    Poco::JSON::Object::Ptr getParentSnapshot(Int64 parent_snapshot_id);
    std::optional<Iceberg::SnapshotSummaryTotals> getParentTotals(Int64 parent_snapshot_id);
    void seedMissingArrays(Int64 parent_snapshot_id);

    NextMetadataResult addSnapshot(
        FileNamesGenerator & generator,
        const Iceberg::IcebergPathFromMetadata & metadata_file_path,
        Int64 parent_snapshot_id,
        const Iceberg::SnapshotSummary & snapshot_summary,
        std::optional<Int64> user_defined_snapshot_id,
        std::optional<Int64> user_defined_timestamp,
        const std::optional<String> & refresh_cursor);
};

#endif

}
