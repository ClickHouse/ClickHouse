#pragma once

#include <map>
#include <optional>
#include <pcg_random.hpp>
#include "config.h"

#include <Core/UUID.h>
#include <DataTypes/IDataType.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Poco/JSON/Object.h>


namespace DB
{

#if USE_AVRO

/// The cursor of an incremental refreshable view, as stored, to commit in the summary of an `append` snapshot.
struct RefreshCursorUpdate
{
    /// `Nil` for a view in a database without UUIDs: only the legacy key is written.
    UUID view_uuid;
    String cursor;
};

/// `clickhouse.refresh-cursor.<view uuid>`: each view keeps its own cursor, so several views can write to one table.
String refreshCursorSummaryKey(const UUID & view_uuid);
/// True for a per-view key and for the legacy `clickhouse.refresh-cursor`, which is not bound to a view.
bool isRefreshCursorSummaryKey(const String & key);
/// Copies all refresh cursors of the parent summary into the summary of the next snapshot.
void carryForwardRefreshCursors(Poco::JSON::Object & summary, const Poco::JSON::Object & parent_summary);
/// The cursor of the view among the refresh cursors of a summary; the legacy one only while no view has its own.
std::optional<String> selectRefreshCursor(const std::map<String, String> & cursors, const UUID & view_uuid);
/// True when the only cursor is the legacy one, so the view that owns it is unknown.
bool hasOnlyLegacyRefreshCursor(const std::map<String, String> & cursors);
/// True when there are cursors, but none that the view would resume from.
bool hasNoRefreshCursorOfView(const std::map<String, String> & cursors, const UUID & view_uuid);

/// Files the snapshot takes out of the table. A `replace` snapshot both adds and removes, and
/// the table-wide `total-*` counters only stay right if the removals are subtracted from them.
struct SnapshotRemovals
{
    Int64 data_files = 0;
    Int64 records = 0;
    Int64 files_size = 0;
    Int64 position_delete_files = 0;
    Int64 position_deletes = 0;
};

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

    enum class SnapshotOperation
    {
        Append,
        Replace,
        /// `TRUNCATE`: adds nothing and drops every row the parent snapshot held.
        Delete,
    };

    NextMetadataResult generateNextMetadata(
        FileNamesGenerator & generator,
        const Iceberg::IcebergPathFromMetadata & metadata_file_path,
        Int64 parent_snapshot_id,
        Int64 added_files,
        Int64 added_records,
        Int64 added_files_size,
        Int64 num_partitions,
        Int64 added_delete_files,
        Int64 num_deleted_rows,
        std::optional<Int64> user_defined_snapshot_id = std::nullopt,
        std::optional<Int64> user_defined_timestamp = std::nullopt,
        SnapshotOperation operation = SnapshotOperation::Append,
        /// Incremental refreshable-MV cursor to embed in the summary of an `append` snapshot (see `f_refresh_cursor`).
        const std::optional<RefreshCursorUpdate> & refresh_cursor = std::nullopt,
        const SnapshotRemovals & removals = {});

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
};

#endif

}
