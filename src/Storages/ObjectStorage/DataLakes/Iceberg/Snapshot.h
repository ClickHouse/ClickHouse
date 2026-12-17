#pragma once
#include "config.h"

#if USE_AVRO

#include <map>
#include <DataTypes/DataTypeDateTime64.h>
#include <Poco/JSON/Array.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotSummary.h>

namespace DB::Iceberg
{

struct IcebergDataSnapshot
{
    DB::ManifestFileCacheKeys manifest_list_entries;
    Int64 snapshot_id;
    Int64 schema_id_on_snapshot_commit;
    std::optional<size_t> total_rows;
    std::optional<size_t> total_bytes;
    std::optional<size_t> total_position_delete_rows;
    std::optional<size_t> total_equality_delete_rows;
    /// Opaque incremental refreshable-MV cursors from the snapshot summary, as stored, by summary key (see `selectRefreshCursor`).
    std::map<String, String> refresh_cursors;
    Poco::JSON::Array::Ptr partition_specs;
    /// The `statistics` of `metadata.json`, which hold the statistics files of all snapshots; null when absent.
    Poco::JSON::Array::Ptr statistics;
    /// `format-version` of the metadata file this snapshot was read from.
    Int32 format_version;
    /// Of the `metadata.json` that the snapshot is read from: see `IcebergSchemaProcessor::LegacySchemaScope`.
    IcebergSchemaProcessor::LegacySchemaScopePtr legacy_schema_scope;
    /// The table property `schema.name-mapping.default` of the same `metadata.json`; null when absent.
    DB::IcebergNameMappingPtr name_mapping;

    [[nodiscard]] std::optional<size_t> getTotalRows() const
    {
        if (total_rows.has_value() && total_position_delete_rows == 0 && total_equality_delete_rows == 0)
            return total_rows;
        return std::nullopt;
    }
};

using IcebergDataSnapshotPtr = std::shared_ptr<IcebergDataSnapshot>;

struct IcebergHistoryRecord
{
    Int64 snapshot_id{};
    DB::DateTime64 made_current_at{};
    Int64 parent_id{};
    bool is_current_ancestor{};
    Iceberg::IcebergPathFromMetadata manifest_list_path;
    std::optional<Iceberg::SnapshotSummary> snapshot_summary;
};

using IcebergHistory = std::vector<Iceberg::IcebergHistoryRecord>;
}

#endif
