#pragma once

#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotSummary.h>
#include "config.h"

#if USE_AVRO

#include <Core/Field.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/FileNamesGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStateSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/MetadataGenerator.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/PersistentTableComponents.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Snapshot.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotWriter.h>
#include <Storages/PartitionCommands.h>
#include <Common/Logger.h>

#include <Poco/JSON/Object.h>

#include <optional>
#include <unordered_set>
#include <vector>

namespace DataLake
{
class ICatalog;
}

namespace DB
{

class FileNamesGenerator;
class IcebergMetadata;

namespace Iceberg
{

class AlterDropPartitionExecutor
{
public:
    AlterDropPartitionExecutor(
        const PartitionCommand & command_, const IcebergMetadata & metadata_, Table table_, String write_format_);

    void run();

private:
    struct SnapshotState
    {
        IcebergDataSnapshotPtr snapshot;
        TableStateSnapshot table_state;
        /// The catalog pointer `table_state` was read from, empty without a catalog.
        String catalog_metadata_location;
        Poco::JSON::Object::Ptr metadata_object;
        Poco::JSON::Object::Ptr partition_spec;
        Int64 partition_spec_id = 0;
        Int32 schema_id = 0;
        std::vector<String> partition_columns;
        DataTypes partition_types;
        std::vector<UInt64> truncate_widths;
    };

    struct TargetManifest
    {
        ManifestFileCacheKey manifest_key;
    };

    struct TargetManifests
    {
        std::vector<TargetManifest> fully_matched;
        std::vector<TargetManifest> partially_matched;

        [[nodiscard]] bool empty() const { return fully_matched.empty() && partially_matched.empty(); }
    };

    struct DropPlan
    {
        TargetManifests target_manifests;
        Iceberg::SnapshotSummaryUpdateDelete snapshot_summary_update;
    };

    using TargetFilePaths = std::unordered_set<String>;

    std::optional<SnapshotState> fetchSnapshotState();

    [[nodiscard]] TargetFilePaths discoverTargetFilePaths(const SnapshotState & state, const Row & target_partition) const;
    [[nodiscard]] DropPlan buildDropPlan(const SnapshotState & state, const TargetFilePaths & targets, const Row & target_partition) const;
    /// Builds the snapshot that drops the files of `plan` on top of `state` and writes its files, which it adds to
    /// `files_for_cleanup`.
    Snapshot writeSnapshot(const SnapshotState & state, const DropPlan & plan, std::vector<String> & files_for_cleanup);

    void cleanupNotCommited(std::vector<std::string> files);

    const PartitionCommand & command;
    const IcebergMetadata & metadata;
    const Table table;
    String write_format;
};

}
}

#endif
