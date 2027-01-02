#pragma once

#include "config.h"

#if USE_AVRO

#include <Core/Names.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergTableStatisticsNdv.h>
#include <Common/Logger.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

namespace DataLake
{
class ICatalog;
}

namespace DB
{
class IcebergMetadata;
class StorageObjectStorage;
struct StorageInMemoryMetadata;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;
struct DataLakeStorageSettings;
struct FormatSettings;
struct MutationCommand;
class IcebergIterator;
}

namespace DB::Iceberg
{

struct TableStateSnapshot;
using TableStateSnapshotPtr = std::shared_ptr<TableStateSnapshot>;
struct IcebergDataSnapshot;
using IcebergDataSnapshotPtr = std::shared_ptr<IcebergDataSnapshot>;
struct PersistentTableComponents;

/// `ALTER TABLE ... MATERIALIZE STATISTICS`: computes the theta sketches of the columns of `command` (all supported columns if
/// it lists none) for the latest snapshot and replaces its statistics file. No new snapshot is created.
class MaterializeStatisticsExecutor
{
public:
    MaterializeStatisticsExecutor(
        const MutationCommand & command_,
        const IcebergMetadata & metadata_,
        const StorageObjectStorage & storage_,
        ContextPtr context_,
        ObjectStoragePtr object_storage_,
        const PersistentTableComponents & components_,
        const DataLakeStorageSettings & data_lake_settings_,
        String write_format_,
        const std::optional<FormatSettings> & format_settings_,
        std::shared_ptr<DataLake::ICatalog> catalog_);

    void run();

private:
    /// The snapshot the statistics are computed for and the table state it was read with.
    struct SnapshotState
    {
        IcebergDataSnapshotPtr data_snapshot;
        TableStateSnapshotPtr table_state;
        Poco::JSON::Object::Ptr metadata_object;
        StorageMetadataPtr storage_metadata;
        Poco::JSON::Array::Ptr schema_fields;
    };

    struct SketchedColumns
    {
        Names names;
        std::vector<Int32> field_ids;
    };

    /// The ancestor `findBase` picked: its sketches unioned with those of the data files added after it are the snapshot's.
    struct Base
    {
        Int64 snapshot_id;
        Int64 sequence_number;
        /// Serialized, by field id.
        MapWithMemoryTracking<Int32, String> sketches;
    };

    void checkSupported() const;
    [[nodiscard]] SnapshotState fetchSnapshotState() const;
    [[nodiscard]] SketchedColumns resolveColumns(const SnapshotState & state) const;
    [[nodiscard]] std::optional<Base> findBase(const SnapshotState & state, const std::vector<Int32> & field_ids) const;

    [[nodiscard]] std::shared_ptr<IcebergIterator>
    createIterator(const SnapshotState & state, std::optional<Int64> added_after_sequence_number) const;
    [[nodiscard]] Pipes createSources(
        const SnapshotState & state, const Names & column_names, const std::shared_ptr<IcebergIterator> & iterator, size_t num_streams) const;
    /// The sketches of the data files of the snapshot, or only of those added after `added_after_sequence_number`.
    [[nodiscard]] VectorWithMemoryTracking<IcebergColumnSketches::Finished>
    scan(const SnapshotState & state, const Names & column_names, std::optional<Int64> added_after_sequence_number) const;

    /// False on a conflict. Drops the entry of `base_snapshot_id`, -1 for none: the snapshot's exact sketches supersede it.
    bool tryCommit(
        const SnapshotState & state, const std::vector<Int32> & field_ids, const SketchByFieldId & sketches, Int64 base_snapshot_id);

    const MutationCommand & command;
    const IcebergMetadata & metadata;
    const StorageObjectStorage & storage;
    ContextPtr context;
    ObjectStoragePtr object_storage;
    const PersistentTableComponents & components;
    const DataLakeStorageSettings & data_lake_settings;
    String write_format;
    const std::optional<FormatSettings> & format_settings;
    std::shared_ptr<DataLake::ICatalog> catalog;
    LoggerPtr log;
};

}

#endif
