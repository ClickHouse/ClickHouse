#pragma once

#include "config.h"

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Interpreters/Context_fwd.h>
#include <Core/Types.h>
#include <Common/CacheBase.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaLakeTableStateSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/ITableChanges.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/ITableSnapshot.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <optional>

namespace DeltaLake
{
class NativeTableSnapshot;
class TableSnapshot;
using TableSnapshotPtr = std::shared_ptr<TableSnapshot>;
}

namespace DB
{

class DeltaLakeMetadataDeltaKernel final : public IDataLakeMetadata
{
public:
    static constexpr auto name = "DeltaLake";
    using SnapshotVersion = UInt64;

    const char * getName() const override { return name; }

    DeltaLakeMetadataDeltaKernel(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationWeakPtr configuration_);

    bool supportsUpdate() const override { return true; }

    bool supportsWrites() const override { return true; }

    void update(const ContextPtr & context) override;

    NamesAndTypesList getTableSchema(ContextPtr local_context) const override;

    std::optional<DataLakeTableStateSnapshot> getTableStateSnapshot(ContextPtr) const override;
    std::unique_ptr<StorageInMemoryMetadata> buildStorageMetadataFromState(const DataLakeTableStateSnapshot &, ContextPtr) const override;
    bool shouldReloadSchemaForConsistency(ContextPtr) const override;

    ReadFromFormatInfo prepareReadingFromFormat(
        const Strings & requested_columns,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context,
        bool supports_subset_of_columns,
        bool supports_tuple_elements) override;

    bool operator ==(const IDataLakeMetadata &) const override;

    void modifyFormatSettings(FormatSettings & format_settings, const Context &) const override;

    static DataLakeMetadataPtr create(
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationWeakPtr configuration,
        ContextPtr /*local_context*/)
    {
        return std::make_unique<DeltaLakeMetadataDeltaKernel>(object_storage_, configuration);
    }

    static bool supportsTotalRows(ContextPtr, ObjectStorageType) { return true; }

    static bool supportsTotalBytes(ContextPtr, ObjectStorageType) { return true; }

    /// CREATE TABLE entry point: validate the declared columns, write commit 0
    /// (fresh) or attach to an existing `_delta_log`, and register the table in the catalog when present.
    static void createInitial(
        const ObjectStoragePtr & object_storage,
        const StorageObjectStorageConfigurationWeakPtr & configuration,
        const ContextPtr & local_context,
        const std::optional<ColumnsDescription> & columns,
        ASTPtr partition_by,
        ASTPtr order_by,
        bool if_not_exists,
        std::shared_ptr<DataLake::ICatalog> catalog,
        const StorageID & table_id_);

    std::optional<size_t> totalRows(ContextPtr, const std::optional<DataLakeTableStateSnapshot> &) const override;

    std::optional<size_t> totalBytes(ContextPtr) const override;

    ObjectIterator iterate(
        const ActionsDAG * filter_dag,
        FileProgressCallback callback,
        size_t list_batch_size,
        StorageMetadataPtr storage_metadata_snapshot,

        ContextPtr context) const override;

    DeltaLake::KernelHelperPtr getKernelHelper() const { return kernel_helper; }

    SinkToStoragePtr write(
        SharedHeader sample_block,
        StorageMetadataPtr metadata_snapshot,
        const StorageID & table_id,
        ObjectStoragePtr object_storage_,
        StorageObjectStorageConfigurationPtr configuration,
        const std::optional<FormatSettings> & format_settings,
        ContextPtr context,
        std::shared_ptr<DataLake::ICatalog> catalog) override;

private:
    /// The kernel cache holds `TableSnapshot`, whose load state `resolveLatestSnapshot` inspects.
    using KernelTableSnapshotCache = CacheBase<SnapshotVersion, DeltaLake::TableSnapshot>;
    using NativeTableSnapshotCache = CacheBase<SnapshotVersion, DeltaLake::ITableSnapshot>;

    const LoggerPtr log;
    const DeltaLake::KernelHelperPtr kernel_helper;
    const ObjectStoragePtr object_storage;
    const std::string format_name;

    /// The snapshots which read the log with delta-kernel-rs, and the ones which read it natively
    /// (see `enable_delta_lake_native_metadata_reader`).
    mutable KernelTableSnapshotCache snapshots TSA_GUARDED_BY(snapshots_mutex);
    mutable NativeTableSnapshotCache native_snapshots TSA_GUARDED_BY(snapshots_mutex);
    mutable std::mutex snapshots_mutex;
    mutable std::optional<SnapshotVersion> latest_snapshot_version;
    /// The Delta table identity of the published "latest" resolution; the cached snapshots belong to it.
    mutable std::optional<std::string> latest_table_id TSA_GUARDED_BY(snapshots_mutex);
    /// "Latest" resolutions are numbered in the order they start; only one which started after the
    /// published one may publish (see `resolveLatestSnapshot`).
    mutable UInt64 latest_resolutions_started TSA_GUARDED_BY(snapshots_mutex) = 0;
    mutable UInt64 latest_published_resolution TSA_GUARDED_BY(snapshots_mutex) = 0;
    /// The "latest" resolution in flight.
    struct LatestSnapshotInFlight
    {
        DeltaLake::TableSnapshotPtr snapshot;
        UInt64 resolution = 0;
        size_t users = 0;
    };
    mutable std::optional<LatestSnapshotInFlight> latest_snapshot_in_flight TSA_GUARDED_BY(snapshots_mutex);

    void logMetadataFiles(ContextPtr context) const;

    /// Initialize a new Delta table by writing commit 0, or attach to an existing `_delta_log`; returns true if successfully created.
    /// `delta_log_exists` is the (already computed) result of `deltaLogExists` for the target path, passed in to avoid a redundant listing.
    static bool createTable(
        const ObjectStoragePtr & object_storage_,
        const StorageObjectStorageConfigurationWeakPtr & configuration,
        const ContextPtr & local_context,
        const ColumnsDescription & columns,
        ASTPtr partition_by,
        bool delta_log_exists);

    [[nodiscard]] DeltaLake::ITableChangesPtr
    getTableChanges(const DeltaLake::TableChangesVersionRange & version_range, const ContextPtr & context) const;

    /// A snapshot of the implementation which the settings of `context` choose. No version means latest version.
    [[nodiscard]] DeltaLake::ITableSnapshotPtr getTableSnapshot(std::optional<SnapshotVersion> version, const ContextPtr & context) const;

    /// A snapshot which reads the log with delta-kernel-rs. No version means latest version.
    [[nodiscard]] DeltaLake::ITableSnapshotPtr getKernelTableSnapshot(std::optional<SnapshotVersion> version = std::nullopt) const;

    /// A snapshot which reads the log natively. No version means latest version.
    [[nodiscard]] std::shared_ptr<DeltaLake::NativeTableSnapshot>
    getNativeTableSnapshot(std::optional<SnapshotVersion> version, const ContextPtr & context) const;

    /// `context` is for reading the log natively, null for a snapshot which reads the log with delta-kernel-rs.
    [[nodiscard]] DeltaLake::ITableSnapshotPtr getTableSnapshotImpl(std::optional<SnapshotVersion> version, const ContextPtr & context) const;

    std::string latestSnapshotVersionToStr() const;

    struct LatestSnapshot
    {
        DeltaLake::TableSnapshotPtr snapshot;
        SnapshotVersion version;
        bool created;
    };
    /// Loads outside `snapshots_mutex` so the wait stays killable.
    LatestSnapshot resolveLatestSnapshot() const;
};

}

#endif
