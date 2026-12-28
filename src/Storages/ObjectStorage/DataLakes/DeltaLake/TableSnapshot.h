#pragma once

#include "config.h"

#if USE_DELTA_KERNEL_RS

#include <Core/Field.h>
#include <Core/Types.h>
#include <IO/S3/URI.h>
#include <Common/Logger.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ObjectStorage/IObjectIterator.h>
#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/ITableSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelPointerWrapper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <boost/noncopyable.hpp>
#include <Poco/JSON/Array.h>
#include <functional>
#include <unordered_set>
#include "delta_kernel_ffi.hpp"

namespace DeltaLake
{

/**
 * A class representing DeltaLake table snapshot -
 * a snapshot of table state, its schema, data files, etc.
 */
class TableSnapshot final : public ITableSnapshot, public std::enable_shared_from_this<TableSnapshot>
{
public:
    static constexpr auto LATEST_SNAPSHOT_VERSION = -1;

    explicit TableSnapshot(
        std::optional<size_t> version_,
        KernelHelperPtr helper_,
        DB::ObjectStoragePtr object_storage_,
        LoggerPtr log_);

    /// Get snapshot version.
    size_t getVersion() const override;

    std::optional<size_t> getTotalRows(DB::ContextPtr context) const override;
    std::optional<size_t> getTotalBytes(DB::ContextPtr context) const override;

    /// Iterate over DeltaLake data files.
    DB::ObjectIterator iterate(
        const DB::ActionsDAG * filter_dag,
        DB::IDataLakeMetadata::FileProgressCallback callback,
        size_t list_batch_size,
        DB::ContextPtr context) override;

    /// What the log says about a data file, beyond what a read needs.
    struct DataFileStatistics
    {
        /// The `stats` JSON of the `add` action, if it has one.
        std::optional<std::string_view> stats;
        /// The cardinality of the deletion vector, if the file has one.
        std::optional<Int64> deleted_rows;
        /// Aligned with `getPartitionColumns`; empty if the file gives none.
        std::vector<DB::Field> partition_values;
    };
    /// Returns false to stop the scan.
    using DataFileStatisticsVisitor = std::function<bool(const DataFileStatistics &)>;

    /// Visits the data files left after pruning by `filter_dag` as `iterate` prunes them, without reading deletion vectors.
    /// Returns whether a file was pruned by its partition values; files skipped by delta-kernel-rs are not counted.
    bool visitDataFileStatistics(const DB::ActionsDAG * filter_dag, DB::ContextPtr context, const DataFileStatisticsVisitor & visitor);

    /// Get schema from DeltaLake table metadata.
    const DB::NamesAndTypesList & getTableSchema() const override;
    /// Raw Delta `StructType.fields` JSON of this snapshot, preserving exact Delta types (`binary`,
    /// `timestamp_ntz`, ...) that `getTableSchema` collapses. Used for catalog registration.
    Poco::JSON::Array::Ptr getRawDeltaSchemaFields() const override;
    /// Which of `columns` are Delta `timestamp` (adjusted to UTC) rather than `timestamp_ntz` (no time
    /// zone), a distinction `getTableSchema` collapses.
    DB::NameSet getUtcAdjustedTimestampColumns(const DB::Names & columns) const;
    /// Get read schema derived from data files.
    /// (In most cases it would be the same as table schema).
    const DB::NamesAndTypesList & getReadSchema() const override;
    /// DeltaLake stores partition columns values not in the data files,
    /// but in data file path directory names.
    /// Therefore "table schema" would contain partition columns,
    /// but "read schema" would not.
    const DB::Names & getPartitionColumns() const override;
    const DB::NameToNameMap & getPhysicalNamesMap() const override;
    const std::unordered_set<String> & getTimestampNtzPaths() const override;

    DB::ObjectStoragePtr getObjectStorage() const { return object_storage; }
private:
    class Iterator;

    using KernelExternEngine = KernelPointerWrapper<::SharedExternEngine, ::free_engine>;
    using KernelSnapshot = KernelPointerWrapper<::SharedSnapshot, ::free_snapshot>;
    using KernelScan = KernelPointerWrapper<::SharedScan, ::free_scan>;
    using KernelScanMetadataIterator = KernelPointerWrapper<::SharedScanMetadataIterator, ::free_scan_metadata_iter>;
    using KernelDvInfo = KernelPointerWrapper<::SharedDvInfo, ::free_kernel_dv_info>;
    using KernelExpression = KernelPointerWrapper<::SharedExpression, ::free_kernel_expression>;

    using TableSchema = DB::NamesAndTypesList;
    using ReadSchema = DB::NamesAndTypesList;

    const KernelHelperPtr helper;
    const DB::ObjectStoragePtr object_storage;
    const LoggerPtr log;
    /// std::nullopt means latest version must be used
    const std::optional<size_t> snapshot_version_to_read;

    struct KernelSnapshotState : private boost::noncopyable
    {
        KernelSnapshotState(const IKernelHelper & helper_, std::optional<size_t> snapshot_version_);

        [[nodiscard]] KernelExternEngine createQueryEngine(const IKernelHelper & helper_) const;

        ObjectMetadataCachePtr object_metadata_cache;
        KernelExternEngine engine;
        KernelSnapshot snapshot;
        KernelScan scan;
        size_t snapshot_version;
    };
    mutable std::shared_ptr<KernelSnapshotState> kernel_snapshot_state;
    mutable DB::UInt128 kernel_state_credentials_fingerprint{};

    struct SchemaInfo
    {
        /// Table logical schema
        /// (e.g. actual table schema)
        TableSchema table_schema;
        /// Table read schema
        /// (contains only columns contained in data file,
        /// e.g. does not contain partition columns, generated columns, etc)
        ReadSchema read_schema;
        /// Mapping for physical names of parquet data files
        DB::NameToNameMap physical_names_map;
        /// Partition columns list (not stored in read schema)
        DB::Names partition_columns;
        std::unordered_set<String> timestamp_ntz_paths;
    };
    mutable std::optional<SchemaInfo> schema;

    struct SnapshotStats
    {
        /// Total number of bytes in table
        std::optional<size_t> total_bytes;
        /// Total number of rows in table
        std::optional<size_t> total_rows;
    };
    mutable std::optional<SnapshotStats> snapshot_stats;

    mutable std::mutex mutex;

    size_t getVersionUnlocked() const TSA_REQUIRES(mutex);

    void initOrUpdateSnapshot() const TSA_REQUIRES(mutex);
    void initOrUpdateSchemaIfChanged() const TSA_REQUIRES(mutex);

    SnapshotStats getSnapshotStats() const TSA_REQUIRES(mutex);
    SnapshotStats getSnapshotStatsImpl() const TSA_REQUIRES(mutex);

    /// One-shot recovery from `DELTA_KERNEL_ERROR` with `ExpiredToken`/`InvalidToken`:
    /// invokes the catalog refresh callback and compares pre/post credentials fingerprint
    /// to also catch SDK-side rotation of assume-role/web-identity/IMDS providers.
    /// Returns true when fresh credentials were produced; the caller should then rebuild
    /// the engine and retry. Logs context_for_log on success.
    bool tryRefreshAfterStaleTokenError(
        const DB::Exception & e,
        DB::UInt128 pre_fingerprint,
        const char * context_for_log) const TSA_REQUIRES(mutex);

    std::shared_ptr<KernelSnapshotState> getKernelSnapshotState() const TSA_REQUIRES(mutex);

    /// A scan of the snapshot by `engine`, with `filter` as the predicate of delta-kernel-rs if `enable_engine_predicate`.
    static KernelScan createScan(
        const KernelSnapshotState & state,
        ::SharedExternEngine * engine,
        const DB::ActionsDAG * filter,
        bool enable_engine_predicate,
        std::exception_ptr & engine_predicate_exception,
        DB::ContextPtr context,
        const DB::NamesAndTypesList & table_schema);

    struct ScanSchema;
    bool visitDataFileStatisticsImpl(
        const KernelSnapshotState & state,
        const ScanSchema & scan_schema,
        const DB::ActionsDAG * filter_dag,
        DB::ContextPtr context,
        const DataFileStatisticsVisitor & visitor,
        size_t & visited_files) const;
};

using TableSnapshotPtr = std::shared_ptr<TableSnapshot>;

}

#endif
