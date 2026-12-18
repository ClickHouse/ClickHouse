#pragma once
#include <memory>
#include <optional>
#include <IO/Progress.h>
#include <boost/noncopyable.hpp>
#include <fmt/format.h>

#include <Common/SettingsChanges.h>
#include <Core/NamesAndTypes.h>
#include <Core/Types.h>
#include <Databases/DataLake/ICatalog.h>
#include <Formats/FormatFilterInfo.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/StorageID.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/AlterCommands.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/IStorageWriteSession.h>
#include <Storages/MinMaxCountStatistics.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeTableStateSnapshot.h>
#include <Storages/MutationCommands.h>
#include <Storages/prepareReadingFromFormat.h>
#include <Disks/DiskType.h>
#include <IO/WriteBuffer.h>

namespace DataLake
{
class ICatalog;
}

namespace DB
{

namespace ErrorCodes
{
extern const int UNSUPPORTED_METHOD;
}

class BackgroundJobsAssignee;
class SinkToStorage;
using SinkToStoragePtr = std::shared_ptr<SinkToStorage>;
class StorageObjectStorageConfiguration;
using StorageObjectStorageConfigurationPtr = std::shared_ptr<StorageObjectStorageConfiguration>;
struct StorageID;
struct IObjectIterator;
struct RelativePathWithMetadata;
class IObjectStorage;
struct ObjectInfo;
using ObjectInfoPtr = std::shared_ptr<ObjectInfo>;
using ObjectIterator = std::shared_ptr<IObjectIterator>;
using ObjectStoragePtr = std::shared_ptr<IObjectStorage>;
struct PartitionCommand;
using PartitionCommands = std::vector<PartitionCommand>;

struct FormatParserSharedResources;
using FormatParserSharedResourcesPtr = std::shared_ptr<FormatParserSharedResources>;
class ConditionSelectivityEstimator;

/// A read estimated from the data lake metadata without reading data (see `IDataLakeMetadata::estimateRead`).
struct DataLakeReadEstimate
{
    /// Pruning by the filter dropped at least one live data file or a whole data manifest.
    bool pruned_data_files = false;
    /// The snapshot has live delete files.
    bool has_delete_files = false;
    /// The rows of the live data files left after pruning, without the deleted rows the metadata can count; std::nullopt if
    /// the metadata is malformed.
    std::optional<UInt64> rows;
    /// The statistics of the requested columns over these files, with their numbers of distinct values, and the estimate of
    /// conditions on them; nullptr if no requested column has statistics.
    std::shared_ptr<const ConditionSelectivityEstimator> estimator;
};

class IDataLakeMetadata : boost::noncopyable
{
public:
    virtual ~IDataLakeMetadata() = default;

    virtual bool operator==(const IDataLakeMetadata & other) const = 0;

    /// Return iterator to `data files`.
    using FileProgressCallback = std::function<void(FileProgress)>;
    virtual ObjectIterator iterate(
        const ActionsDAG * /* filter_dag */,
        FileProgressCallback /* callback */,
        size_t /* list_batch_size */,
        StorageMetadataPtr storage_metadata,
        ContextPtr context) const
        = 0;

    /// Table schema from data lake metadata.
    [[nodiscard]] virtual NamesAndTypesList getTableSchema(ContextPtr local_context) const = 0;

    /// Returns the current table state snapshot (snapshot version, schema id, etc.)
    /// Used to pin the exact state for both analysis and execution phases of a query,
    /// preventing logical races when the datalake is updated mid-query.
    [[nodiscard]] virtual std::optional<DataLakeTableStateSnapshot> getTableStateSnapshot(ContextPtr) const { return std::nullopt; }

    /// Builds a full StorageInMemoryMetadata (columns, sorting key, etc.) from the
    /// given pinned state. Only called when schema reload for consistency is enabled.
    [[nodiscard]] virtual std::unique_ptr<StorageInMemoryMetadata> buildStorageMetadataFromState(
        const DataLakeTableStateSnapshot &, ContextPtr) const { return nullptr; }

    /// Table settings with which another server resolves exactly `state` instead of the latest table version.
    [[nodiscard]] virtual SettingsChanges getSettingsToResolveState(const DataLakeTableStateSnapshot &) const { return {}; }

    /// Whether to reload the schema (columns) from metadata before each query in order
    /// to keep the columns stored in the in-memory metadata in sync with the datalake.
    [[nodiscard]] virtual bool shouldReloadSchemaForConsistency(ContextPtr) const { return false; }

    /// Distributed table-function workers receive an explicit schema from the initiator.
    /// Return true when individual task objects also carry the exact data snapshot needed
    /// by the custom reader, so the worker must not replace that schema with its local latest one.
    [[nodiscard]] virtual bool supportsDistributedReadWithExplicitSchema() const { return false; }

    /// Read schema is the schema of actual data files,
    /// which can differ from table schema from data lake metadata.
    /// Return nothing if read schema is the same as table schema.
    virtual ReadFromFormatInfo prepareReadingFromFormat(
        const Strings & requested_columns,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context,
        bool supports_subset_of_columns,
        bool supports_tuple_elements);

    [[nodiscard]] virtual std::shared_ptr<NamesAndTypesList> getInitialSchemaByPath(ContextPtr, ObjectInfoPtr) const { return {}; }
    [[nodiscard]] virtual std::shared_ptr<const ActionsDAG> getSchemaTransformer(ContextPtr, ObjectInfoPtr) const { return {}; }

    /// Some data lake formats are datasets rather than file formats. They can create
    /// a custom read pipeline instead of asking FormatFactory to read a single object.
    /// `limit` is an optional row upper bound (typically limit+offset from SourceStepWithFilter).
    /// Default implementations ignore it; engines that can stop early (e.g. Lance) may consume it.
    [[nodiscard]] virtual std::optional<Pipe> read(
        ObjectInfoPtr,
        const ReadFromFormatInfo &,
        const std::optional<FormatSettings> &,
        ContextPtr,
        size_t,
        FormatParserSharedResourcesPtr,
        FormatFilterInfoPtr,
        bool,
        std::optional<size_t> limit) const
    {
        (void)limit;
        return std::nullopt;
    }

    /// Dataset formats may provide one logical read pipeline before file iteration.
    [[nodiscard]] virtual std::optional<Pipe> readDataset(
        const StorageSnapshotPtr &,
        const ReadFromFormatInfo &,
        const std::optional<FormatSettings> &,
        ContextPtr,
        size_t,
        size_t,
        FormatFilterInfoPtr,
        bool,
        std::optional<size_t>,
        bool) const
    {
        return std::nullopt;
    }

    [[nodiscard]] virtual std::optional<size_t> getMaxCustomReadThreads(bool) const { return std::nullopt; }

    /// Whether current metadata object is updateable (instead of recreation from scratch)
    /// to the latest version of table state in data lake.
    [[nodiscard]] virtual bool supportsUpdate() const { return false; }
    /// Update metadata to the latest version.
    virtual void update(const ContextPtr &) { }

    virtual void setExplicitMetadataFilePath(const String & /*path*/) { }

    [[nodiscard]] virtual bool supportsWrites() const { return false; }
    [[nodiscard]] virtual bool supportsParallelInsert() const { return false; }

    /// Reads the incremental refreshable-MV cursor persisted in the current table snapshot (as stored),
    /// or nullopt if absent/unsupported. The write path commits it atomically with the appended data.
    [[nodiscard]] virtual std::optional<String> getRefreshCursor(ContextPtr) const { return std::nullopt; }

    virtual void modifyFormatSettings(FormatSettings &, const Context &) const {}

    static bool supportsTotalRows(ContextPtr, ObjectStorageType) { return false; }
    [[nodiscard]] virtual std::optional<size_t> totalRows(ContextPtr, const std::optional<DataLakeTableStateSnapshot> &) const { return {}; }
    static bool supportsTotalBytes(ContextPtr, ObjectStorageType) { return false; }
    [[nodiscard]] virtual std::optional<size_t> totalBytes(ContextPtr) const { return {}; }
    [[nodiscard]] virtual std::optional<MinMaxCountStatistics>
    getMinMaxCountStatistics(const MinMaxCountColumns &, ContextPtr, const std::optional<DataLakeTableStateSnapshot> &) const { return {}; }

    /// Data which we are going to read is sorted by sorting key specified in StorageMetadataPtr.
    /// For example in Iceberg it's a valid query to change sort_order for table, but older files will
    /// not be rewritten and will be left unsorted or with previous sort order.
    /// In this case we shouldn't use read in order optimization.
    [[nodiscard]] virtual bool isDataSortedBySortingKey(StorageMetadataPtr, ContextPtr) const { return false; }

    /// Whether LIMIT lazy materialization can be used for the data snapshot pinned in the
    /// storage metadata snapshot (see ReadFromObjectStorageStep::canUseLazyMaterialization).
    /// It requires that every data file can be re-read by physical row numbers with the
    /// deferred columns pruned from the main read.
    [[nodiscard]] virtual bool supportsLazyMaterialization(StorageMetadataPtr, ContextPtr) const { return false; }

    /// Estimates from the metadata only the rows a read of the pinned data snapshot returns, with the data files
    /// pruned by `filter` as the read prunes them, and the statistics of `column_names`. std::nullopt if this data lake
    /// gives no estimate.
    virtual std::optional<DataLakeReadEstimate>
    estimateRead(StorageMetadataPtr, const ActionsDAG * /*filter*/, const Names & /*column_names*/, ContextPtr) const
    {
        return std::nullopt;
    }

    /// Some data lakes specify information for reading files from disks.
    /// For example, Iceberg has Parquet schema field ids in its metadata for reading files.
    [[nodiscard]] virtual ColumnMapperPtr getColumnMapperForObject(ObjectInfoPtr /**/) const { return nullptr; }
    [[nodiscard]] virtual ColumnMapperPtr getColumnMapperForCurrentSchema(StorageMetadataPtr, ContextPtr) const { return nullptr; }
    /// The mapper of the current schema regardless of the table's write format, unlike
    /// `getColumnMapperForCurrentSchema`, which is only given to the readers of that format.
    /// The filters of a query use the current column names, and a reader with a per-file mapper
    /// (see `getColumnMapperForObject`) needs it to translate them to the names of the file.
    [[nodiscard]] virtual ColumnMapperPtr getCurrentSchemaColumnMapperForFilters(StorageMetadataPtr, ContextPtr) const { return nullptr; }

    virtual SinkToStoragePtr write(
        SharedHeader /*sample_block*/,
        StorageMetadataPtr /*metadata_snapshot*/,
        const StorageID & /*table_id*/,
        ObjectStoragePtr /*object_storage*/,
        StorageObjectStorageConfigurationPtr /*configuration*/,
        const std::optional<FormatSettings> & /*format_settings*/,
        ContextPtr /*context*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/)
    {
        throwNotImplemented("write");
    }

    /// See `IStorage::beginWrite`. nullptr if the sinks from `write` finish their part of the insert themselves.
    virtual StorageWriteSessionPtr beginWrite(
        SharedHeader /*sample_block*/,
        StorageMetadataPtr /*metadata_snapshot*/,
        const StorageID & /*table_id*/,
        ObjectStoragePtr /*object_storage*/,
        StorageObjectStorageConfigurationPtr /*configuration*/,
        const std::optional<FormatSettings> & /*format_settings*/,
        ContextPtr /*context*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/)
    {
        return nullptr;
    }

    virtual bool optimize(
        const StorageMetadataPtr & /*metadata_snapshot*/,
        ContextPtr /*context*/,
        const std::optional<FormatSettings> & /*format_settings*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/)
    {
        throwNotImplemented("optimize");
    }

    [[nodiscard]] virtual bool supportsDelete() const { return false; }
    virtual void mutate(
        const MutationCommands & /*commands*/,
        StoragePtr /*storage_ptr*/,
        ContextPtr /*context*/,
        const StorageID & /*storage_id*/,
        StorageMetadataPtr /*metadata_snapshot*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/,
        const std::optional<FormatSettings> & /*format_settings*/)
    {
        throwNotImplemented("mutations");
    }

    virtual void checkMutationIsPossible(const MutationCommands & /*commands*/) { throwNotImplemented("mutations"); }

    static bool supportsTruncate() { return false; }
    virtual void truncate(ContextPtr /*context*/, std::shared_ptr<DataLake::ICatalog> /*catalog*/, const StorageID & /*storage_id*/)
    {
        throwNotImplemented("truncate");
    }

    virtual void addDeleteTransformers(ObjectInfoPtr, QueryPipelineBuilder &, const std::optional<FormatSettings> &, FormatParserSharedResourcesPtr, ContextPtr) const { }
    virtual void checkAlterIsPossible(const AlterCommands & /*commands*/) { throwNotImplemented("alter"); }
    virtual void checkAlterPartitionIsPossible(const PartitionCommands & /*commands*/) const { throwNotImplemented("alterPartition"); }
    virtual void alter(
        const AlterCommands & /*params*/,
        ContextPtr /*context*/,
        const StorageID & /*storage_id*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/) { throwNotImplemented("alter"); }
    virtual Pipe alterPartition(
        const PartitionCommands & /* commands */,
        ContextPtr /* context */,
        std::shared_ptr<DataLake::ICatalog> /* catalog */,
        StorageID /* storage_id */) { throwNotImplemented("alterPartition"); }

    virtual Pipe executeCommand(
        const String & command_name,
        const ASTPtr & /*args*/,
        ObjectStoragePtr /*object_storage*/,
        StorageObjectStorageConfigurationPtr /*configuration*/,
        std::shared_ptr<DataLake::ICatalog> /*catalog*/,
        ContextPtr /*context*/,
        const StorageID & /*storage_id*/)
    {
        throwNotImplemented(fmt::format("EXECUTE {}", command_name));
    }

    virtual void drop(ContextPtr) { }

    [[nodiscard]] virtual std::unique_ptr<IDataLakeMetadata> cloneWithNewSettings(StorageObjectStorageConfigurationPtr /*configuration*/, ContextPtr /*context*/) const
    {
        throwNotImplemented("cloneWithNewSettings");
    }

    [[nodiscard]] virtual ObjectStorageType getObjectStorageType() const { return ObjectStorageType::None; }

    virtual bool scheduleDataProcessingJob(BackgroundJobsAssignee & /*assignee*/, StorageObjectStorage & /*storage_object_storage*/) { return false; }
    virtual void finishAllBackgroundJobs() {}
    [[nodiscard]] virtual Int32 getBiasBackoffSeconds() const { return 0; }
    [[nodiscard]] virtual bool isBackgroundExecutable() const { return false; }

protected:
    virtual ObjectIterator
    createKeysIterator(Strings && data_files_, ObjectStoragePtr object_storage_, IDataLakeMetadata::FileProgressCallback callback_) const;

    ObjectIterator createKeysIterator(
        Strings && data_files_,
        ObjectStoragePtr object_storage_,
        IDataLakeMetadata::FileProgressCallback callback_,
        UInt64 snapshot_version_) const;

    /// `schema_transforms_` is empty or has the `DataLakeObjectMetadata::schema_transform` of each data file, nullptr for none.
    ObjectIterator createKeysIterator(
        Strings && data_files_,
        std::vector<std::shared_ptr<ActionsDAG>> && schema_transforms_,
        ObjectStoragePtr object_storage_,
        IDataLakeMetadata::FileProgressCallback callback_) const;

    [[noreturn]] void throwNotImplemented(std::string_view method) const
    {
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Method `{}` is not implemented for {}", method, getName());
    }

    [[nodiscard]] virtual const char * getName() const = 0;
};

using DataLakeMetadataPtr = std::unique_ptr<IDataLakeMetadata>;

}
