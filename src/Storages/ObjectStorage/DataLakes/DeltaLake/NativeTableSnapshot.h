#pragma once

#include "config.h"

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Common/HashTable/Hash.h>
#include <Common/Logger.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DataSkipping.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeletionVector.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/ITableSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelHelper.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/LogActions.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/LogSegment.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/ProtocolAndMetadata.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>

#include <mutex>
#include <unordered_set>

namespace DeltaLake
{

/// A data file of a version of a table, as its `add` action in the transaction log describes it.
struct DataFile
{
    /// As it is in the log: relative to the table directory or absolute, with percent-encoding.
    std::string path;
    Int64 size = 0;
    /// The values of the partition columns in their serialized form, by the physical names of the columns.
    std::vector<std::pair<std::string, std::string>> partition_values;
    /// The number of the rows from the statistics, including the rows which the deletion vector removes.
    std::optional<UInt64> num_records;
    std::optional<DeletionVectorDescriptor> deletion_vector;
};

/// Reads the data files of a version of a table from its log segment
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#action-reconciliation).
///
/// The commits are read from the newest one to the oldest one, and then the checkpoint. A data file is identified
/// by its path and by its deletion vector. The newest action for a data file wins: if it is `add`, the file is in
/// the table, and if it is `remove`, the file is not. A checkpoint has only the files that were in the table at its version.
class DataFilesReader
{
public:
    DataFilesReader(
        std::shared_ptr<const LogSegment> segment_,
        DB::ObjectStoragePtr object_storage_,
        DB::ContextPtr context_,
        const DataSkipper * data_skipper_,
        LoggerPtr log_);

    /// Reads the next block of actions and appends the data files from it. Returns false when there are no more actions.
    bool readNext(std::vector<DataFile> & files);

private:
    bool openNextFile();
    void processBlock(const DB::Block & block, std::vector<DataFile> & files);

    const std::shared_ptr<const LogSegment> segment;
    const DB::ObjectStoragePtr object_storage;
    const DB::ContextPtr context;
    /// Skips the data files by their statistics, if not null.
    const DataSkipper * const data_skipper;
    const LoggerPtr log;

    /// The actions to read from the commits, from the files of the checkpoint and from its sidecars.
    const ActionsHeader commit_header;
    const ActionsHeader checkpoint_header;
    const ActionsHeader sidecar_header;

    enum class Stage : uint8_t
    {
        Commits,
        Checkpoint,
        Sidecars,
        Finished,
    };
    Stage stage = Stage::Commits;
    /// The number of the commits, checkpoint files and sidecars which have been opened.
    size_t opened_commits = 0;
    size_t opened_checkpoint_parts = 0;
    size_t opened_sidecars = 0;
    /// The files with the `add` actions of a V2 checkpoint, which its main file refers to.
    std::vector<LogFile> sidecars;

    std::unique_ptr<ActionsReader> reader;
    bool reader_is_commit = false;

    /// The data files which the commits add or remove. A checkpoint is older than them.
    /// The set has an element for every such action of the commits which are newer than the checkpoint,
    /// so it keeps the 128-bit hashes of the identifiers of the data files instead of their paths.
    DB::UnorderedSetWithMemoryTracking<UInt128, UInt128Hash> seen_in_commits;
};

/// A snapshot of a Delta Lake table which is read from the transaction log with the formats and
/// the object storages of ClickHouse, without delta-kernel-rs.
class NativeTableSnapshot final : public ITableSnapshot, public std::enable_shared_from_this<NativeTableSnapshot>
{
public:
    /// Reads the protocol and the metadata of `version_`, or of the latest version.
    /// `helper_` is only for the location of the table and for the paths of its data files.
    NativeTableSnapshot(
        std::optional<size_t> version_,
        KernelHelperPtr helper_,
        DB::ObjectStoragePtr object_storage_,
        DB::ContextPtr context,
        LoggerPtr log_);

    /// The same for the files of the log which are already listed.
    NativeTableSnapshot(
        LogSegment segment_,
        KernelHelperPtr helper_,
        DB::ObjectStoragePtr object_storage_,
        DB::ContextPtr context,
        LoggerPtr log_);

    [[nodiscard]] size_t getVersion() const override { return segment->version; }

    [[nodiscard]] std::optional<size_t> getTotalRows(DB::ContextPtr context) const override;
    [[nodiscard]] std::optional<size_t> getTotalBytes(DB::ContextPtr context) const override;

    [[nodiscard]] DB::ObjectIterator iterate(
        const DB::ActionsDAG * filter_dag,
        DB::IDataLakeMetadata::FileProgressCallback callback,
        size_t list_batch_size,
        DB::ContextPtr context) override;

    [[nodiscard]] const DB::NamesAndTypesList & getTableSchema() const override { return schema.table_schema; }
    [[nodiscard]] Poco::JSON::Array::Ptr getRawDeltaSchemaFields() const override { return schema.raw_fields; }
    [[nodiscard]] const DB::NamesAndTypesList & getReadSchema() const override { return schema.read_schema; }
    [[nodiscard]] const DB::Names & getPartitionColumns() const override { return schema.partition_columns; }
    [[nodiscard]] const DB::NameToNameMap & getPhysicalNamesMap() const override { return schema.physical_names_map; }
    [[nodiscard]] const std::unordered_set<String> & getTimestampNtzPaths() const override { return schema.timestamp_ntz_paths; }

    [[nodiscard]] const Protocol & getProtocol() const { return protocol; }
    [[nodiscard]] const TableSchema & getSchema() const { return schema; }
    [[nodiscard]] const Metadata & getMetadata() const { return metadata; }

    TableStatisticsNdv getColumnsNdv() const override { return {}; }

private:
    class Iterator;

    struct SnapshotStats
    {
        size_t total_bytes = 0;
        /// Not all writers record the numbers of the rows.
        std::optional<size_t> total_rows;
    };

    SnapshotStats getSnapshotStats(const DB::ContextPtr & context) const;
    /// Sets the statistics which an iterator has collected, unless they are being computed at the moment.
    void trySetSnapshotStats(const SnapshotStats & stats) const;

    const KernelHelperPtr helper;
    const DB::ObjectStoragePtr object_storage;
    const LoggerPtr log;

    std::shared_ptr<const LogSegment> segment;
    Protocol protocol;
    Metadata metadata;
    TableSchema schema;

    mutable std::mutex mutex;
    mutable std::optional<SnapshotStats> snapshot_stats;
};

/// Reads the newest `protocol` and `metaData` actions of a log segment.
void readProtocolAndMetadata(
    const LogSegment & segment,
    const DB::ObjectStoragePtr & object_storage,
    const DB::ContextPtr & context,
    const LoggerPtr & log,
    Protocol & protocol,
    Metadata & metadata);

/// The `protocol` and `metaData` actions of a row of a block of actions, if the row has them.
bool tryGetProtocol(const ProtocolColumns & columns, size_t row, Protocol & protocol);
bool tryGetMetadata(const MetadataColumns & columns, size_t row, Metadata & metadata);

}

#endif
