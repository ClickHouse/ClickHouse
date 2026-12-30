#pragma once

#include <map>
#include <shared_mutex>

#include <Disks/IDisk.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/VirtualColumnsDescription.h>
#include <Common/FileChecker.h>
#include <Common/escapeForFileName.h>
#include <Common/randomSeed.h>
#include <Core/NamesAndTypes.h>


namespace DB
{

class IBackup;
using BackupPtr = std::shared_ptr<const IBackup>;

/** Implements Log - a simple table engine without support of indices.
  * The data is stored in a compressed form.
  *
  * Also implements TinyLog - a table engine that is suitable for small chunks of the log.
  * It differs from Log in the absence of mark files.
  */
class StorageLog final : public StorageWithCommonVirtualColumns, public WithMutableContext
{
    friend class LogSource;
    friend class LogSink;

public:
    /** Attach the table with the appropriate name, along the appropriate path (with / at the end),
      *  (the correctness of names and paths is not verified)
      *  consisting of the specified columns; Create files if they do not exist.
      */
    StorageLog(
        const String & engine_name_,
        DiskPtr disk_,
        const std::string & relative_path_,
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        LoadingStrictnessLevel mode,
        ContextMutablePtr context_);

    ~StorageLog() override;
    String getName() const override { return engine_name; }

    Pipe createReadingPipe(
        const Names & column_names,
        ContextPtr local_context,
        const StorageSnapshotPtr & storage_snapshot,
        size_t max_block_size,
        size_t num_streams
    );

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr local_context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool async_insert) override;
    bool locksTableUntilSinkFinishes() const override { return true; }

    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

    DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & check_task_filter, ContextPtr context) override;
    std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list) override;

    void truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &) override;

    void drop() override;

    bool storesDataOnDisk() const override { return true; }
    Strings getDataPaths() const override { return {DB::fullPath(disk, table_path)}; }
    bool supportsSubcolumns() const override { return true; }
    size_t getMaxReadStreams(size_t num_streams, ContextPtr) override;
    ColumnSizeByName getColumnSizes() const override;

    std::optional<UInt64> totalRows(ContextPtr) const override;
    std::optional<UInt64> totalBytes(ContextPtr) const override;

    std::optional<UInt128> getModificationHash(const StorageSnapshotPtr & storage_snapshot, ContextPtr context) const override;

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    static VirtualColumnsDescription createVirtuals();

private:
    using ReadLock = std::shared_lock<std::shared_timed_mutex>;
    using WriteLock = std::unique_lock<std::shared_timed_mutex>;

    /// The order of adding files should not change: it corresponds to the order of the columns in the marks file.
    /// Should be called from the constructor only.
    void addDataFiles(const NameAndTypePair & column, LoadingStrictnessLevel mode);

    /// Reads the marks file if it hasn't read yet.
    /// It is done lazily, so that with a large number of tables, the server starts quickly.
    void loadMarks(std::chrono::seconds lock_timeout);
    void loadMarks(const WriteLock &);

    /// Saves the marks file.
    void saveMarks(const WriteLock &);

    /// Saves the marks file and the file sizes as one unit: either both are committed, or neither is
    /// and the number of saved marks is left describing the marks file as it stands.
    void saveMarksAndFileSizes(const WriteLock &);

    /// Removes all unsaved marks.
    void removeUnsavedMarks(const WriteLock &);

    /// Saves the sizes of the data and marks files.
    void saveFileSizes(const WriteLock &);

    /// Recalculates the number of rows stored in this table.
    void updateTotalRows(const WriteLock &);

    /// Whether this table holds nothing on disk: no recorded bytes, and no rows according to the
    /// engine's row signal. Must be called under the rwlock, after loadMarks().
    bool hasNothingToBackUp() const;

    /// Restores the data of this table from backup.
    void restoreDataImpl(const BackupPtr & backup, const String & data_path_in_backup, std::chrono::seconds lock_timeout);

    /** Offsets to some row number in a file for column in table.
      * They are needed so that you can read the data in several threads.
      */
    struct Mark
    {
        size_t rows;   /// How many rows are before this offset including the block at this offset.
        size_t offset; /// The offset in compressed file.

        void write(WriteBuffer & out) const;
        void read(ReadBuffer & in);
    };
    using Marks = std::vector<Mark>;

    /// Column data
    struct DataFile
    {
        size_t index{};
        String name;
        String path;
        Marks marks;
    };

    const String engine_name;
    const DiskPtr disk;
    String table_path;

    std::vector<DataFile> data_files;
    size_t num_data_files = 0;
    std::map<String, DataFile *> data_files_by_names;

    /// The same as metadata->columns but after call of Nested::collect().
    ColumnsDescription columns_with_collected_nested;

    /// The Log engine uses the marks file, and the TinyLog engine doesn't.
    const bool use_marks_file;

    String marks_file_path;
    std::atomic<bool> marks_loaded = false;
    size_t num_marks_saved = 0;

    std::atomic<UInt64> total_rows = 0;
    std::atomic<UInt64> total_bytes = 0;

    /// Monotonically increasing version, bumped on every data change (insert, truncate). Used by
    /// getModificationHash so that TRUNCATE followed by reinserting different rows with the same
    /// row/byte counts still produces a different hash.
    std::atomic<UInt64> data_version = 0;

    /// Random per storage object, folded into `getModificationHash` next to `data_version`. The table UUID
    /// survives a server restart but `data_version` starts from 0 again, and the on-disk query result cache
    /// keeps its entries across restarts; without this, the first post-restart writes could reproduce a
    /// hash of the previous server lifetime and hit a stale on-disk entry.
    const UInt64 data_version_nonce = randomSeed();

    struct DataValidationTasks : public IStorage::DataValidationTasksBase
    {
        DataValidationTasks(FileChecker::DataValidationTasksPtr file_checker_tasks_, ReadLock && lock_)
            : file_checker_tasks(std::move(file_checker_tasks_)), lock(std::move(lock_))
        {}

        [[nodiscard]] size_t size() const override { return file_checker_tasks->size(); }

        FileChecker::DataValidationTasksPtr file_checker_tasks;
        /// Lock to prevent table modification while checking
        ReadLock lock;
    };

    FileChecker file_checker;

    const size_t max_compress_block_size;

    mutable std::shared_timed_mutex rwlock;
};

class ReadFromStorageLogStep : public ISourceStep
{
public:
    ReadFromStorageLogStep(
        const Names & column_names_,
        ContextPtr local_context_,
        std::shared_ptr<StorageLog> storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        size_t max_block_size_,
        size_t num_streams_
    );

    ReadFromStorageLogStep(const ReadFromStorageLogStep &) = default;
    ReadFromStorageLogStep(ReadFromStorageLogStep &&) = default;

    [[nodiscard]] String getName() const override { return "ReadFromStorageLog"; }

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<ReadFromStorageLogStep>(*this);
    }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

private:
    const Names column_names;
    ContextPtr local_context;
    std::shared_ptr<StorageLog> storage;
    const StorageSnapshotPtr storage_snapshot;
    const size_t max_block_size;
    const size_t num_streams;
};

}
