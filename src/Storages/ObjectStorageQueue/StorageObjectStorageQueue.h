#pragma once

#include "config.h"
#include <chrono>
#include <optional>
#include <Common/Macros.h>
#include <Common/SettingsChanges.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/UUID.h>
#include <Storages/IStorage.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueBatchSizeOverride.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueuePostProcessor.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueSource.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/System/StorageSystemObjectStorageQueueSettings.h>
#include <Interpreters/Context_fwd.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <Storages/StorageFactory.h>
#include <Storages/IStreamingStorage.h>
#include <base/defines.h>


namespace DB
{
class ObjectStorageQueueMetadata;
struct ObjectStorageQueueSettings;

/// The queue lock of a committing SELECT, shared with its source so the source can release it as soon as the
/// files are committed; an `ICustomResourceHolder`, so the pipeline releases it as a fallback on destruction.
class CommittingSelectLockHandle : public ICustomResourceHolder
{
public:
    /// Release the queue lock early. Idempotent: the lock is released again as a fallback
    /// when the pipeline (and with it the holder) is destroyed.
    virtual void finishEarly() = 0;
    /// True if the unit of this reading step's queue was not taken at pipeline construction and the source must take it before it reads anything (the acquisition is deferred to execution time,
    /// so that building a pipeline never blocks on a queue lock).
    [[nodiscard]] virtual bool needsUnitAcquisition() const = 0;
    /// Take the unit of this reading step's queue, waiting while it is held by another reader. A reader waiting here holds no unit of its own, so it cannot be part of a wait cycle.
    /// Returns false if the step must read nothing instead (a timeout with `timeout_overflow_mode = 'break'`, or a killed query).
    virtual bool acquireUnit(const ContextPtr & context) = 0;
    /// Tell the wait-graph walk that the unit of this reading step's queue is still making progress (the source produced a block);
    /// a unit that makes no progress for long is treated as held by a gated pipeline (see the walk in the storage).
    virtual void touchUnitProgress() {}
    /// Tell the wait-graph walk that this reader is inside `generate()`: a busy reader is actively working (possibly on slow object-storage I/O), so its idle unit is not a deadlock edge,
    /// while a not-pulled (gated) pipeline holder's is.
    virtual void setGenerating(bool) {}
};

class StorageObjectStorageQueue : public IStreamingStorage, WithContext
{
public:
    StorageObjectStorageQueue(
        std::unique_ptr<ObjectStorageQueueSettings> queue_settings_,
        const StorageObjectStorageConfigurationPtr & configuration_,
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        ContextPtr context_,
        bool allow_server_credentials_in_user_queries_,
        std::optional<FormatSettings> format_settings_,
        SettingsChanges format_settings_changes_,
        ASTStorage * engine_args,
        LoadingStrictnessLevel mode,
        ObjectStorageQueueTableMetadata::Source source,
        bool strict_metadata_check,
        bool keep_data_in_keeper_);

    ~StorageObjectStorageQueue() override;

    String getName() const override { return engine_name; }

#if CLICKHOUSE_CLOUD
    ObjectStoragePtr getObjectStorage() const { return object_storage; }
    StorageObjectStorageConfigurationPtr getObjectStorageConfiguration() const { return configuration; }
#endif

    ObjectStorageType getType() { return type; }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & /*query_info*/,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const override;

    void alter(
        const AlterCommands & commands,
        ContextPtr local_context,
        AlterLockHolder & table_lock_holder,
        DDLGuardPtr & ddl_guard) override;

    void renameInMemory(const StorageID & new_table_id) override;

    const auto & getFormatName() const { return configuration->format; }

    const String & getZooKeeperPath() const { return zk_path; }
    const std::string & getZooKeeperName() const { return zookeeper_name; }

    zkutil::ZooKeeperPtr getZooKeeper() const;

    ObjectStorageQueueSettings getSettings(const ObjectStorageQueueTableMetadata * table_metadata = nullptr) const;

    /// Block until `path` is marked as processed (or failed) in Keeper by this
    /// queue, then return.
    ///
    /// Ordered-mode semantics: ordered queues track a monotonic "last processed"
    /// pointer rather than per-file markers.  This command therefore returns as
    /// soon as the queue pointer has advanced past `path`, not necessarily because
    /// `path` was explicitly read.
    ///
    /// Known edge cases in ordered mode:
    ///  - A path that sorts lexicographically before the current pointer returns
    ///    immediately even if it was never uploaded.
    ///  - A path uploaded after the pointer has already advanced past its sort
    ///    position will be silently skipped by the queue and FLUSH will return
    ///    immediately with a false success.
    ///
    /// Throws ABORTED if the path permanently failed, QUERY_WAS_CANCELLED if the
    /// table is dropped or the query is killed, TIMEOUT_EXCEEDED if the query time
    /// limit is reached, and BAD_ARGUMENTS if the background streaming thread is
    /// not running or will never make progress.
    ///
    /// If `deadline` is set, throws TIMEOUT_EXCEEDED when the deadline is reached
    /// (in addition to any process-list time limit on `local_context`).
    void waitForPathToBeProcessed(
        const std::string & path,
        ContextPtr local_context,
        std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt) const;

    /// Rebuild the object-storage S3 client under `context`, re-resolving credentials, without detaching the
    /// table. Used by the server-internal log-pipeline bootstrap to re-apply the server-credential opt-in after
    /// a restart loaded the table with a restricted (anonymous) client. Safe to call while streaming: the client
    /// is hot-swapped (MultiVersion) and the running streaming task picks it up on its next object-storage
    /// operation, so this avoids the `DETACH ... SYNC` that would otherwise block on the live table.
    void rebuildObjectStorageClient(ContextPtr rebuild_context);

    /// Can setting be changed via ALTER TABLE MODIFY SETTING query.
    static bool isSettingChangeable(const std::string & name, ObjectStorageQueueMode mode);

    /// Generate id for the S3(Azure/etc)Queue commit.
    /// Used for system.s3(azure/etc)_queue_log.
    static UInt64 generateCommitID();

    static String chooseZooKeeperPath(
        const ContextPtr & context_,
        const StorageID & table_id,
        const Settings & settings,
        const ObjectStorageQueueSettings & queue_settings,
        UUID database_uuid = UUIDHelpers::Nil,
        String * result_zookeeper_name = nullptr,
        Macros::MacroExpansionInfo * result_macro_info = nullptr);

    static constexpr auto engine_names = {"S3Queue", "AzureQueue"};

    void checkTableCanBeRenamed(const StorageID & new_name) const override;
    void checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const override;

private:
    friend class ReadFromObjectStorageQueue;
    using FileIterator = ObjectStorageQueueSource::FileIterator;
    using CommitSettings = ObjectStorageQueueSource::CommitSettings;
    using ProcessingProgress = ObjectStorageQueueSource::ProcessingProgress;
    using ProcessingProgressPtr = ObjectStorageQueueSource::ProcessingProgressPtr;
    using LastProcessedFileInfoMap = ObjectStorageQueueIFileMetadata::LastProcessedFileInfoMap;
    using LastProcessedFileInfoMapPtr = ObjectStorageQueueIFileMetadata::LastProcessedFileInfoMapPtr;
    using AfterProcessingSettings = ObjectStorageQueuePostProcessor::AfterProcessingSettings;
    using PartitionLastProcessedFileInfoMap = ObjectStorageQueueIFileMetadata::PartitionLastProcessedFileInfoMap;

    ObjectStorageType type;
    const std::string engine_name;
    std::string zookeeper_name;
    /// A Keeper path, not a filesystem path: kept as a UTF-8 `String` end to end, so that no
    /// `std::filesystem::path` round-trip can re-encode it or swap its separators.
    String zk_path;
    const bool enable_logging_to_queue_log;
    std::atomic<bool> parallel_inserts;
    mutable std::mutex mutex;
    UInt64 polling_min_timeout_ms TSA_GUARDED_BY(mutex);
    UInt64 polling_max_timeout_ms TSA_GUARDED_BY(mutex);
    UInt64 polling_backoff_ms TSA_GUARDED_BY(mutex);
    UInt64 list_objects_batch_size TSA_GUARDED_BY(mutex);
    bool enable_hash_ring_filtering TSA_GUARDED_BY(mutex);
    CommitSettings commit_settings TSA_GUARDED_BY(mutex);
    /// The after_processing action itself is handled the old way for compatibility:
    /// it needs to be available in Keeper metadata for older server versions.
    /// Therefore it is not in AfterProcessingSettings.
    AfterProcessingSettings after_processing_settings TSA_GUARDED_BY(mutex);
    bool commit_on_select TSA_GUARDED_BY(mutex);
    bool deduplication_v2 TSA_GUARDED_BY(mutex);

    size_t min_insert_block_size_rows_for_materialized_views TSA_GUARDED_BY(mutex);
    size_t min_insert_block_size_bytes_for_materialized_views TSA_GUARDED_BY(mutex);

    std::unique_ptr<ObjectStorageQueueMetadata> temp_metadata;
    std::shared_ptr<ObjectStorageQueueMetadata> files_metadata TSA_GUARDED_BY(mutex);
    StorageObjectStorageConfigurationPtr configuration;
    ObjectStoragePtr object_storage;

    const std::optional<FormatSettings> format_settings;
    /// The settings `format_settings` is built from, where they differ from the defaults.
    const SettingsChanges format_settings_changes;


    std::atomic<bool> startup_finished = false;
    std::atomic<bool> table_is_being_dropped = false;

    void scheduleStreamingTasksImpl() override;

    mutable std::mutex streaming_mutex;
    std::shared_ptr<StorageObjectStorageQueue::FileIterator> streaming_file_iterator;
    struct StreamingTask
    {
        /// Declared before the holder, since they are used by the task.
        UInt64 refresh_epoch = 0;
        /// The polling backoff, accessed only by this task (it never runs concurrently with itself).
        /// It is per task, because with `parallel_inserts` the idle cycles of many tasks would otherwise
        /// add up to one shared backoff, and a reset by the task which found files would not wake the others.
        UInt64 reschedule_interval_ms = 0;
        BackgroundSchedulePoolTaskHolder holder;
    };
    mutable std::mutex streaming_tasks_mutex;
    using StreamingTasks = VectorWithMemoryTracking<std::unique_ptr<StreamingTask>>;
    StreamingTasks streaming_tasks TSA_GUARDED_BY(streaming_tasks_mutex);
    /// Set while `ALTER` waits for the streaming tasks to stop before re-creating them.
    std::atomic<bool> restarting_streaming_tasks{false};
    ObjectStorageQueueBatchSizeOverride max_files_override;

    /// Every committing SELECT has its own file iterator and commits the processed pointer on its own.
    /// With a single pointer (ordered mode without buckets) such queries must not run at the same time.
    class CommittingSelectLocks;

    LoggerPtr log;

    void startup() override;
    void shutdown(bool is_drop) override;

    bool supportsSubsetOfColumns(const ContextPtr & context_) const;
    bool supportsSubcolumns() const override { return true; }
    bool supportsOptimizationToSubcolumns() const override { return false; }
    bool supportsColumnsWithDynamicStructure() const override { return true; }

    /// Returns the metadata handle, or nullptr when the table has not started up or has
    /// already been shut down. The returned handle must stay in scope for as long as anything
    /// borrowed from it (e.g. its table metadata) is used.
    std::shared_ptr<ObjectStorageQueueMetadata> tryGetFilesMetadata() const;

    std::shared_ptr<FileIterator> createFileIterator(ContextPtr local_context, const ActionsDAG::Node * predicate);
    std::shared_ptr<ObjectStorageQueueSource> createSource(
        size_t processor_id,
        const ReadFromFormatInfo & info,
        FormatParserSharedResourcesPtr parser_shared_resources,
        ProcessingProgressPtr progress_,
        std::shared_ptr<StorageObjectStorageQueue::FileIterator> file_iterator,
        std::shared_ptr<ObjectStorageQueueMetadata> metadata,
        size_t max_block_size,
        ContextPtr local_context,
        const std::optional<FormatSettings> & source_format_settings,
        bool commit_once_processed,
        bool is_direct_select,
        bool is_deduplication_v2,
        size_t max_processed_files_override = 0,
        std::shared_ptr<CommittingSelectLockHandle> committing_select_reading = nullptr);

    /// Get number of dependent materialized views.
    size_t getDependencies() const;
    /// Whether the server settings forbid this table to consume files.
    bool isStreamingDisabled() const;
    /// A background thread function,
    /// executing the whole process of reading from object storage
    /// and pushing result to dependent tables.
    void threadFunc(StreamingTask & task, size_t streaming_tasks_index);
    /// Create deactivated streaming tasks.
    StreamingTasks createStreamingTasks(size_t count);
    /// Replace streaming tasks, the old ones must be deactivated.
    void setStreamingTasks(StreamingTasks tasks);
    /// A subset of logic executed by threadFunc.
    bool streamToViews(size_t streaming_tasks_index, UInt64 cycle_epoch);
    /// Remove the per-table gauges of the table with this name from the dimensional metrics,
    /// and its watermarks from `metadata` (which can be null).
    static void removeGaugeMetrics(const StorageID & storage_id, ObjectStorageQueueMetadata * metadata);
    /// Set the last-poll gauge of the table to the current time.
    static void setLastPollTimestamp(const StorageID & storage_id);

    /// Apply after_processing action to successfully processed files.
    void postProcess(
        const StoredObjects & successful_objects,
        UnorderedSetWithMemoryTracking<String> & post_processing_failed_paths,
        const ObjectStorageQueueMetadata & metadata) const;
    /// Commit processed files to keeper as either successful or unsuccessful.
    void commit(
        bool insert_succeeded,
        size_t inserted_rows,
        std::vector<std::shared_ptr<ObjectStorageQueueSource>> & sources,
        ObjectStorageQueueMetadata & metadata,
        time_t transaction_start_time,
        const std::string & exception_message = {},
        int error_code = 0,
        bool rows_persisted = true) const;

    const bool can_be_moved_between_databases;
    /// Set when `zk_path` was expanded from a `{database}` macro, to the database name it was expanded
    /// with. Empty when the path does not depend on the database name.
    std::optional<String> keeper_path_database_name;
    const bool keep_data_in_keeper;

    const bool use_hive_partitioning;

    NamesAndTypesList hive_partition_columns_to_read_from_file_path;
    NamesAndTypesList file_columns;
};

}
