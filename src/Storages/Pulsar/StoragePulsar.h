#pragma once

#include <Common/Macros.h>
#include <Core/BackgroundSchedulePool.h>
#include <Storages/IStreamingStorage.h>
#include <Storages/Pulsar/PulsarConsumer.h>
#include <Storages/Pulsar/PulsarSettings.h>
#include <Storages/Pulsar/Client/Client.h>
#include <Poco/Semaphore.h>

#include <atomic>
#include <map>
#include <mutex>

namespace DB
{

using PulsarConsumerPtr = std::shared_ptr<PulsarConsumer>;
using ProducerPtr = std::unique_ptr<Pulsar::Producer>;

class ReadFromStoragePulsar;

class StoragePulsar final : public IStreamingStorage, WithContext
{
    friend class ReadFromStoragePulsar;
    friend class PulsarSource;

public:
    StoragePulsar(
        const StorageID & table_id_,
        ContextPtr context_,
        const ColumnsDescription & columns_,
        const String & comment,
        const ASTPtr & sql_security_,
        std::unique_ptr<PulsarSettings> pulsar_settings_,
        LoadingStrictnessLevel mode,
        const String & collection_name_,
        bool schema_from_named_collection_);

    ~StoragePulsar() override = default;

    std::string getName() const override { return "Pulsar"; }

    bool isMessageQueue() const override { return true; }

    bool noPushingToViewsOnInserts() const override { return true; }

    void startup() override;
    void shutdown(bool is_drop) override;

    /// The broker identity (topics, subscription, ...) is expanded once in the constructor. A
    /// `{database}` or `{table}` macro used directly in the definition is unfolded and stored on
    /// `CREATE`, but one reached through a macro from the server configuration (e.g. `{topic}` that is
    /// defined as `{table}`) is not, so renaming such a table would switch it to another topic or
    /// subscription on the next load. Reject these renames.
    void checkTableCanBeRenamed(const StorageID & new_name) const override;
    void checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const override;
    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const override;
    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & alter_lock_holder, DDLGuardPtr & ddl_guard) override;
    void drop() override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    SinkToStoragePtr
    write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    /// We want to control the number of rows in a chunk inserted into Pulsar
    bool prefersLargeBlocks() const override { return false; }

    String getFormatName() const { return format_name; }

    /// Put a consumer into the pool: one taken with `popConsumer` or, with `is_new`, a just created one,
    /// which is counted in `created_consumers` at the same time.
    void pushConsumer(PulsarConsumerPtr consumer, bool is_new = false);
    /// Take a free consumer from the pool, waiting at most `timeout` (zero means no waiting).
    /// Returns `nullptr` on timeout or when `is_cancelled` returns true while waiting.
    PulsarConsumerPtr popConsumer(std::chrono::milliseconds timeout, const std::function<bool()> & is_cancelled);

    /// Return a consumer taken with `popConsumer`. A usable consumer goes back to the pool;
    /// an unusable one (see `PulsarConsumer::isUsable`) is closed and its slot is recreated
    /// by the background initialization task.
    void returnConsumer(PulsarConsumerPtr consumer);


    size_t getPollTimeoutMilliseconds() const;
    size_t getPollMaxBatchSize() const;
    size_t getMaxBlockSize() const;
    StreamingHandleErrorMode getStreamingHandleErrorMode() const;
    UInt64 getSkipBrokenMessages() const;

private:
    std::unique_ptr<PulsarSettings> pulsar_settings;

    /// The broker-facing string settings support macro substitution, e.g. {database} and {table}.
    Macros::MacroExpansionInfo macros_info;
    const String format_name;
    const size_t num_consumers;
    const size_t max_rows_per_message;
    const String group_name;
    const String schema_name;
    const String collection_name;
    /// The schema in use comes from the named collection, so the consumer does not use the definer.
    const bool schema_from_named_collection;
    LoggerPtr log;


    Pulsar::Client pulsar_client;

    Names topics;

    std::vector<PulsarConsumerPtr> consumers;
    std::mutex consumers_mutex;
    /// The number of live consumers, both pooled and popped by sources. When it is below
    /// `num_consumers` (a subscribe failure on server startup, or a dropped poisoned consumer),
    /// `init_task` keeps recreating the missing ones until the pool is complete again.
    size_t created_consumers = 0;
    Poco::Semaphore semaphore;
    /// Coordinates direct SELECTs with materialized-view streaming. Both counters are
    /// changed while `consumers_mutex` is held, so a view attached after a direct
    /// read starts waits for that read instead of consuming concurrently.
    std::atomic<size_t> active_mv_streamers{0};
    std::atomic<size_t> active_direct_readers{0};
    BackgroundSchedulePool::TaskHolder streamer;
    BackgroundSchedulePool::TaskHolder init_task;

    /// Owned by the single streaming task; used by `stream_control.claimCycle`.
    UInt64 last_seen_refresh_epoch = 0;

    PulsarConsumerPtr createConsumer();
    /// Create consumers until there are `num_consumers` of them. Throws on the first failure.
    void createConsumers();
    /// The body of `init_task`: retries `createConsumers` until it succeeds.
    void initConsumersFunc();
    ProducerPtr createProducer();

    Names parseTopics(String topic_list) const;

    /// Expands the macros in one of the broker-facing settings and accumulates in `macros_info`
    /// whether the `{database}` and `{table}` macros were used (for the rename check).
    String expandMacros(const String & value);

    void scheduleStreamingTasksImpl() override;

    void streaming();
    /// Whether a streaming cycle may run: the table has dependent views, the server has loaded its
    /// tables, and every view that an insert into the table is pushed to is attached together with
    /// its target table.
    bool checkDependencies(const StorageID & table_id);
    /// A view that an insert into the table is pushed to: the storages that are attached now under
    /// the name of the view and as the target table of a materialized view (null if there is none).
    /// The pointers are only compared, to tell whether the same storages are still there, and are
    /// never dereferenced.
    struct DependentView
    {
        const IStorage * view = nullptr;
        const IStorage * target = nullptr;

        bool operator==(const DependentView &) const = default;
    };
    /// By the name of the view.
    using DependentViews = std::map<String, DependentView>;

    /// The views that an insert into the table is pushed to: its dependent views and, through the
    /// target tables of the materialized ones, their dependent views as well.
    DependentViews getDependentViewsOfInsert(const StorageID & table_id) const;
    /// Adds these views to `views`. Returns false if one of the views, or the target table of
    /// a materialized one, is not attached.
    bool collectDependentViews(const StorageID & table_id, DependentViews & views) const;
    bool streamToViews(UInt64 cycle_epoch);

    ContextMutablePtr addSettings(ContextPtr local_context) const;

    VirtualColumnsDescription createVirtuals();
};

}
