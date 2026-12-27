#pragma once

#include <atomic>
#include <mutex>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Storages/IStorage.h>
#include <Storages/NATS/NATSConnection.h>
#include <Storages/NATS/NATSSettings.h>
#include <Storages/NATS/NATS_fwd.h>
#include <Poco/Semaphore.h>
#include <Storages/IStreamingStorage.h>
#include <Common/thread_local_rng.h>

namespace DB
{

class INATSConsumer;
using INATSConsumerPtr = std::shared_ptr<INATSConsumer>;

class INATSProducer;
using INATSProducerPtr = std::unique_ptr<INATSProducer>;

struct NATSSettings;

class StorageNATS final : public IStreamingStorage, WithContext
{
public:
    StorageNATS(
        const StorageID & table_id_,
        ContextPtr context_,
        const ColumnsDescription & columns_,
        const String & comment,
        std::unique_ptr<NATSSettings> nats_settings_,
        LoadingStrictnessLevel mode,
        bool authentication_determined_by_table_,
        bool destination_from_server_config_,
        bool fresh_definition_);

    ~StorageNATS() override;

    std::string getName() const override { return NATS::TABLE_ENGINE_NAME; }

    bool isMessageQueue() const override { return true; }

    /// A streaming query reads a JetStream stream with its own ephemeral consumer, see `NATSStreamSource`.
    /// The core NATS has no persistence, so there is nothing to stream from with a cursor.
    bool supportsStreaming() const override { return !getStreamName().empty(); }
    bool reportsStreamingCursor() const override { return supportsStreaming(); }

    bool noPushingToViewsOnInserts() const override { return true; }

    void startup() override;
    void shutdown(bool is_drop) override;
    /// Stops consuming but keeps `shutdown_called` unset and the event loop running, so inserts into the table still publish.
    void stopBackgroundWrites() override;
    bool hasBackgroundWrites() const override { return true; }
    ActionLock getActionLock(StorageActionBlockType action_type) override;

    /// This is a bad way to let storage know in shutdown() that table is going to be dropped. There are some actions which need
    /// to be done only when table is dropped (not when detached). Also connection must be closed only in shutdown, but those
    /// actions require an open connection. Therefore there needs to be a way inside shutdown() method to know whether it is called
    /// because of drop query. And drop() method is not suitable at all, because it will not only require to reopen connection, but also
    /// it can be called considerable time after table is dropped (for example, in case of Atomic database), which is not appropriate for the case.
    void checkTableCanBeDropped([[ maybe_unused ]] ContextPtr query_context) const override { drop_table = true; }

    /// Always return virtual columns in addition to required columns
    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr local_context,
        QueryProcessingStage::Enum /* processed_stage */,
        size_t /* max_block_size */,
        size_t /* num_streams */) override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override;

    /// We want to control the number of rows in a chunk inserted into NATS
    bool prefersLargeBlocks() const override { return false; }

    void pushConsumer(INATSConsumerPtr consumer);
    INATSConsumerPtr popConsumer();
    INATSConsumerPtr popConsumer(std::chrono::milliseconds timeout);

    /// Makes the streaming task subscribe the consumers again before its next cycle.
    void markConsumersNotReady() { consumers_ready.store(false); }

    const String & getFormatName() const { return format_name; }

private:
    String getStreamName() const;
    String getConsumerName() const;

    ContextMutablePtr nats_context;
    std::unique_ptr<NATSSettings> nats_settings;
    std::vector<String> subjects;

    const String format_name;
    const String schema_name;
    size_t num_consumers;
    size_t max_rows_per_message;

    LoggerPtr log;

    /// Serializes `createConsumers`, which both background tasks call.
    std::mutex consumers_setup_mutex;
    NATSConfiguration configuration;

    std::atomic<size_t> num_created_consumers = 0;
    Poco::Semaphore semaphore;
    /// Stops the consumers, unlike `shutdown_called`, which also stops the producers. Declared before them, as they keep a reference.
    std::atomic<bool> consumers_stopped{false};
    std::mutex consumers_mutex;
    std::vector<INATSConsumerPtr> consumers; /// available NATS consumers
    /// All the consumers, also those that sources hold, for the tasks that keep their connections alive. Only appended to.
    std::mutex created_consumers_mutex;
    std::vector<INATSConsumerPtr> created_consumers TSA_GUARDED_BY(created_consumers_mutex);
    std::vector<INATSConsumerPtr> getCreatedConsumers();

    /// The connections of the streaming reads (`STREAM`), which `idleConsumersFunc` keeps alive.
    std::mutex stream_connections_mutex;
    std::vector<std::weak_ptr<NATSStreamConnection>> stream_connections TSA_GUARDED_BY(stream_connections_mutex);
    std::vector<NATSStreamConnectionPtr> getStreamConnections();

    /// Whether the consumers in the pool were connected when they were checked last, see `maintainIdleConsumers`.
    std::atomic<bool> consumers_connected{false};

    /// Only used by `initializeConsumersFunc`.
    String last_initialize_error;

    std::mutex task_mutex;
    BackgroundSchedulePoolTaskHolder streaming_task;
    BackgroundSchedulePoolTaskHolder initialize_consumers_task;
    /// Keep the connections of all consumers (`INATSConsumer::keepAlive`) and of the streaming reads alive, and connect again the lost ones
    /// (`INATSConsumer::reconnectIfNeeded`), also while the streaming task or a source is busy. Separate, so that a slow
    /// reconnect does not hold back the keepalive of the other connections.
    BackgroundSchedulePoolTaskHolder idle_consumers_task;
    BackgroundSchedulePoolTaskHolder reconnect_consumers_task;

    /// True if consumers have subscribed to all subjects
    std::atomic<bool> consumers_ready{false};

    /// One-shot request from STOP/PAUSE: unsubscribe and drop buffered messages.
    std::atomic<bool> subscription_stale{false};

    /// Shared by `initializeConsumersFunc` and `threadFunc`, which can run concurrently, so it is atomic
    /// and claimed via the CAS overload of `StreamingBackgroundControl::claimCycle`.
    std::atomic<UInt64> last_seen_refresh_epoch = 0;

    mutable std::atomic<bool> drop_table = false;
    bool throw_on_startup_failure;
    bool fresh_definition;

    void scheduleStreamingTasksImpl() override;

    INATSConsumerPtr createConsumer() TSA_REQUIRES(consumers_setup_mutex);
    INATSProducerPtr createProducer(String subject);

    bool isSubjectInSubscriptions(const std::string & subject);

    /// Functions working in the background
    void initializeConsumersFunc();
    void threadFunc();
    void idleConsumersFunc();
    void reconnectConsumersFunc();

    /// Connects (with `nats_startup_connect_tries` attempts). Throws `CANNOT_CONNECT_NATS`.
    void connectWithRetries(NATSConnection & connection) const;
    String connectionInfoForLog() const;

    void createConsumers();

    bool subscribeConsumers();
    /// Answers the `PING` of the server on the connections of the consumers in the pool, and connects again (and
    /// subscribes again) the ones that lost their connection. Returns the error of the first consumer that cannot
    /// connect, empty if all of them are connected.
    String maintainIdleConsumers();
    /// With `discard_unread`, the core NATS messages that were received but not read are dropped (a deliberate unsubscribe).
    void unsubscribeConsumers(bool discard_unread);
    /// Unsubscribes the consumers in the pool which are still subscribed, without touching `consumers_ready`.
    void unsubscribeHandedBackConsumers();

    static Names parseList(const String & list, char delim);
    static String getTableBasedName(String name, const StorageID & table_id);
    static VirtualColumnsDescription createVirtuals(StreamingHandleErrorMode handle_error_mode);

    void readStream(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        const SelectQueryInfo & query_info,
        ContextPtr local_context);

    ContextMutablePtr addSettings(ContextPtr context) const;
    size_t getMaxBlockSize() const;
    void deactivateTask(BackgroundSchedulePoolTaskHolder & task);

    bool streamToViews(UInt64 cycle_epoch);
    bool checkDependencies(const StorageID & table_id);
};

}
