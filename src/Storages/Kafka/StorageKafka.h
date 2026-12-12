#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Storages/IStorage.h>
#include <Storages/Kafka/KafkaConfigLoader.h>
#include <Storages/Kafka/KafkaConsumer.h>
#include <Storages/Kafka/Kafka_fwd.h>
#include <Storages/IStreamingStorage.h>
#include <Common/Macros.h>
#include <Common/SettingsChanges.h>
#include <Common/ThreadPool_fwd.h>

#include <Poco/Semaphore.h>

#include <condition_variable>
#include <mutex>
#include <atomic>

namespace DB
{

namespace AWSMSKIAMAuth { struct OAuthBearerTokenRefreshContext; }

struct KafkaSettings;
class ReadFromStorageKafka;

using KafkaConsumerPtr = std::shared_ptr<KafkaConsumer>;

/** Implements a Kafka queue table engine that can be used as a persistent queue / buffer,
  * or as a basic building block for creating pipelines with a continuous insertion / ETL.
  */
class StorageKafka final : public IStreamingStorage, WithContext
{
public:
    StorageKafka(
        const StorageID & table_id_,
        ContextPtr context_,
        const ColumnsDescription & columns_,
        const String & comment,
        const ASTPtr & sql_security_,
        std::unique_ptr<KafkaSettings> kafka_settings_,
        const String & collection_name_,
        bool schema_from_named_collection_);

    ~StorageKafka() override;

    std::string getName() const override { return Kafka::TABLE_ENGINE_NAME; }

    bool isMessageQueue() const override { return true; }

    bool noPushingToViewsOnInserts() const override { return true; }

    void startup() override;
    void shutdown(bool is_drop) override;

    void renameInMemory(const StorageID & new_table_id) override;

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

    /// A streaming query reads the partitions with its own consumer, see `KafkaStreamSource`.
    bool supportsStreaming() const override { return true; }
    bool reportsStreamingCursor() const override { return true; }

    SinkToStoragePtr write(
        const ASTPtr & query,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        ContextPtr context,
        bool async_insert) override;

    /// We want to control the number of rows in a chunk inserted into Kafka
    bool prefersLargeBlocks() const override { return false; }

    void pushConsumer(KafkaConsumerPtr consumer);
    KafkaConsumerPtr popConsumer(std::chrono::milliseconds timeout);

    const auto & getFormatName() const { return format_name; }

    StreamingHandleErrorMode getStreamingHandleErrorMode() const;

    struct SafeConsumers
    {
        std::shared_ptr<IStorage> storage_ptr;
        std::unique_lock<std::mutex> lock;
        std::vector<KafkaConsumerPtr> & consumers;
    };

    SafeConsumers getSafeConsumers() { return {shared_from_this(), std::unique_lock(mutex), consumers};  }

    bool supportsColumnsWithDynamicStructure() const override { return true; }
    bool supportsSubcolumns() const override { return true; }

    const KafkaSettings & getKafkaSettings() const { return *kafka_settings; }

    /// Returns the existing OAuth context, or installs `candidate` if none exists yet. Thread-safe.
    std::shared_ptr<AWSMSKIAMAuth::OAuthBearerTokenRefreshContext>
    ensureOAuthContext(std::shared_ptr<AWSMSKIAMAuth::OAuthBearerTokenRefreshContext> candidate)
    {
        std::lock_guard lock(oauth_context_mutex);
        if (!oauth_context)
            oauth_context = std::move(candidate);
        return oauth_context;
    }

private:
    void readStream(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        const SelectQueryInfo & query_info,
        ContextPtr query_context);

    friend class ReadFromStorageKafka;

    // Configuration and state
    std::unique_ptr<KafkaSettings> kafka_settings;
    Macros::MacroExpansionInfo macros_info;
    const Names topics;
    const String brokers;
    const String group;
    const String client_id;
    const String format_name;
    const size_t max_rows_per_message;
    const String schema_name;
    const size_t num_consumers; /// total number of consumers
    LoggerPtr log;
    const bool intermediate_commit;
    const SettingsChanges settings_adjustments;

    mutable std::mutex oauth_context_mutex;
    std::shared_ptr<AWSMSKIAMAuth::OAuthBearerTokenRefreshContext> oauth_context TSA_GUARDED_BY(oauth_context_mutex);

    std::vector<KafkaConsumerPtr> consumers;

    std::mutex mutex;
    std::condition_variable cv;
    std::condition_variable cleanup_cv;

    // Stream thread
    struct TaskContext
    {
        BackgroundSchedulePoolTaskHolder holder;
        std::atomic<bool> stream_cancelled {false};
        UInt64 last_seen_refresh_epoch = 0;
        explicit TaskContext(BackgroundSchedulePoolTaskHolder&& task_) : holder(std::move(task_))
        {
        }
    };
    std::vector<std::shared_ptr<TaskContext>> tasks;
    bool thread_per_consumer = false;

    std::unique_ptr<ThreadFromGlobalPool> cleanup_thread;

    /// The Kafka client has no threads of its own, so the sessions of the consumers in their
    /// consumer group are kept alive by these tasks: a consumer can spend more than the session
    /// timeout on writing one block, and it stays a member of the group while it waits in the
    /// pool to be used again.
    /// A task for every consumer: a heartbeat waits for the answer of the group coordinator, for
    /// as long as the session timeout when the answer does not come, and the other consumers of
    /// the table must not lose their sessions meanwhile.
    std::vector<BackgroundSchedulePoolTaskHolder> heartbeat_tasks;

    /// Creates KafkaConsumer object without real consumer (`Kafka::GroupConsumer`)
    KafkaConsumerPtr createKafkaConsumer(size_t consumer_number);
    /// Returns full consumer related configuration, also the configuration
    /// contains global kafka properties.
    KafkaConfigLoader::ConsumerConfiguration getConsumerConfiguration(size_t consumer_number);
    /// Returns full producer related configuration, also the configuration
    /// contains global kafka properties.
    KafkaConfigLoader::ProducerConfiguration getProducerConfiguration();

    /// If named_collection is specified.
    String collection_name;
    /// The schema in use comes from the named collection, so the consumer does not use the definer.
    const bool schema_from_named_collection;

    void scheduleStreamingTasksImpl() override;

    void threadFunc(size_t idx);
    void heartbeatFunc(size_t consumer_index);

    size_t getPollMaxBatchSize() const;
    size_t getMaxBlockSize() const;
    size_t getPollTimeoutMillisecond() const;
    size_t getSchemaRegistrySkipBytes() const;

    bool streamToViews(UInt64 cycle_epoch);

    void cleanConsumersByTTL();
    void cleanConsumers();
    /// Makes the consumers that wait for a broker look at the flags of the table, see `Kafka::Net::InterruptionScope`.
    void notifyConsumers();
    /// Makes the detached consumers leave the consumer group. Must be called without `mutex`.
    void closeConsumers(std::vector<KafkaConsumer::GroupConsumerPtr> & consumers_to_close);
};

}
