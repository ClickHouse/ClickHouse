#pragma once

#include <Core/Block.h>
#include <Parsers/IAST_fwd.h>
#include <Processors/Chunk.h>
#include <Common/Logger.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/SettingsChanges.h>
#include <Common/SharedMutex.h>
#include <Common/ThreadPool.h>
#include <Common/StringWithMemoryTracking.h>
#include <Interpreters/AsynchronousInsertQueueDataKind.h>
#include <Parsers/StorageID.h>
#include <Interpreters/Context_fwd.h>
#include <base/defines.h>

#include <functional>
#include <future>
#include <optional>
#include <variant>

namespace DB
{

class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;

class AccessRightsElements;

struct Settings;

/// Statistics of a successfully flushed async insert entry,
/// communicated back to the waiting client via the future.
struct AsyncInsertProgress
{
    size_t rows = 0;
    size_t bytes = 0;
};

/// A queue, that stores data for insert queries and periodically flushes it to tables.
/// The data is grouped by table, format and settings of insert query.
class AsynchronousInsertQueue : public WithContext
{
public:
    using Milliseconds = std::chrono::milliseconds;
    using ResultProgress = AsyncInsertProgress;

    AsynchronousInsertQueue(ContextPtr context_, size_t pool_size_, bool flush_on_shutdown_);
    ~AsynchronousInsertQueue();

    struct PushResult
    {
        enum Status
        {
            OK,
            TOO_MUCH_DATA,
        };

        Status status;

        /// Future that allows to wait until the query is flushed.
        /// On success, returns the number of rows/bytes actually written.
        std::future<ResultProgress> future{};

        /// Size of the data accepted into the buffer.
        size_t async_accepted_bytes = 0;

        /// Read buffer that contains extracted
        /// from query data in case of too much data.
        std::unique_ptr<ReadBuffer> insert_data_buffer{};

        /// Block that contains received by Native
        /// protocol data in case of too much data.
        Block insert_block{};
    };

    static void validateSettings(const Settings & settings, LoggerPtr log);

    /// Async inserts never take part in a transaction, explicit or `implicit_transaction`. Inside one, throws NOT_IMPLEMENTED,
    /// or returns true (the caller must insert synchronously) if `throw_on_unsupported_query_inside_transaction` is disabled.
    static bool checkInsideTransaction(const ContextPtr & query_context);

    /// Force flush the whole queue.
    void flushAll();
    void flush(const std::vector<StorageID> & tables);

    PushResult pushQueryWithInlinedData(ASTPtr query, ContextPtr query_context);
    /// `on_success` is called by the flush once the block is stored.
    PushResult pushQueryWithBlock(
        ASTPtr query,
        Block && block,
        ContextPtr query_context,
        std::unique_ptr<MemoryTracker> queued_data_tracker = nullptr,
        std::function<void()> on_success = {});
    size_t getPoolSize() const { return pool_size; }

    /// This method should be called manually because it's not flushed automatically in dtor
    /// because all tables may be already unloaded when we destroy AsynchronousInsertQueue
    void flushAndShutdown();

    struct InsertQuery
    {
    public:
        ASTPtr query;
        /// Never log it, use `serializeQuery` on `query` instead.
        String query_str_with_secrets;
        std::optional<UUID> user_id;
        std::vector<UUID> current_roles;
        /// External (pushed) roles of the originating session. Re-applied via `setUser` on the flush
        /// context so a role that exists only as an external role is not lost or rejected with
        /// `SET_NON_GRANTED_ROLE`. It is not part of the batching key: `current_roles` above holds the
        /// session's *effective* roles (which already include these), so inserts whose effective role
        /// set differs are already never coalesced, and equal effective sets carry identical privileges.
        std::vector<UUID> external_roles;
        /// Credential grant limit of the originating session (null if the session is not limited).
        /// Replayed on the flush context so the deferred insert keeps the token intersection instead of
        /// regaining the full user's rights. Part of the batching key (folded into `hash`) so inserts
        /// with different credential limits are never coalesced into one flush.
        std::shared_ptr<const AccessRightsElements> authentication_grants;
        /// Expiry (VALID UNTIL) of the originating session's authentication method, 0 if none. Carried
        /// over so the deferred flush fails closed if the credential has expired between enqueue and
        /// flush. Part of the batching key (folded into `hash` and compared in `toTupleCmp`) so inserts
        /// made under credentials with different expiries are never coalesced into one flush.
        time_t authentication_valid_until = 0;
        /// Client identity of the originating INSERT query (ClientInfo user names).
        /// Restored on the flush context so currentUser()/user()/authenticatedUser() and
        /// the materialized views triggered by the flush observe the inserting user instead
        /// of an empty string. Part of the batching key so inserts from different identities
        /// (e.g. impersonation, forwarded distributed queries) are never coalesced.
        String current_user;
        String initial_user;
        String authenticated_user;
        /// Client quota key, so `KEYED BY client_key` quotas bill separate buckets per key.
        String quota_key;
        /// Client address and the last forwarded address of the originating INSERT query, so that quotas keyed by
        /// `ip_address` or `forwarded_ip_address` are checked on submission and charged on flush in the same bucket.
        /// Empty unless a quota of the inserting user is keyed by an address: otherwise the address does not matter,
        /// and inserts from different clients are coalesced into one flush. Part of the batching key.
        String quota_client_address;
        String quota_forwarded_address;
        /// The normalized hash of the originating INSERT query, so that quotas keyed by `normalized_query_hash` are checked
        /// on submission and charged on flush in the same bucket. Unset unless a quota of the inserting user is keyed by it.
        /// Part of the batching key.
        std::optional<UInt64> quota_normalized_query_hash;
        /// Host of `initial_address`, which a remote shard over an interserver secret authenticates the user against.
        /// Empty unless the user is restricted to specific hosts, so that inserts from different clients still coalesce.
        /// Part of the batching key.
        String auth_initial_address;
        std::unique_ptr<Settings> settings;

        AsynchronousInsertQueueDataKind data_kind;
        UInt128 hash{};

        InsertQuery(
            const ASTPtr & query_,
            const std::optional<UUID> & user_id_,
            const std::vector<UUID> & current_roles_,
            const std::vector<UUID> & external_roles_,
            const std::shared_ptr<const AccessRightsElements> & authentication_grants_,
            time_t authentication_valid_until_,
            const String & current_user_,
            const String & initial_user_,
            const String & authenticated_user_,
            const String & quota_key_,
            const Settings & settings_,
            AsynchronousInsertQueueDataKind data_kind_,
            const String & quota_client_address_ = {},
            const String & quota_forwarded_address_ = {},
            std::optional<UInt64> quota_normalized_query_hash_ = {},
            const String & auth_initial_address_ = {});

        InsertQuery(const InsertQuery & other);
        InsertQuery & operator=(const InsertQuery & other);
        bool operator==(const InsertQuery & other) const;
        [[nodiscard]] StorageID getStorageID() const;

    private:
        /// `authentication_grants` is compared by content in `operator==` (a shared_ptr would compare
        /// identity, which is inconsistent with the content-based hash), so it is not part of this tuple.
        [[nodiscard]] auto toTupleCmp() const { return std::tie(data_kind, query_str_with_secrets, user_id, current_roles, authentication_valid_until, current_user, initial_user, authenticated_user, quota_key, quota_client_address, quota_forwarded_address, quota_normalized_query_hash, auth_initial_address, setting_changes); }

        std::vector<SettingChange> setting_changes;
    };

private:
    struct DataChunk : public std::variant<StringWithMemoryTracking, Block>
    {
        using std::variant<StringWithMemoryTracking, Block>::variant;

        [[nodiscard]] size_t byteSize() const
        {
            return std::visit([]<typename T>(const T & arg)
            {
                if constexpr (std::is_same_v<T, Block>)
                    return arg.bytes();
                else
                    return arg.size();
            }, *this);
        }

        [[nodiscard]] AsynchronousInsertQueueDataKind getDataKind() const
        {
            if (std::holds_alternative<Block>(*this))
                return AsynchronousInsertQueueDataKind::Preprocessed;
            return AsynchronousInsertQueueDataKind::Parsed;
        }

        [[nodiscard]] bool empty() const
        {
            return std::visit([]<typename T>(const T & arg)
            {
                if constexpr (std::is_same_v<T, Block>)
                    return arg.rows() == 0;
                else
                    return arg.empty();
            }, *this);
        }

        [[nodiscard]] const StringWithMemoryTracking * asString() const { return std::get_if<StringWithMemoryTracking>(this); }
        [[nodiscard]] const Block * asBlock() const { return std::get_if<Block>(this); }
    };

    struct InsertData
    {
        struct Entry
        {
        public:
            DataChunk chunk;
            const String query_id;
            const String async_dedup_token;
            const String format;
            /// Keeps the queued bytes charged to the user that pushed them until the flush frees them.
            const std::unique_ptr<MemoryTracker> queued_data_tracker;
            const std::chrono::time_point<std::chrono::system_clock> create_time;
            NameToNameMap query_parameters;
            /// Called once by the flush after the entry's data is stored, before the flush is logged.
            std::function<void()> on_success;

            Entry(
                DataChunk && chunk_,
                String && query_id_,
                const String & async_dedup_token_,
                const String & format_,
                std::unique_ptr<MemoryTracker> queued_data_tracker_);

            void resetChunk();
            void runOnSuccess();
            void finish(ResultProgress result = {});
            void finish(std::exception_ptr exception_);

            /// Increments `FailedAsyncInsertQuery` for this entry, at most once. `finish` with an exception
            /// calls it too; calling it earlier attributes the failure to the current thread group, e.g. to
            /// the flush query, before the flush takes the snapshot of its profile events for the quotas.
            void countFailure();

            std::future<ResultProgress> getFuture() { return promise.get_future(); }
            bool isFinished() const { return finished; }

        private:
            std::promise<ResultProgress> promise;
            std::atomic_bool finished = false;
            std::atomic_bool failure_counted = false;
        };

        InsertData()
            : ready_future(ready_promise.get_future().share())
        { }

        explicit InsertData(Milliseconds timeout_ms_)
            : ready_future(ready_promise.get_future().share())
            , timeout_ms(timeout_ms_)
        { }

        ~InsertData()
        {
            finishFlushOfKey();

            /// Each entry's data already went back to whoever is charged for it (see `resetChunk`); what remains,
            /// the entries and list themselves, is queue bookkeeping not charged to whichever query flushes it.
            for (auto & entry : entries)
                entry->resetChunk();

            {
                ServerOwnedMemoryScope queued_data_not_charged_to_the_flush;
                entries.clear();
            }

            ready_promise.set_value();

            if (in_flight_flushes && in_flight_flushes->fetch_sub(1) == 1)
                in_flight_flushes->notify_all();
        }

        void trackFlush(std::atomic<size_t> & counter)
        {
            chassert(!in_flight_flushes);
            in_flight_flushes = &counter;
            ++counter;
        }

        /// Tells the queue shard that the flush of this batch is finished, at most once: either before the clients are
        /// notified of its success, or when the batch is destroyed on any other path.
        void finishFlushOfKey()
        {
            if (auto callback = std::exchange(flush_of_key_finished, {}))
                callback();
        }

        using EntryPtr = std::shared_ptr<Entry>;

        std::list<EntryPtr> entries;
        std::promise<void>  ready_promise;
        std::shared_future<void> ready_future;
        size_t size_in_bytes = 0;
        Milliseconds timeout_ms = Milliseconds::zero();
        std::atomic<size_t> * in_flight_flushes = nullptr;
        std::function<void()> flush_of_key_finished;
        /// The batch was flushed at once because inserts with its key are not batched (see `QueueShard::key_states`).
        bool flushed_without_batching = false;
    };

    using InsertDataPtr = std::unique_ptr<InsertData>;

    struct Container
    {
        InsertQuery key;
        InsertDataPtr data;
    };

    /// Ordered container
    /// Key is a timestamp of the first insert into batch.
    /// Used to detect for how long the batch is active, so we can dump it by timer.
    /// Must be a multimap: two queries with different keys may theoretically compute the same deadline.
    using Queue = std::multimap<std::chrono::steady_clock::time_point, Container>;
    using QueueIterator = Queue::iterator;
    using QueueIteratorByKey = std::unordered_map<UInt128, QueueIterator>;

    using OptionalTimePoint = std::optional<std::chrono::steady_clock::time_point>;

    struct QueueShard
    {
        mutable std::mutex mutex;
        mutable std::condition_variable are_tasks_available;
        /// Counts batches removed by producers or the deadline worker, including those
        /// still waiting for pool admission. Released when the batch is destroyed.
        std::atomic<size_t> in_flight_flushes{0};

        Queue queue TSA_GUARDED_BY(mutex);
        QueueIteratorByKey iterators TSA_GUARDED_BY(mutex);

        OptionalTimePoint last_insert_time TSA_GUARDED_BY(mutex);
        /// Time of the last insert, including those flushed without batching, which `last_insert_time` skips so that they
        /// do not raise the busy timeout. A stream of such inserts must not make the shard look idle for that long.
        OptionalTimePoint last_arrival_time TSA_GUARDED_BY(mutex);
        std::chrono::milliseconds busy_timeout_ms TSA_GUARDED_BY(mutex) {};

        struct KeyState
        {
            /// The last batch with this key flushed by its deadline had a single entry, whose client waits for the flush:
            /// waiting did not batch anything.
            bool waited_alone = false;
            /// Batches with this key taken from the queue whose flush is not finished, including those waiting for the pool.
            size_t flushes_in_progress = 0;
            /// Inserts with this key flushed at once since the last batch with it waited for its deadline.
            size_t flushes_without_batching = 0;
        };
        /// After this many inserts with a key are flushed at once, the next one waits for its busy timeout again, so that
        /// inserts of other clients that started inserting with the key meanwhile are batched with it.
        static constexpr size_t max_flushes_without_batching = 16;
        /// Keys with a flush in progress or with `waited_alone`. An insert with a key that waited alone and has no flush
        /// in progress is flushed at once: every earlier insert with the key is finished, and none is waiting to be batched.
        std::unordered_map<UInt128, KeyState> key_states TSA_GUARDED_BY(mutex);
        /// Idle keys that waited alone are dropped when `key_states` reaches this size. Keys with a flush in progress stay,
        /// so the size is then set to twice the number of keys left: the keys visited are paid for by the keys added since.
        static constexpr size_t min_key_states_to_drop_idle = 10000;
        size_t key_states_to_drop_idle TSA_GUARDED_BY(mutex) = min_key_states_to_drop_idle;
    };

    /// Times of the two most recent queue flushes.
    /// Used to calculate adaptive timeout.
    struct QueueShardFlushTimeHistory
    {
    public:
        using TimePoints = std::pair<OptionalTimePoint, OptionalTimePoint>;
        TimePoints getRecentTimePoints() const;
        void updateWithCurrentTime();

    private:
        mutable SharedMutex mutex;
        TimePoints time_points;
    };

    const size_t pool_size;
    const bool flush_on_shutdown;

    /// Batches and jobs point into these vectors: `InsertData::in_flight_flushes` refers to a shard, and
    /// `processData` receives the shard's flush time history by reference. Keep them declared before
    /// `pool` and `dump_by_first_update_threads`, so they are destroyed after the threads that use them.
    std::vector<QueueShard> queue_shards;
    std::vector<QueueShardFlushTimeHistory> flush_time_history_per_queue_shard;

    /// Logic and events behind queue are as follows:
    ///  - async_insert_busy_timeout_ms:
    ///   if queue is active for too long and there are a lot of rapid inserts, then we dump the data, so it doesn't
    ///   grow for a long period of time and users will be able to select new data in deterministic manner.
    ///
    /// During processing incoming INSERT queries we can also check whether the maximum size of data in buffer is reached
    /// (async_insert_max_data_size setting). If so, then again we dump the data.

    std::atomic<bool> shutdown{false};
    std::atomic<bool> flush_stopped{false};

    /// A mutex that prevents concurrent forced flushes of queue.
    mutable std::mutex flush_mutex;

    /// Dump the data only inside this pool.
    ThreadPool pool;

    /// Uses async_insert_busy_timeout_ms and processBatchDeadlines()
    std::vector<ThreadFromGlobalPool> dump_by_first_update_threads;

    LoggerPtr log = getLogger("AsynchronousInsertQueue");

    PushResult pushDataChunk(
        ASTPtr query,
        DataChunk && chunk,
        ContextPtr query_context,
        std::unique_ptr<MemoryTracker> queued_data_tracker,
        std::function<void()> on_success = {});

    Milliseconds getBusyWaitTimeoutMs(
        const Settings & settings,
        const QueueShard & shard,
        const QueueShardFlushTimeHistory::TimePoints & flush_time_points,
        std::chrono::steady_clock::time_point now) const TSA_REQUIRES(shard.mutex);

    void preprocessInsertQuery(const ASTPtr & query, const ContextPtr & query_context);

    /// Call it for every batch taken from the queue to be flushed, under the shard mutex.
    static void startFlushOfKey(QueueShard & shard, UInt128 key_hash, InsertData & data) TSA_REQUIRES(shard.mutex);

    void processBatchDeadlines(size_t shard_num);
    void scheduleDataProcessingJob(const InsertQuery & key, InsertDataPtr data, ContextPtr global_context, size_t shard_num, ThreadGroupPtr current_query_thread_group = nullptr);

    /// Call it for every entry that leaves the queue, whether it is flushed or dropped.
    /// 'AsynchronousInsertQueueSize' and 'AsynchronousInsertQueueBytes' are increased when
    /// an entry enters the queue, so a caller that forgets this leaves both metrics too high.
    static void discountFromQueueMetrics(const InsertData & data);

    void processData(
        const InsertQuery & key, InsertDataPtr data, ContextPtr global_context, ThreadGroupPtr current_query_thread_group, QueueShardFlushTimeHistory & queue_shard_flush_time_history);

    template <typename LogFunc>
    static Chunk processEntriesWithParsing(
        const InsertQuery & key,
        const InsertDataPtr & data,
        const Block & header,
        const ContextPtr & insert_context,
        LoggerPtr logger,
        LogFunc && add_to_async_insert_log);

    template <typename LogFunc>
    static Chunk processPreprocessedEntries(
        const InsertDataPtr & data,
        const Block & header,
        const ContextPtr & context_,
        LoggerPtr logger,
        LogFunc && add_to_async_insert_log);

    static void countFailureOfUnfinishedEntries(const InsertData & data);

    template <typename E>
    static void finishWithException(const ASTPtr & query, const std::list<InsertData::EntryPtr> & entries, const E & exception);

    static std::vector<std::string> getInsertQueryIds(InsertData & data);

    void clear();

public:
    auto getQueueLocked(size_t shard_num) const TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        const auto & shard = queue_shards[shard_num];
        std::unique_lock lock(shard.mutex);
        return std::make_pair(std::ref(shard.queue), std::move(lock));
    }
};

}
