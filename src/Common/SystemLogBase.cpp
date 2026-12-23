#include <Interpreters/AsynchronousMetricLog.h>
#include <Interpreters/CrashLog.h>
#include <Interpreters/ErrorLog.h>
#include <Interpreters/MetricLog.h>
#include <Interpreters/AggregatedZooKeeperLog.h>
#include <Interpreters/TransposedMetricLog.h>
#include <Interpreters/BucketedMetricLog.h>
#include <Interpreters/OpenTelemetrySpanLog.h>
#include <Interpreters/PartLog.h>
#include <Interpreters/BackgroundSchedulePoolLog.h>
#include <Interpreters/QueryMetricLog.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/QueryThreadLog.h>
#include <Interpreters/QueryViewsLog.h>
#include <Interpreters/SessionLog.h>
#include <Interpreters/TextLog.h>
#include <Interpreters/TraceLog.h>
#include <Interpreters/FilesystemCacheLog.h>
#include <Interpreters/ObjectStorageQueueLog.h>
#include <Interpreters/IcebergMetadataLog.h>
#include <Interpreters/DeltaMetadataLog.h>
#include <Common/MemoryTrackerUntrackedAllocationsBlockerInThread.h>
#if CLICKHOUSE_CLOUD
#include <Interpreters/DistributedCacheLog.h>
#include <Interpreters/DistributedCacheServerLog.h>
#endif
#include <Interpreters/FilesystemReadPrefetchesLog.h>
#include <Interpreters/ProcessorsProfileLog.h>
#include <Interpreters/ZooKeeperConnectionLog.h>
#include <Interpreters/ZooKeeperLog.h>
#include <Interpreters/TransactionsInfoLog.h>
#include <Interpreters/AsynchronousInsertLog.h>
#include <Interpreters/BackupLog.h>
#include <Interpreters/PeriodicLog.h>
#include <Interpreters/DeadLetterQueue.h>
#include <Interpreters/PredicateStatisticsLog.h>
#include <Common/BlobStorageLogWriter.h>

#include <Common/DimensionalMetrics.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ProfileEventsNonZeroCounters.h>
#include <Common/SelfContained.h>
#include <Common/SystemLogBase.h>
#include <Common/ThreadPool.h>
#include <Common/assert_cast.h>
#include <Core/Field.h>
#include <Interpreters/ClientInfo.h>
#include <Parsers/StorageID.h>
#include <Poco/Net/SocketAddress.h>

#include <Common/logger_useful.h>


namespace DimensionalMetrics
{
    extern MetricFamily & SystemLogFlushes;
    extern MetricFamily & SystemLogFlushedRows;
    extern MetricFamily & SystemLogDroppedRows;
}

namespace DB
{

/// Heap-owning value types used inside log elements that are self-contained (own their data, no shared
/// ownership) but cannot be reflected by boost::pfr. Trusted wholesale by the self-containment gate below.
///
/// Field (and Array/Map/Tuple, which are containers of Field) is a known limitation of the gate: its
/// CustomType alternative is backed by a std::shared_ptr<const CustomTypeImpl>, so the type can carry
/// shared ownership that the gate cannot see through and will still report as Ok. This is deliberate:
/// the gate is a cheap compile-time tripwire, not a proof, and Field is pervasive in log elements. The
/// elements that use these types (CrashLog, MetricLog, ZooKeeperConnectionLog) only ever store scalar
/// and string values, never a CustomType; the runtime memory-tracking sanitizer covers what the gate
/// cannot. Do not store a Field that may hold a CustomType in a log element.
template <> struct SelfContainedLeaf<Field> : std::true_type {};
template <> struct SelfContainedLeaf<Array> : std::true_type {};
template <> struct SelfContainedLeaf<Map> : std::true_type {};
template <> struct SelfContainedLeaf<Tuple> : std::true_type {};
template <> struct SelfContainedLeaf<ProfileEvents::NonZeroCounters> : std::true_type {};
template <> struct SelfContainedLeaf<StorageID> : std::true_type {};
template <> struct SelfContainedLeaf<Poco::Net::SocketAddress> : std::true_type {};
template <> struct SelfContainedLeaf<OpenTelemetry::SpanAttribute> : std::true_type {};
/// Manually audited: after its SocketAddress members became values, ClientInfo holds no shared/borrowed
/// heap. It is not an aggregate (has a constructor), so it cannot be recursed - keep this audited if new
/// members are added.
template <> struct SelfContainedLeaf<ClientInfo> : std::true_type {};

namespace ErrorCodes
{
    extern const int TIMEOUT_EXCEEDED;
    extern const int ABORTED;
}

ISystemLog::~ISystemLog() = default;

namespace SystemLogMetrics
{

void createQueueCounters(const String & database, const String & table)
{
    DimensionalMetrics::add(DimensionalMetrics::SystemLogDroppedRows, {database, table, "queue_full"}, 0);
}

void createFlushCounters(const String & database, const String & table)
{
    DimensionalMetrics::add(DimensionalMetrics::SystemLogFlushes, {database, table, "success"}, 0);
    DimensionalMetrics::add(DimensionalMetrics::SystemLogFlushes, {database, table, "failure"}, 0);
    DimensionalMetrics::add(DimensionalMetrics::SystemLogFlushedRows, {database, table}, 0);
    DimensionalMetrics::add(DimensionalMetrics::SystemLogDroppedRows, {database, table, "flush_failed"}, 0);
}

void onFlushSuccess(const String & database, const String & table, size_t rows)
{
    DimensionalMetrics::add(DimensionalMetrics::SystemLogFlushes, {database, table, "success"});
    DimensionalMetrics::add(DimensionalMetrics::SystemLogFlushedRows, {database, table}, static_cast<DimensionalMetrics::Value>(rows));
}

void onFlushFailure(const String & database, const String & table, size_t rows)
{
    DimensionalMetrics::add(DimensionalMetrics::SystemLogFlushes, {database, table, "failure"});
    DimensionalMetrics::add(
        DimensionalMetrics::SystemLogDroppedRows, {database, table, "flush_failed"}, static_cast<DimensionalMetrics::Value>(rows));
}

void onQueueFull(const String & database, const String & table, size_t rows)
{
    DimensionalMetrics::add(
        DimensionalMetrics::SystemLogDroppedRows, {database, table, "queue_full"}, static_cast<DimensionalMetrics::Value>(rows));
}

}


SystemLogQueueBase::SystemLogQueueBase(const SystemLogQueueSettings & settings_)
    : log(getLogger("SystemLogQueue (" + settings_.database + "." +settings_.table + ")"))
    , settings(settings_)

{
    if (settings.turn_off_logger)
        log->setLevel(0);

    SystemLogMetrics::createQueueCounters(settings.database, settings.table);
}

SystemLogQueueBase::~SystemLogQueueBase() = default;

SystemLogQueueBase::Batch::~Batch() = default;

template <typename LogElement>
SystemLogQueue<LogElement>::SystemLogQueue(const SystemLogQueueSettings & settings_)
    : SystemLogQueueBase(settings_)
{
    queue.reserve(settings.reserved_size_rows);
}

static thread_local bool recursive_push_call = false;

template <typename LogElement>
void SystemLogQueue<LogElement>::push(LogElement && element)
{
    /// It is possible that the method will be called recursively.
    /// Better to drop these events to avoid complications.
    if (recursive_push_call)
        return;
    recursive_push_call = true;
    SCOPE_EXIT({ recursive_push_call = false; });

    /// The element is built and this method is called from SystemLogQueue::add() while a
    /// MemoryTrackerBlockerInThread / MemoryTrackerUntrackedAllocationsBlockerInThread are held, so the
    /// element and the queue growth below are already excluded from the query/user memory accounting.

    /// Should not log messages under mutex.
    bool buffer_size_rows_flush_threshold_exceeded = false;

    {
        std::unique_lock lock(mutex);

        if (is_shutdown)
            return;

        if (queue.size() == settings.buffer_size_rows_flush_threshold)
        {
            buffer_size_rows_flush_threshold_exceeded = true;

            // The queue more than half full, time to flush.
            // We only check for strict equality, because messages are added one
            // by one, under exclusive lock, so we will see each message count.
            // It is enough to only wake the flushing thread once, after the message
            // count increases past half available size.

            const auto last_log_index = queue_front_index + queue.size();
            notifyFlushUnlocked(last_log_index, /* should_prepare_tables_anyway */ false);
        }

        if (queue.size() >= settings.max_size_rows)
        {
            chassert(queue.size() == settings.max_size_rows);

            // Ignore all further entries until the queue is flushed.
            // To the next batch we add a log message about how much we have lost
            ++ignored_logs;
            return;
        }

        queue.push_back(std::move(element));
    }

    if (buffer_size_rows_flush_threshold_exceeded)
        logFlushThresholdReached();
}

/// `typeid(*this)` is the type of the queue of a particular system log, such as `DB::SystemLogQueue<DB::QueryLogElement>`.
void SystemLogQueueBase::logFlushThresholdReached()
{
    LOG_INFO(log, "Queue is half full for system log '{}'. buffer_size_rows_flush_threshold {}",
             demangle(typeid(*this).name()), settings.buffer_size_rows_flush_threshold);
}

void SystemLogQueueBase::handleCrash()
{
    if (settings.notify_flush_on_crash)
    {
        waitFlush(getLastLogIndex(),  /* should_prepare_tables_anyway */ true);
    }
}

void SystemLogQueueBase::notifyFlushUnlocked(Index expected_flushed_index, bool should_prepare_tables_anyway)
{
    if (should_prepare_tables_anyway)
        requested_prepare_tables = std::max(requested_prepare_tables, expected_flushed_index);

    requested_flush_index = std::max(requested_flush_index, expected_flushed_index);

    flush_event.notify_all();
}

void SystemLogQueueBase::notifyFlush(Index expected_flushed_index, bool should_prepare_tables_anyway)
{
    std::lock_guard lock(mutex);
    notifyFlushUnlocked(expected_flushed_index, should_prepare_tables_anyway);
}

void SystemLogQueueBase::waitFlush(Index expected_flushed_index, bool should_prepare_tables_anyway)
{
    LOG_DEBUG(log, "Requested flush up to offset {}", expected_flushed_index);

    // Use an arbitrary timeout to avoid endless waiting. 60s proved to be
    // too fast for our parallel functional tests, probably because they
    // heavily load the disk.
    const int timeout_seconds = 180;

    std::unique_lock lock(mutex);

    // there is no obligation to call notifyFlush before waitFlush, than we have to be sure that flush_event has been triggered before we wait the result
    notifyFlushUnlocked(expected_flushed_index, should_prepare_tables_anyway);

    // prepared_tables starts from -1, so we need to wait for prepared_tables >= 0 when expected_flushed_index == 0 to make sure the table is created
    // In theory it should be possible to wait only for prepared_tables, but:
    // 1. It reflects the logic more precisely
    // 2. One extra comparison shouldn't matter here
    auto result = confirm_event.wait_for(
        lock,
        std::chrono::seconds(timeout_seconds),
        [&]
        {
            return (flushed_index >= expected_flushed_index && (!should_prepare_tables_anyway || prepared_tables >= expected_flushed_index))
                || is_shutdown;
        });

    if (!result)
    {
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded ({} s) while flushing system log '{}'.",
            toString(timeout_seconds), demangle(typeid(*this).name()));
    }

    if (is_shutdown)
    {
        throw Exception(ErrorCodes::ABORTED, "Shutdown has been called while flushing system log '{}'. Aborting.",
            demangle(typeid(*this).name()));
    }
}

SystemLogQueueBase::Index SystemLogQueueBase::getLastLogIndex()
{
    std::lock_guard lock(mutex);
    return queue_front_index + sizeUnlocked();
}

void SystemLogQueueBase::confirm(Index last_flashed_index)
{
    std::lock_guard lock(mutex);
    prepared_tables = std::max(prepared_tables, last_flashed_index);
    flushed_index = std::max(flushed_index, last_flashed_index);
    confirm_event.notify_all();
}

SystemLogQueueBase::PopResult SystemLogQueueBase::pop()
{
    [[maybe_unused]] MemoryTrackerUntrackedAllocationsBlockerInThread blocker;

    PopResult result;
    size_t queue_size = 0;
    size_t prev_ignored_logs = 0;

    {
        std::unique_lock lock(mutex);

        flush_event.wait_for(lock, std::chrono::milliseconds(settings.flush_interval_milliseconds), [&] ()
        {
            return requested_flush_index > flushed_index || requested_prepare_tables > prepared_tables || is_shutdown;
        });

        if (is_shutdown)
            return PopResult{.is_shutdown = true};

        /// Allocate the next batch's buffer outside the lock so a large reallocation
        /// does not block producers, then hand it over with a cheap swap below.
        if (sizeUnlocked() != 0)
        {
            const auto next_capacity = std::max(settings.reserved_size_rows, sizeUnlocked());
            lock.unlock();
            result.logs = createBatch(next_capacity);
            lock.lock();

            if (is_shutdown)
                return PopResult{.is_shutdown = true};
        }

        /// Only this thread takes elements out of the queue, so a queue that was not empty before
        /// the allocation of the batch is not empty now, and the batch is there for it.
        queue_size = sizeUnlocked();
        queue_front_index += queue_size;
        prev_ignored_logs = ignored_logs;
        ignored_logs = 0;

        result.last_log_index = queue_front_index;
        if (queue_size != 0)
            moveToBatchUnlocked(*result.logs);
        result.create_table_force = requested_prepare_tables > prepared_tables;
    }

    if (prev_ignored_logs)
    {
        LOG_ERROR(log, "Queue had been full at {}, accepted {} logs, ignored {} logs.",
                    result.last_log_index - queue_size,
                    queue_size,
                    prev_ignored_logs);

        /// The whole batch is added here and not one row at a time in `push`, which is a hot path.
        SystemLogMetrics::onQueueFull(settings.database, settings.table, prev_ignored_logs);
    }

    return result;
}

void SystemLogQueueBase::shutdown()
{
    std::unique_lock lock(mutex);
    is_shutdown = true;
    /// Tell thread to shutdown.
    flush_event.notify_all();
}

void SystemLogQueueBase::restart()
{
    std::unique_lock lock(mutex);

    /// Only a queue that a previous owner shut down needs resetting. A queue that was merely
    /// created early is still collecting for its first owner: the logging channel is attached in
    /// buildLoggers, long before the SystemLog that drains it exists, and everything logged in
    /// between must survive.
    if (!is_shutdown)
        return;

    /// Everything below describes the previous owner: its table (prepared_tables), how far its
    /// saving thread got (flushed_index) and whatever it never drained (pop() returns early on
    /// shutdown without emptying the queue). The new owner has a different table -- system log
    /// metadata does not survive an engine teardown -- so leaving prepared_tables above the new
    /// front index would make its first SYSTEM FLUSH LOGS report success without creating
    /// anything. Hand back a queue in exactly its constructed state. Nothing is lost: while the
    /// latch was set every push was dropped anyway.
    clearUnlocked();
    queue_front_index = 0;
    requested_flush_index = std::numeric_limits<Index>::min();
    flushed_index = 0;
    requested_prepare_tables = std::numeric_limits<Index>::min();
    prepared_tables = -1;
    ignored_logs = 0;
    is_shutdown = false;
}

namespace
{

template <typename LogElement>
class SystemLogBatch final : public SystemLogQueueBase::Batch
{
public:
    std::vector<LogElement> logs;

    [[nodiscard]] size_t size() const override { return logs.size(); }

    void moveToBlock(MutableColumns & columns) override
    {
        for (auto & elem : logs)
        {
            elem.appendToBlock(columns);

            /// Freed under the same scope as it was allocated in `SystemLogQueue::add`.
            ServerOwnedMemoryScope scope;
            [[maybe_unused]] LogElement consumed = std::move(elem);
        }

        ServerOwnedMemoryScope scope;
        std::vector<LogElement>().swap(logs);
    }
};

}

template <typename LogElement>
size_t SystemLogQueue<LogElement>::sizeUnlocked() const
{
    return queue.size();
}

template <typename LogElement>
void SystemLogQueue<LogElement>::clearUnlocked()
{
    queue.clear();
}

template <typename LogElement>
std::unique_ptr<SystemLogQueueBase::Batch> SystemLogQueue<LogElement>::createBatch(size_t capacity) const
{
    auto batch = std::make_unique<SystemLogBatch<LogElement>>();
    batch->logs.reserve(capacity);
    return batch;
}

template <typename LogElement>
void SystemLogQueue<LogElement>::moveToBatchUnlocked(Batch & batch)
{
    assert_cast<SystemLogBatch<LogElement> &>(batch).logs.swap(queue);
}

SystemLogBase::SystemLogBase(std::shared_ptr<SystemLogQueueBase> queue_)
    : queue(std::move(queue_))
{
}

SystemLogBase::Index SystemLogBase::getLastLogIndex()
{
    return queue->getLastLogIndex();
}

void SystemLogBase::notifyFlush(Index expected_flushed_index, bool should_prepare_tables_anyway)
{
    queue->notifyFlush(expected_flushed_index, should_prepare_tables_anyway);
}

void SystemLogBase::flush(Index expected_flushed_index, bool should_prepare_tables_anyway)
{
    queue->waitFlush(expected_flushed_index, should_prepare_tables_anyway);
}

void SystemLogBase::handleCrash()
{
    queue->handleCrash();
}

void SystemLogBase::startup()
{
    std::lock_guard lock(thread_mutex);
    saving_thread = std::make_unique<ThreadFromGlobalPool>([this] { savingThreadFunction(); });
}

void SystemLogBase::stopFlushThread()
{
    {
        std::lock_guard lock(thread_mutex);

        if (!saving_thread || !saving_thread->joinable())
            return;

        if (is_shutdown)
            return;

        is_shutdown = true;
        queue->shutdown();
    }

    saving_thread->join();
}

#define INSTANTIATE_SYSTEM_LOG_QUEUE(ELEMENT) \
    ASSERT_SELF_CONTAINED_LOG_ELEMENT(ELEMENT); \
    template class SystemLogQueue<ELEMENT>;
SYSTEM_LOG_ELEMENTS(INSTANTIATE_SYSTEM_LOG_QUEUE)
#if CLICKHOUSE_CLOUD
SYSTEM_LOG_ELEMENTS_CLOUD(INSTANTIATE_SYSTEM_LOG_QUEUE)
#endif
SYSTEM_PERIODIC_LOG_ELEMENTS(INSTANTIATE_SYSTEM_LOG_QUEUE)

}
