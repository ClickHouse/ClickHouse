#pragma once

#include <condition_variable>
#include <limits>
#include <memory>
#include <type_traits>
#include <vector>
#include <base/types.h>

#include <Columns/IColumn_fwd.h>
#include <Common/Logger_fwd.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/MemoryTrackerUntrackedAllocationsBlockerInThread.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Common/ThreadPool_fwd.h>


#define SYSTEM_LOG_ELEMENTS(M) \
    M(AsynchronousMetricLogElement) \
    M(CrashLogElement) \
    M(OpenTelemetrySpanLogElement) \
    M(PartLogElement) \
    M(BackgroundSchedulePoolLogElement) \
    M(QueryLogElement) \
    M(QueryThreadLogElement) \
    M(QueryViewsLogElement) \
    M(SessionLogElement) \
    M(TraceLogElement) \
    M(TransactionsInfoLogElement) \
    M(ZooKeeperLogElement) \
    M(ProcessorProfileLogElement) \
    M(TextLogElement) \
    M(ObjectStorageQueueLogElement) \
    M(FilesystemCacheLogElement) \
    M(FilesystemReadPrefetchesLogElement) \
    M(AsynchronousInsertLogElement) \
    M(BackupLogElement) \
    M(BlobStorageLogElement) \
    M(QueryMetricLogElement) \
    M(DeadLetterQueueElement) \
    M(ZooKeeperConnectionLogElement) \
    M(IcebergMetadataLogElement) \
    M(DeltaMetadataLogElement) \
    M(PredicateStatisticsLogElement) \

#define SYSTEM_LOG_ELEMENTS_CLOUD(M) \
    M(DistributedCacheLogElement) \
    M(DistributedCacheServerLogElement) \


namespace Poco
{

class Logger;

namespace Util
{
    class AbstractConfiguration;
}

}


namespace DB
{

struct StorageID;

class ISystemLog
{
public:
    using Index = int64_t;

    [[nodiscard]] virtual String getName() const = 0;

    /// For implementations that buffer data in memory and flush it to the log periodically,
    /// this method forces an immediate write to the log.
    virtual void flushBufferToLog(std::chrono::system_clock::time_point /* current_time */) {}
    /// Return the index of the latest added log element. That index no less than the flashed index.
    /// The flashed index is the index of the last log element which has been flushed successfully.
    /// Thereby all the records whose index is less than the flashed index are flushed already.
    virtual Index getLastLogIndex() = 0;
    /// Notifies the implementation that a manual flush up to `target_index` was requested.
    virtual void setManualFlushTargetIndex(Index /* target_index */) {}

    /// Call this method to wake up the flush thread and flush the data in the background. It is non blocking call
    virtual void notifyFlush(Index expected_flushed_index, bool should_prepare_tables_anyway) = 0;
    /// Call this method to wait until the logs are flushed up to expected_flushed_index. It is blocking call.
    virtual void flush(Index expected_flushed_index, bool should_prepare_tables_anyway) = 0;

    virtual void prepareTable() = 0;

    /// Start the background thread.
    virtual void startup() = 0;

    /// Stop the background flush thread before destructor. No more data will be written.
    virtual void shutdown() = 0;

    virtual void stopFlushThread() = 0;

    /// Handles crash, flushes log without blocking if notify_flush_on_crash is set
    virtual void handleCrash() = 0;

    virtual ~ISystemLog();

    virtual void savingThreadFunction() = 0;

    [[nodiscard]] virtual bool mustBePreparedAtStartup() const { return false; }

protected:
    std::mutex thread_mutex;
    std::unique_ptr<ThreadFromGlobalPool> saving_thread;

    bool is_shutdown = false;
};

/// Updates of the dimensional metrics of the system logs.
/// They are not templates, so that their code is compiled once and not for every system log.
namespace SystemLogMetrics
{
    /// Create the counters with the value 0, so that a rate calculated from them does not miss the first event.
    void createQueueCounters(const String & database, const String & table);
    void createFlushCounters(const String & database, const String & table);

    void onFlushSuccess(const String & database, const String & table, size_t rows);
    /// The rows of a failed flush are lost.
    void onFlushFailure(const String & database, const String & table, size_t rows);
    /// Rows that were not accepted because the queue was full.
    void onQueueFull(const String & database, const String & table, size_t rows);
}

struct SystemLogQueueSettings
{
    String database;
    String table;
    size_t reserved_size_rows{};
    size_t max_size_rows{};
    size_t buffer_size_rows_flush_threshold{};
    size_t flush_interval_milliseconds{};
    bool notify_flush_on_crash{};
    bool turn_off_logger{};
};

/// The part of the queue of a system log that does not depend on the type of the log element.
/// It is not a template, so that its code is compiled once and not for every system log.
class SystemLogQueueBase
{
public:
    using Index = ISystemLog::Index;

    explicit SystemLogQueueBase(const SystemLogQueueSettings & settings_);

    virtual ~SystemLogQueueBase();

    void shutdown();

    /// If a previous owner shut this queue down, puts it back into its constructed state so that
    /// it can serve a new one; otherwise does nothing. Only meaningful for queues that outlive
    /// their SystemLog, i.e. TextLog's process-wide static one. Note that `settings` is fixed at
    /// construction and is NOT re-applied: a second owner in the same process keeps the first
    /// one's flush interval and size limits.
    void restart();

    Index getLastLogIndex();
    void notifyFlush(Index expected_flushed_index, bool should_prepare_tables_anyway);
    void waitFlush(Index expected_flushed_index, bool should_prepare_tables_anyway);

    /// Handles crash, flushes log without blocking if notify_flush_on_crash is set
    void handleCrash();

    /// The log elements taken out of the queue to be written to the table.
    class Batch
    {
    public:
        virtual ~Batch();
        [[nodiscard]] virtual size_t size() const = 0;
        /// Appends every element as a row to the columns of the table and frees it, so that the elements,
        /// the block and the buffers of the insert are not in memory all at once.
        virtual void moveToBlock(MutableColumns & columns) = 0;
    };

    struct PopResult
    {
        Index last_log_index = 0;
        /// Not set if there was nothing in the queue.
        std::unique_ptr<Batch> logs = {};
        bool create_table_force = false;
        bool is_shutdown = false;
    };

     // consumer methods
    PopResult pop();
    void confirm(Index last_flashed_index);

protected:
    void notifyFlushUnlocked(Index expected_flushed_index, bool should_prepare_tables_anyway);

    /// Writes a message to the server log that the queue has reached `buffer_size_rows_flush_threshold`.
    void logFlushThresholdReached();

    /// The elements are kept by `SystemLogQueue`. The methods with `Unlocked` are called with `mutex` held.
    [[nodiscard]] virtual size_t sizeUnlocked() const = 0;
    virtual void clearUnlocked() = 0;
    /// Creates an empty batch with the memory for `capacity` elements.
    [[nodiscard]] virtual std::unique_ptr<Batch> createBatch(size_t capacity) const = 0;
    /// Moves all elements to `batch` (created by `createBatch`); the queue gets the memory of the batch in exchange.
    virtual void moveToBatchUnlocked(Batch & batch) = 0;

    /// Data shared between callers of add()/flush()/shutdown(), and the saving thread
    std::mutex mutex;

    LoggerPtr log;

    // An always-incrementing index of the first message currently in the queue.
    // We use it to give a global sequential index to every message, so that we
    // can wait until a particular message is flushed. This is used to implement
    // synchronous log flushing for SYSTEM FLUSH LOGS.
    Index queue_front_index = 0;

    // Requested to flush logs up to this index, exclusive
    Index requested_flush_index = std::numeric_limits<Index>::min();
    // Flushed log up to this index, exclusive
    Index flushed_index = 0;

    // The same logic for the prepare tables: if requested_prepare_tables > prepared_tables we need to do prepare
    // except that initial prepared_tables is -1
    // it is due to the difference: when no logs have been written and we call flush logs
    // it becomes in the state: requested_flush_index = 0 and flushed_index = 0 -- we do not want to do anything
    // but if we need to prepare tables it becomes requested_prepare_tables = 0 and prepared_tables = -1
    // we trigger background thread and do prepare
    Index requested_prepare_tables = std::numeric_limits<Index>::min();
    Index prepared_tables = -1;

    size_t ignored_logs = 0;

    bool is_shutdown = false;

    std::condition_variable confirm_event;
    std::condition_variable flush_event;

    const SystemLogQueueSettings settings;
};

template <typename LogElement>
class SystemLogQueue : public SystemLogQueueBase
{
    /// `queue` reallocates while `mutex` is held. libc++ relocates with std::move_if_noexcept, so an element
    /// that can throw on move is deep-copied instead, and the critical section becomes O(queue size).
    static_assert(std::is_nothrow_move_constructible_v<LogElement>);

public:
    explicit SystemLogQueue(const SystemLogQueueSettings & settings_);

    // producer method: fill the element in place under a memory-tracker blocker, then enqueue it (moved).
    template <typename FillElement>
    requires std::is_invocable_r_v<void, FillElement, LogElement &>
    void add(FillElement && fill)
    {
        MemoryTrackerUntrackedAllocationsBlockerInThread untracked_allocations_blocker;
        ServerOwnedMemoryScope block_memory_tracker;
        LogElement element{};
        fill(element);
        push(std::move(element));
    }

private:
    /// Enqueue an already-built element. Private so add() (which holds the memory blocker) is the only entry.
    void push(LogElement && element);

    [[nodiscard]] size_t sizeUnlocked() const override;
    void clearUnlocked() override;
    [[nodiscard]] std::unique_ptr<Batch> createBatch(size_t capacity) const override;
    void moveToBatchUnlocked(Batch & batch) override;

    // Queue is bounded. But its size is quite large to not block in all normal cases.
    std::vector<LogElement> queue;
};


/// It is not a template, so that its code is compiled once and not for every system log.
/// The elements are added to the log with `SystemLog::add`.
class SystemLogBase : public ISystemLog
{
public:
    using Index = ISystemLog::Index;
    using Self = SystemLogBase;

    explicit SystemLogBase(std::shared_ptr<SystemLogQueueBase> queue_);

    void startup() override;

    Index getLastLogIndex() override;

    void notifyFlush(Index expected_flushed_index, bool should_prepare_tables_anyway) override;

    /// Flush data in the buffer to disk. Block the thread until the data is stored on disk.
    void flush(Index expected_flushed_index, bool should_prepare_tables_anyway) override;

    /// Handles crash, flushes log without blocking if notify_flush_on_crash is set
    void handleCrash() override;

    static const char * getDefaultPartitionBy() { return "toYYYYMM(event_date)"; }
    static const char * getDefaultOrderBy() { return "event_date, event_time"; }
    static const char * getDefaultTTL() { return ""; }
    /// Additional engine SETTINGS added to the default table definition (when no custom engine is configured).
    static const char * getDefaultEngineSettings() { return ""; }
    static consteval size_t getDefaultMaxSize() { return 1048576; }
    static consteval size_t getDefaultReservedSize() { return 8192; }
    static consteval size_t getDefaultFlushIntervalMilliseconds() { return 7500; }
    static consteval bool shouldNotifyFlushOnCrash() { return false; }
    static consteval bool shouldTurnOffLogger() { return false; }

protected:
    void stopFlushThread() final;

    std::shared_ptr<SystemLogQueueBase> queue;
};
}
