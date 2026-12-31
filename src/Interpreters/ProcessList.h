#pragma once

#include <Core/Defines.h>
#include <Core/UUID.h>
#include <IO/Progress.h>
#include <Interpreters/CancellationCode.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/QueryPriorities.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/QuerySlot.h>
#include <QueryPipeline/BlockIO.h>
#include <QueryPipeline/ExecutionSpeedLimits.h>
#include <Storages/IStorage_fwd.h>
#include <Poco/Condition.h>
#include <Parsers/IAST.h>
#include <Common/CurrentMetrics.h>
#include <Common/UniqueLock.h>
#include <Common/MemoryPressureMonitor.h>
#include <Common/MemoryTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/Throttler.h>
#include <Common/OvercommitTracker.h>
#include <base/defines.h>

#include <condition_variable>
#include <deque>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <map>
#include <optional>
#include <unordered_map>
#include <vector>


namespace DB
{

struct Settings;
class IAST;
class IExecutor;

struct ProcessListForUser;
class QueryStatus;
class LoadJob;
using LoadJobPtr = std::shared_ptr<LoadJob>;
class ThreadStatus;
class ThreadGroup;
using ThreadGroupPtr = std::shared_ptr<ThreadGroup>;
class ProcessListEntry;

/// True for statements that change only metadata, judged by the kind of statement: e.g. DROP, RENAME,
/// access control, SYSTEM, CREATE without a `SELECT` or a table function, and ALTER without commands
/// that copy parts. Such queries are exempt from workload scheduling.
bool isMetadataQuery(const IAST & ast);

/// Forward-declare to avoid pulling the whole scheduler stack into every TU that includes this header.
/// The unique_ptr destructor is instantiated only in ProcessList.cpp where MemoryReservation.h is included.
struct MemoryReservation;
using MemoryReservationPtr = std::unique_ptr<MemoryReservation>;

enum CancelReason
{
    UNDEFINED,
    TIMEOUT,
    CANCELLED_BY_USER,

    /// CANCELLED_BY_ERROR means that there were parallel processes/threads and some of them failed,
    /// so we cancel other processes/threads with this cancel reason.
    CANCELLED_BY_ERROR,
};

/** Information of process list element.
  * To output in SHOW PROCESSLIST query. Does not contain any complex objects, that do something on copy or destructor.
  */
struct QueryStatusInfo
{
    String query;
    UInt64 normalized_query_hash;
    IAST::QueryKind query_kind{};
    UInt64 elapsed_microseconds;
    size_t read_rows;
    size_t read_bytes;
    size_t total_rows;
    size_t total_bytes;
    size_t written_rows;
    size_t written_bytes;
    Int64 memory_usage;
    Int64 peak_memory_usage;
    Int64 spillable_memory_bytes;
    ClientInfo client_info;
    bool is_cancelled;
    CancelReason cancel_reason;
    bool is_all_data_sent;
    bool is_internal;

    /// Optional fields, filled by query
    std::vector<UInt64> thread_ids;
    size_t peak_threads_usage;
    std::shared_ptr<ProfileEvents::Counters::Snapshot> profile_counters;
    std::shared_ptr<Settings> query_settings;
    std::string current_database;
};

using QueryStatusInfoPtr = std::shared_ptr<const QueryStatusInfo>;

/// Query and information about its execution.
class QueryStatus : public WithContext
{
protected:
    friend class ProcessList;
    friend class ThreadStatus;
    friend class CurrentThread;
    friend class ProcessListEntry;
    friend struct ::GlobalOvercommitTracker;

    String query;
    UInt64 normalized_query_hash;
    ClientInfo client_info;

    /// The principal this query runs as; empty when its context has no bound user, as for a query the
    /// server runs on its own behalf. The name in `client_info` is reusable, so it cannot decide identity.
    std::optional<UUID> user_id;

    /// Acquired workload resources
    QuerySlotPtr query_slot;
    mutable std::mutex memory_reservation_mutex;
    MemoryReservationPtr memory_reservation TSA_GUARDED_BY(memory_reservation_mutex);

    /// Whether this query holds an admission slot (for early release).
    /// Compound updates (e.g. transferring the slot to a FIFO waiter) happen under `ProcessList::mutex`,
    /// but `releaseAdmissionSlot` reads this flag once on the lock-free fast path before deciding whether
    /// to take the mutex at all (so the default, admission-queue-disabled path stays lock-free). It is
    /// therefore `std::atomic` to make that unlocked read well-defined; the under-lock double-check
    /// remains the authoritative decision point.
    std::atomic<bool> holds_admission_slot = false;

    /// Set when an operation keeps running after its query returns (asynchronous `BACKUP` / `RESTORE`)
    /// and holds the `ProcessListEntry` for that time: the admission slot must then stay with the entry
    /// until it is destroyed, so `releaseAdmissionSlot` becomes a no-op. Read on the same lock-free fast
    /// path as `holds_admission_slot`, hence `std::atomic`.
    std::atomic<bool> admission_slot_pinned = false;

    /// Whether the admission slot was released early (before `ProcessListEntry` destruction);
    /// used to maintain `ProcessList::admission_pending_teardowns`. Protected by ProcessList::mutex.
    bool admission_slot_released_early = false;

    /// Info about all threads involved in query execution
    ThreadGroupPtr thread_group;

    /// Since the query start, including the wait for admission. For system.processes
    Stopwatch total_watch;
    /// Since admission. For max_execution_time.
    Stopwatch execution_watch;

    /// Progress of input stream
    Progress progress_in;
    /// Progress of output stream
    Progress progress_out;

    /// Profile events reported by the remote servers executing parts of this query. They are not
    /// part of the local counters of `thread_group` and are collected for the quotas over profile
    /// events; allocated on the first report.
    mutable std::mutex remote_profile_events_mutex;
    std::unique_ptr<ProfileEvents::Counters> remote_profile_events TSA_GUARDED_BY(remote_profile_events_mutex);

    /// Profile events of the queries nested in this one that are part of the local counters of `thread_group`,
    /// but have been charged to the quotas over profile events on their own, so they are excluded from what
    /// this query is charged with: the flushes of asynchronous inserts run by `SYSTEM FLUSH ASYNC INSERT QUEUE`.
    /// Allocated on the first exclusion.
    mutable std::mutex excluded_profile_events_mutex;
    std::unique_ptr<ProfileEvents::Counters> excluded_profile_events TSA_GUARDED_BY(excluded_profile_events_mutex);

    /// What `ReadProgressCallback` has added to `SelectedRows` / `SelectedBytes` of `thread_group` (see `addSelected`).
    std::atomic<UInt64> selected_rows = 0;
    std::atomic<UInt64> selected_bytes = 0;

    /// Whether a scalar subquery not exempt from quotas has been executed while this query was analyzed. Such a subquery runs
    /// in the thread group of this query, so what it consumes is charged to the quotas over profile events with this query,
    /// even if the query itself is exempt (e.g. `SELECT (SELECT sum(x) FROM t)` reads only `system.one` on its own).
    std::atomic<bool> executed_non_exempt_scalar_subquery = false;

    /// Used to externally check for the query time limits
    /// They are saved in the constructor to limit the overhead of each call to checkTimeLimit()
    ExecutionSpeedLimits limits;
    OverflowMode overflow_mode;

    QueryPriorities::Handle priority_handle = nullptr;

    /// True if query cancellation is in progress right now
    /// ProcessListEntry should not be destroyed if is_cancelling is true
    /// Flag changes is synced with ProcessListBase::mutex and notified with ProcessList::cancelled_cv
    bool is_cancelling { false };
    /// KILL was send to the query
    std::atomic<bool> is_killed { false };

    mutable std::mutex cancel_mutex;
    CancelReason cancel_reason { CancelReason::UNDEFINED };
    std::exception_ptr cancellation_exception TSA_GUARDED_BY(cancel_mutex);

    /// All data to the client already had been sent.
    /// Including EndOfStream or Exception.
    std::atomic<bool> is_all_data_sent { false };

    /// Guards this query's transition between waiting for load jobs and not waiting: the first blocked
    /// thread registers the query in the waiting counters, the last one to wake up unregisters it.
    std::mutex waiting_mutex;
    /// Number of threads for the query that are waiting for load jobs
    UInt64 waiting_threads TSA_GUARDED_BY(waiting_mutex) = 0;

    /// For initialization of ProcessListForUser during process insertion.
    void setUserProcessList(ProcessListForUser * user_process_list_);
    /// Be careful using it. For example, queries field of ProcessListForUser could be modified concurrently.
    ProcessListForUser * getUserProcessList() { return user_process_list; }
    const ProcessListForUser * getUserProcessList() const { return user_process_list; }

    /// Sets an entry in the ProcessList associated with this QueryStatus.
    /// Be careful using it (this function contains no synchronization).
    /// A weak pointer is used here because it's a ProcessListEntry which owns this QueryStatus, and not vice versa.
    void setProcessListEntry(std::weak_ptr<ProcessListEntry> process_list_entry_);

    [[noreturn]] void throwQueryWasCancelled() const TSA_REQUIRES(cancel_mutex);

    mutable std::mutex executors_mutex;

    struct ExecutorHolder
    {
        explicit ExecutorHolder(IExecutor * e) : executor(e) {}

        void cancel();

        void remove();

        IExecutor * executor;
        std::mutex mutex;
    };

    using ExecutorHolderPtr = std::shared_ptr<ExecutorHolder>;

    /// Container of PipelineExecutors to be cancelled when a cancelQuery is received
    std::unordered_map<IExecutor *, ExecutorHolderPtr> executors;

    enum class QueryStreamsStatus : uint8_t
    {
        NotInitialized,
        Initialized,
        Released
    };

    QueryStreamsStatus query_streams_status{QueryStreamsStatus::NotInitialized};

    ProcessListForUser * user_process_list = nullptr;

    std::weak_ptr<ProcessListEntry> process_list_entry;

    OvercommitTracker * global_overcommit_tracker = nullptr;

    /// This is used to control the maximum number of SELECT or INSERT queries.
    IAST::QueryKind query_kind{};

    /// This field is unused in this class, but it
    /// increments/decrements metric in constructor/destructor.
    CurrentMetrics::Increment num_queries_increment;

    /// Same as above, but only for non-internal queries
    std::optional<CurrentMetrics::Increment> num_non_internal_queries_increment;

    bool is_internal;
    const bool is_ddl_or_on_cluster_internal;
public:
    QueryStatus(
        ContextPtr context_,
        const String & query_,
        UInt64 normalized_query_hash_,
        const ClientInfo & client_info_,
        const std::optional<UUID> & user_id_,
        QueryPriorities::Handle && priority_handle_,
        QuerySlotPtr && query_slot_,
        MemoryReservationPtr && memory_reservation_,
        bool holds_admission_slot_,
        ThreadGroupPtr && thread_group_,
        IAST::QueryKind query_kind_,
        const Settings & query_settings_,
        UInt64 watch_start_nanoseconds,
        bool is_internal);

    ~QueryStatus();

    const ClientInfo & getClientInfo() const
    {
        return client_info;
    }

    IAST::QueryKind getQueryKind() const
    {
        return query_kind;
    }

    ProgressValues getProgressIn() const
    {
        return progress_in.getValues();
    }

    ProgressValues getProgressOut() const
    {
        return progress_out.getValues();
    }

    ThrottlerPtr getUserNetworkThrottler();

    MemoryTracker * getMemoryTracker() const;

    MemoryReservation * getMemoryReservation() const
    {
        std::lock_guard lock(memory_reservation_mutex);
        return memory_reservation.get();
    }

    bool hasThreadGroup() const
    {
        return bool(thread_group);
    }

    bool updateProgressIn(const Progress & value);
    bool updateProgressOut(const Progress & value);

    QueryStatusInfo getInfo(bool get_thread_list = false, bool get_profile_events = false, bool get_settings = false) const;

    /// Adds the increments of a `ProfileEvents` packet received from a remote server executing a part
    /// of this query. Gauges and events unknown to this server are skipped. `from_insert` is set for the
    /// packets of the remote side of a distributed `INSERT`, which does not report its read progress, so
    /// what it reads is taken from its `SelectedRows` / `SelectedBytes`.
    void addRemoteProfileEvents(const Block & block, bool from_insert = false);

    /// Returns the sum of the profile events reported by the remote servers, if any were reported.
    std::optional<ProfileEvents::Counters::Snapshot> getRemoteProfileEvents() const;

    /// Adds the profile events of a nested query charged to the quotas on its own (see `excluded_profile_events`).
    void addExcludedProfileEvents(const ProfileEvents::Counters::Snapshot & snapshot);

    /// Returns the sum of the excluded profile events, if any were added.
    std::optional<ProfileEvents::Counters::Snapshot> getExcludedProfileEvents() const;

    /// Adds read progress to `selected_rows` / `selected_bytes` saturating, and returns how much of it was added.
    std::pair<UInt64, UInt64> addSelected(UInt64 rows, UInt64 bytes);

    /// See `executed_non_exempt_scalar_subquery`.
    void markNonExemptScalarSubqueryExecuted() { executed_non_exempt_scalar_subquery.store(true, std::memory_order_relaxed); }
    bool hasExecutedNonExemptScalarSubquery() const { return executed_non_exempt_scalar_subquery.load(std::memory_order_relaxed); }

    void throwProperExceptionIfNeeded(const UInt64 & max_execution_time_us, const UInt64 & elapsed_ns);

    /// Cancels the current query.
    /// Optional argument `exception` allows to set an exception, a copy of which checkTimeLimit() will throw instead of "QUERY_WAS_CANCELLED".
    CancellationCode cancelQuery(CancelReason reason, const std::exception_ptr & exception = nullptr);

    bool isKilled() const { return is_killed; }

    /// Returns the reason `cancelQuery` was called with, or `UNDEFINED` if the query has not been cancelled.
    /// Always returns `UNDEFINED` when `isKilled` is false, so consult `isKilled` first.
    CancelReason getCancelReason() const;

    /// Throws QUERY_WAS_CANCELLED or TIMEOUT_EXCEEDED if the query has been killed
    void throwIfKilled();

    /// Returns an entry in the ProcessList associated with this QueryStatus. The function can return nullptr.
    std::shared_ptr<ProcessListEntry> getProcessListEntry() const;

    void setAllDataSent() { is_all_data_sent = true; }

    /// Adds a pipeline to the QueryStatus
    void addPipelineExecutor(IExecutor * e);

    /// Removes a pipeline to the QueryStatus
    void removePipelineExecutor(IExecutor * e);

    /// Checks the query time limits (cancelled or timeout)
    bool checkTimeLimit();
    /// Same as checkTimeLimit but with `mode` instead of the query's `timeout_overflow_mode`
    bool checkTimeLimit(OverflowMode mode);
    /// Same as checkTimeLimit but it never throws
    [[nodiscard]] bool checkTimeLimitSoft();

    /// Get the reference for the start of the query. Used to synchronize with other Stopwatches
    UInt64 getQueryCPUStartTime() { return total_watch.getStart(); }

    bool isInternal() const
    {
        return is_internal;
    }

    /// Manually release all acquired workload resources.
    void releaseWorkloadResources();

    /// Release the query slot only. Safe to call while the query pipeline is still running:
    /// pipeline threads do not access the query slot.
    void releaseQuerySlot();

    /// Release the memory reservation only. MUST NOT be called while the query pipeline is still
    /// running: pipeline threads hold raw pointers to `MemoryReservation` (see `WorkloadResources`
    /// in `PipelineExecutor`) and would race with its destruction.
    void releaseMemoryReservation();

    /// Manually release admission slot (if any). Acquires ProcessList::mutex.
    /// Does nothing if the slot is pinned by `pinAdmissionSlotUntilTeardown`.
    void releaseAdmissionSlot();

    /// Keep the admission slot (if any) until the `ProcessListEntry` is destroyed, instead of releasing
    /// it when the query's `BlockIO` finishes. Used by operations that hold the `ProcessListEntry` to keep
    /// working in the background after the query returns, so that they keep counting towards
    /// `max_concurrent_queries` and are not treated as an imminent teardown by the secondary limits.
    void pinAdmissionSlotUntilTeardown() { admission_slot_pinned = true; }
};

using QueryStatusPtr = std::shared_ptr<QueryStatus>;


/// Information of process list for user.
struct ProcessListForUserInfo
{
    Int64 memory_usage{};
    Int64 peak_memory_usage{};

    // Optional field, filled by request.
    std::shared_ptr<ProfileEvents::Counters::Snapshot> profile_counters;
};


/// Data about queries for one user.
struct ProcessListForUser
{
    explicit ProcessListForUser(ProcessList * global_process_list);

    ProcessListForUser(ContextPtr global_context, ProcessList * global_process_list);

    /// query_id -> ProcessListElement(s). There can be multiple queries with the same query_id as long as all queries except one are cancelled.
    using QueryToElement = std::unordered_map<String, QueryStatusPtr>;
    QueryToElement queries;
    size_t non_internal_queries = 0;

    /// Number of this user's queries that released their admission slot early but whose
    /// `ProcessListEntry` is not destroyed yet, so they still count toward `non_internal_queries`.
    /// Lets a `max_concurrent_queries_for_user` waiter holding an admission slot wait only for
    /// teardowns that can actually decrement *this* user's counter (see `ProcessList::insert`).
    size_t admission_pending_teardowns = 0;

    ProfileEvents::Counters user_performance_counters{VariableContext::User, &ProfileEvents::global_counters};
    /// Limit and counter for memory of all simultaneously running queries of single user.
    MemoryTracker user_memory_tracker{VariableContext::User};

    /// Per-user memory-pressure monitor: watches `user_memory_tracker`, escalates against the global
    /// monitor. A query monitor is repointed onto this one when the query joins the user.
    MemoryPressureMonitor user_memory_pressure_monitor{user_memory_tracker, getGlobalMemoryPressureMonitor()};

    TemporaryDataOnDiskScopePtr user_temp_data_on_disk;

    UserOvercommitTracker user_overcommit_tracker;

    /// Count network usage for all simultaneously running queries of single user.
    ThrottlerPtr user_throttler;

    ProcessListForUserInfo getInfo(bool get_profile_events = false) const;

    /// The amount and the limits are left alone: each query settles what it holds when it ends, and the query
    /// starting the period writes the limits itself (clearing them here would leave the user unlimited for a moment).
    void startNewPeriod()
    {
        /// TODO: should we drop user_temp_data_on_disk here?
        user_memory_tracker.resetPeak();
        /// The query starting the period must not inherit the cooldown left by the previous one.
        user_memory_pressure_monitor.reset();

        /// NOTE: we should not reset user_throttler here because TokenBucket throttling MUST account periods of inactivity for correct work
    }
};


class ProcessList;


/// Keeps iterator to process list and removes element in destructor.
class ProcessListEntry
{
private:
    using Container = std::list<QueryStatusPtr>;

    ProcessList & parent;
    Container::iterator it;
    bool registered_in_cancellation_checker = false;

public:
    ProcessListEntry(ProcessList & parent_, Container::iterator it_, bool registered_in_cancellation_checker_)
        : parent(parent_), it(it_), registered_in_cancellation_checker(registered_in_cancellation_checker_) {}

    ~ProcessListEntry();

    QueryStatusPtr getQueryStatus() { return *it; }
    [[nodiscard]] QueryStatusPtr getQueryStatus() const { return *it; }

    ProcessList & getProcessList() { return parent; }
};

/** List of currently executing queries.
  * Also implements limit on their number.
  */
class ProcessList
{
public:
    using Element = QueryStatusPtr;
    using Entry = ProcessListEntry;
    using QueryAmount = UInt64;

    /// list, for iterators not to invalidate. NOTE: could replace with cyclic buffer, but not worth.
    using Container = std::list<Element>;
    using Info = std::vector<QueryStatusInfo>;
    using UserInfo = std::unordered_map<String, ProcessListForUserInfo>;

    /// User -> queries
    using UserToQueries = std::unordered_map<String, ProcessListForUser>;
    /// query_id -> User
    using QueriesToUser = std::unordered_map<String, String>;
    /// A PostgreSQL connection's `BackendKeyData` pair -> the query_id of its current statement
    using PostgreSQLCancellationKeys = std::map<std::pair<Int32, UInt32>, String>;

    using QueryKindAmounts = std::unordered_map<IAST::QueryKind, QueryAmount>;

    using Mutex = std::mutex;
    using Lock = std::unique_lock<Mutex>;
    using LockAndBlocker = LockAndOverCommitTrackerBlocker<UniqueLock, Mutex>;

protected:
    friend class ProcessListEntry;
    friend class QueryStatus;
    friend struct ::OvercommitTracker;
    friend struct ::UserOvercommitTracker;
    friend struct ::GlobalOvercommitTracker;

    /// Notified when any query finishes; used by replace_running_query.
    mutable std::condition_variable query_finished;
    mutable Mutex mutex;

    /// List of queries
    Container processes;
    size_t non_internal_processes = 0;

    /// Notify about cancelled queries (done with ProcessListBase::mutex acquired).
    mutable std::condition_variable cancelled_cv;

    /// --- Admission control (FIFO deque, per-waiter CV) ---
    /// All fields below are protected by `mutex`.
    ///
    /// `admission_running` tracks queries holding a slot — separate from
    /// `non_internal_processes` because unlimited queries skip admission
    /// and slots can be released early via `releaseAdmissionSlot`. Whenever the
    /// feature is enabled a tracked (non-internal, non-unlimited) query holds a
    /// slot for its whole lifetime, including while `max_concurrent_queries == 0`
    /// (unlimited), so the count stays accurate across a runtime `0 -> N` reload
    /// — the wait at `insert` is only entered for a finite limit.
    ///
    /// When all slots are occupied, new queries join a FIFO deque. Each waiter
    /// waits on its own CV. On release, the front waiter receives the slot
    /// directly (transferred, not freed-then-reacquired) and is notified via
    /// `notify_one` on its own CV.

    /// Stack-allocated by the thread admitting a query in `insert`. Its pointer lives in `admission_waiters`
    /// from the start of the `replace_running_query` stage until the query is registered (or `insert` fails),
    /// and in `admission_queue` while it waits for an admission slot.
    struct AdmissionWaiter
    {
        const String & query_id;
        const String & user;
        const std::optional<UUID> & user_id;
        ClientInfo::Interface interface;
        /// A `BACKUP` or `RESTORE` run by the DDL worker or `ON CLUSTER`: `killAllQueries` may spare it.
        bool is_ddl_backup_or_restore = false;
        bool granted = false;
        /// Set by `cancelAdmissionWaitersLocked`; `insert` throws `QUERY_WAS_CANCELLED` once it observes it.
        bool cancelled = false;
        std::condition_variable cv;
    };

    size_t admission_running = 0;
    std::deque<AdmissionWaiter *> admission_queue;

    /// Queries that are being admitted by `insert` and are not registered in `processes` yet. They are not
    /// reachable through `processes` or `queries_to_user`, but may wait for a long time (for an admission
    /// slot or at a concurrency limit), so the out-of-band cancellation paths (`sendCancelToQuery`, the
    /// PostgreSQL `CancelRequest`, MySQL `KILL QUERY <connection_id>`) look them up here.
    std::vector<AdmissionWaiter *> admission_waiters;

    /// Mark the matching `admission_waiters` as cancelled and wake them up. Returns the number of them.
    /// Caller must hold `mutex`.
    size_t cancelAdmissionWaitersLocked(const std::function<bool(const AdmissionWaiter &)> & predicate);

    /// Number of queries that released their admission slot early (via `releaseAdmissionSlot`)
    /// but whose `ProcessListEntry` is not destroyed yet, so they still count toward
    /// `non_internal_processes`. The `max_concurrent_queries_for_all_users` check in `insert`
    /// (which tests the global `non_internal_processes`) waits for this to drain before trusting it.
    /// The per-kind and per-user limits use the scoped counters `query_kind_pending_teardowns` and
    /// `ProcessListForUser::admission_pending_teardowns` instead, so that an unrelated teardown does
    /// not keep a query parked at a secondary limit while it hoards a global admission slot.
    size_t admission_pending_teardowns = 0;

    /// When disabled, falls back to legacy `non_internal_processes` counting.
    /// Set once at server startup; not reloadable to avoid mode-transition races.
    bool admission_queue_enabled = false;

    /// Grant the front waiter (if any) or decrement `admission_running`.
    /// Caller must hold `mutex`.
    void releaseAdmissionSlotLocked(Lock & acquired_lock);

    size_t max_size = 0;        /// 0 means no limit. Otherwise, when limit exceeded, an exception is thrown.

    /// Stores per-user info: queries, statistics and limits
    UserToQueries user_to_queries;

    /// Stores query IDs and associated users, used for query ID uniqueness check
    QueriesToUser queries_to_user;

    /// A `CancelRequest` arrives on its own unauthenticated connection and carries only the pair from
    /// `BackendKeyData`, so the secret is the credential. It is kept here rather than in the query ID
    /// because `system.processes` and `system.query_log` expose query IDs verbatim. Keying on the whole
    /// pair keeps a connection that reuses a connection ID from displacing a live one.
    PostgreSQLCancellationKeys postgresql_cancellation_keys;

    /// Stores info about queries grouped by their priority
    QueryPriorities priorities;

    /// Limit network bandwidth for all users
    ThrottlerPtr total_network_throttler;

    /// Call under lock. Finds process with specified current_user and current_query_id.
    QueryStatusPtr tryGetProcessListElement(const String & current_query_id, const String & current_user) TSA_REQUIRES(mutex);

    /// Finds process with specified query_id.
    QueryStatusPtr getProcessListElement(const String & query_id) const;

    /// limit for insert. 0 means no limit. Otherwise, when limit exceeded, an exception is thrown.
    size_t max_insert_queries_amount = 0;

    /// limit for select. 0 means no limit. Otherwise, when limit exceeded, an exception is thrown.
    size_t max_select_queries_amount = 0;

    /// timeout in millisecond for low priority query to wait
    size_t low_priority_query_wait_time_ms = 0;

    /// amount of queries by query kind, excludes internal queries
    QueryKindAmounts query_kind_amounts;

    /// Per-query-kind analogue of `ProcessListForUser::admission_pending_teardowns`: counts
    /// early-released queries of each kind whose teardown has not completed yet. Scopes the wait of a
    /// query-kind secondary-limit check (`max_insert_queries_amount` / `max_select_queries_amount`) to
    /// teardowns of the same kind, which are the only ones that can decrement `query_kind_amounts` for
    /// that kind.
    QueryKindAmounts query_kind_pending_teardowns;

    /// limit for waiting queries. 0 means no limit. Otherwise, when limit exceeded, an exception is thrown.
    std::atomic<UInt64> max_waiting_queries_amount{0};

    /// amount of queries waiting for load jobs, excludes internal queries
    std::atomic<UInt64> waiting_queries_amount{0};

    /// WARNING: for non-internal queries only
    void increaseQueryKindAmount(const IAST::QueryKind & query_kind);
    void decreaseQueryKindAmount(const IAST::QueryKind & query_kind);
    QueryAmount getQueryKindAmount(const IAST::QueryKind & query_kind) const;

    /// Maintain the early-release teardown counters for a query of `query_kind` belonging to `user`,
    /// scoped per-kind and per-user plus the global `admission_pending_teardowns` (see their comments).
    /// Increase on early slot release; decrease when the query's `ProcessListEntry` is destroyed, each
    /// counter together with the live counter it stands for: the global and per-kind ones with
    /// `decreaseAdmissionPendingTeardowns`, the per-user one with `decreaseUserAdmissionPendingTeardowns`.
    /// Caller must hold `mutex`.
    void increaseAdmissionPendingTeardowns(const IAST::QueryKind & query_kind, const String & user);
    void decreaseAdmissionPendingTeardowns(const IAST::QueryKind & query_kind);
    static void decreaseUserAdmissionPendingTeardowns(ProcessListForUser & user_process_list);
    /// WARNING: for non-internal queries only. The increase throws if `max_waiting_queries_amount`
    /// is reached, in which case the query does not become a waiter and must not be decreased.
    void increaseWaitingQueryAmount();
    void decreaseWaitingQueryAmount();

    /// An unset `expected_user_id` cancels whatever holds the key.
    CancellationCode sendCancelToQueryImpl(
        const String & current_query_id, const String & current_user, const std::optional<UUID> & expected_user_id);

public:
    using EntryPtr = std::shared_ptr<ProcessListEntry>;

    /** Register running query. Returns refcounted object, that will remove element from list in destructor.
      * If too many running queries - wait for not more than specified (see settings) amount of time.
      * If timeout is passed - throw an exception.
      * Don't count KILL QUERY queries or async insert flush queries
      */
    EntryPtr insert(const String & query_, UInt64 normalized_query_hash, const IAST * ast, ContextMutablePtr query_context, UInt64 watch_start_nanoseconds, bool is_internal);

    /// Number of currently executing queries.
    /// WARNING: includes internal queries (e.g. those executed by dictionaries, RMVs, async inserts).
    size_t size() const { return processes.size(); }

    /// Get current state of process list.
    Info getInfo(bool get_thread_list = false, bool get_profile_events = false, bool get_settings = false) const;

    // Get current state of a particular process.
    QueryStatusInfoPtr getQueryInfo(const String & query_id, bool get_thread_list = false, bool get_profile_events = false, bool get_settings = false) const;

    /// Get current state of process list per user.
    UserInfo getUserInfo(bool get_profile_events = false) const;

    Mutex & getMutex()
    {
        return mutex;
    }

    /// Updates the limit and drains the admission queue if the new value
    /// frees up slots (covers reloads to a larger value or to 0/unlimited
    /// — without this the queued waiters could be stranded until timeout).
    void setMaxSize(size_t max_size_);

    size_t getMaxSize() const
    {
        Lock lock(mutex);
        return max_size;
    }

    /// Called once at server startup. Not reloadable — see `admission_queue_enabled`.
    void setEnableAdmissionQueue(bool value)
    {
        Lock lock(mutex);
        admission_queue_enabled = value;
    }

    void setMaxInsertQueriesAmount(size_t max_insert_queries_amount_)
    {
        Lock lock(mutex);
        max_insert_queries_amount = max_insert_queries_amount_;
        /// Wake queries waiting at the query-kind limit: a raised limit may admit them now. Not every waiter
        /// has a liveness callback that would make it recheck the limit periodically.
        query_finished.notify_all();
    }

    size_t getMaxInsertQueriesAmount() const
    {
        Lock lock(mutex);
        return max_insert_queries_amount;
    }

    void setLowPriorityQueryWaitTimeMs(size_t low_priority_query_wait_time_ms_)
    {
        Lock lock(mutex);
        low_priority_query_wait_time_ms = low_priority_query_wait_time_ms_;
    }

    size_t getLowPriorityQueryWaitTimeMs() const
    {
        Lock lock(mutex);
        return low_priority_query_wait_time_ms;
    }

    void setMaxSelectQueriesAmount(size_t max_select_queries_amount_)
    {
        Lock lock(mutex);
        max_select_queries_amount = max_select_queries_amount_;
        /// Wake queries waiting at the query-kind limit: a raised limit may admit them now. Not every waiter
        /// has a liveness callback that would make it recheck the limit periodically.
        query_finished.notify_all();
    }

    size_t getMaxSelectQueriesAmount() const
    {
        Lock lock(mutex);
        return max_select_queries_amount;
    }

    void setMaxWaitingQueriesAmount(UInt64 max_waiting_queries_amount_)
    {
        max_waiting_queries_amount.store(max_waiting_queries_amount_);
        // NOTE: We cannot cancel waiting queries when limit is lowered. They have to wait anyways, but new queries will be canceled instead of waiting.
    }

    size_t getMaxWaitingQueriesAmount() const
    {
        return max_waiting_queries_amount.load();
    }

    void incrementWaiters(const QueryStatusPtr & status);
    void decrementWaiters(const QueryStatusPtr & status);

    struct OwnQuery
    {
        String user;
        String query;
    };

    /// The running query with this id, if it belongs to `user_id`. A query id is unique across users
    /// while it runs, so the id locates the entry and the user id decides whether it is that user's.
    std::optional<OwnQuery> tryGetOwnRunningQuery(const String & current_query_id, const UUID & user_id);

    /// Try call cancel() for input and output streams of query with specified id and user
    CancellationCode sendCancelToQuery(const String & current_query_id, const String & current_user);
    /// Cancel it only if it still belongs to `expected_user_id`, since user names are reusable.
    CancellationCode sendCancelToQuery(const String & current_query_id, const String & current_user, const UUID & expected_user_id);
    CancellationCode sendCancelToQuery(QueryStatusPtr elem);

    /// Remember the `BackendKeyData` pair that authenticates `CancelRequest` for a PostgreSQL
    /// connection, and the query ID of its current statement. Call again when that ID changes.
    void registerPostgreSQLCancellationKey(Int32 connection_id, UInt32 secret_key, const String & query_id);
    void unregisterPostgreSQLCancellationKey(Int32 connection_id, UInt32 secret_key);

    /// Cancel an unauthenticated PostgreSQL request. Cancels only the query of the connection that
    /// was given exactly this pair; queries from other interfaces never match.
    CancellationCode sendCancelToPostgreSQLQuery(Int32 process_id, UInt32 secret_key);

    /// Cancel the queries of the MySQL connection `connection_id` that are still being admitted (see
    /// `admission_waiters`), for MySQL `KILL QUERY <connection_id>`. Queries of other users are cancelled
    /// only if `may_kill_other_users` (the `KILL QUERY` privilege). The owner is matched by the immutable user ID,
    /// not by the name, which may be reused by another account after a rename. Returns the number of cancelled queries.
    size_t cancelAdmissionOfMySQLConnection(UInt64 connection_id, const std::optional<UUID> & current_user_id, bool may_kill_other_users);

    /// With except_ddl_backups_and_restores, BACKUP and RESTORE parts of ON CLUSTER operations run by the DDL worker are not cancelled.
    void killAllQueries(bool except_ddl_backups_and_restores = false);
};

/// Waiter callbacks of the global `AsyncLoader`, see `AsyncLoader::setWaiterCallbacks`.
void onLoadJobWaitersIncrement(const LoadJobPtr & job);
void onLoadJobWaitersDecrement(const LoadJobPtr & job);

}
