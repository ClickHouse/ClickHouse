#include <Interpreters/ProcessList.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Interpreters/CancellationChecker.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTKillQueryQuery.h>
#include <Parsers/ASTSystemQuery.h>
#include <Parsers/IAST.h>
#include <Parsers/queryNormalization.h>
#include <Processors/Executors/Runtime/IExecutor.h>
#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/OvercommitTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/Scheduler/Workload/IWorkloadEntityStorage.h>
#include <Common/Scheduler/CostUnit.h>
#include <Common/Scheduler/IResourceManager.h>
#include <Common/Scheduler/MemoryReservation.h>
#include <Common/logger_useful.h>
#include <Common/saturatedDuration.h>
#include <Common/typeid_cast.h>
#include <algorithm>
#include <chrono>
#include <limits>
#include <memory>
#include <mutex>


namespace CurrentMetrics
{
    extern const Metric Query;
    extern const Metric QueryNonInternal;
    extern const Metric QueryAdmissionQueueLength;
    extern const Metric QueryConcurrencyLimitWaiting;
    extern const Metric WaitingQuery;
}

namespace ProfileEvents
{
    extern const Event QueryAdmissionQueueWaitMicroseconds;
    extern const Event UserThrottlerBytes;
    extern const Event UserThrottlerSleepMicroseconds;
    extern const Event AllUsersThrottlerBytes;
    extern const Event AllUsersThrottlerSleepMicroseconds;
    extern const Event SelectedRows;
    extern const Event SelectedBytes;
}


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_concurrent_queries_for_all_users;
    extern const SettingsUInt64 max_concurrent_queries_for_user;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsUInt64 max_memory_usage;
    extern const SettingsUInt64 max_memory_usage_for_user;
    extern const SettingsUInt64 max_network_bandwidth_for_all_users;
    extern const SettingsUInt64 max_network_bandwidth_for_user;
    extern const SettingsUInt64 max_temporary_data_on_disk_size_for_user;
    extern const SettingsUInt64 memory_usage_overcommit_max_wait_microseconds;
    extern const SettingsUInt64 memory_overcommit_ratio_denominator_for_user;
    extern const SettingsUInt64 max_temporary_data_on_disk_size_for_query;
    extern const SettingsUInt64 priority;
    extern const SettingsMilliseconds queue_max_wait_ms;
    extern const SettingsBool replace_running_query;
    extern const SettingsMilliseconds replace_running_query_max_wait_ms;
    extern const SettingsString temporary_files_codec;
    extern const SettingsNonZeroUInt64 temporary_files_buffer_size;
    extern const SettingsOverflowMode timeout_overflow_mode;
    extern const SettingsBool trace_profile_events;
    extern const SettingsString trace_profile_events_list;
    extern const SettingsMilliseconds low_priority_query_wait_time_ms;
    extern const SettingsUInt64 reserve_memory;
    extern const SettingsUInt64 min_bytes_to_spill;
    extern const SettingsMilliseconds workload_admission_timeout_ms;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 admission_queue_alive_check_interval_ms;
}

namespace ErrorCodes
{
    extern const int TOO_MANY_SIMULTANEOUS_QUERIES;
    extern const int QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING;
    extern const int LOGICAL_ERROR;
    extern const int QUERY_WAS_CANCELLED;
    extern const int TIMEOUT_EXCEEDED;
}


/// Should we execute the query even if max_concurrent_queries limit is exhausted
static bool isUnlimitedQuery(const IAST * ast)
{
    if (!ast)
        return false;

    /// It is KILL QUERY or an async insert flush query
    if (ast->as<ASTKillQueryQuery>() || ast->getQueryKind() == IAST::QueryKind::AsyncInsertFlush)
        return true;

    /// It is SELECT FROM system.processes
    /// NOTE: This is very rough check.
    /// False negative: USE system; SELECT * FROM processes;
    /// False positive: SELECT * FROM system.processes CROSS JOIN (SELECT ...)

    if (const auto * ast_selects = ast->as<ASTSelectWithUnionQuery>())
    {
        if (!ast_selects->list_of_selects || ast_selects->list_of_selects->children.empty())
            return false;

        const auto * ast_select = ast_selects->list_of_selects->children[0]->as<ASTSelectQuery>();
        if (!ast_select)
            return false;

        if (auto database_and_table = getDatabaseAndTable(*ast_select, 0))
            return database_and_table->database == "system" && database_and_table->table == "processes";

        return false;
    }

    return false;
}

/// Should the query bypass the FIFO admission queue?
///
/// `SYSTEM RELOAD CONFIG` is the documented way to raise `max_concurrent_queries` at runtime, so it
/// must not queue behind the very limit it is about to raise: under a saturated limit the operator
/// would otherwise have no way to apply the relief. It is a cheap administrative command, in the same
/// spirit as `KILL QUERY`, which `isUnlimitedQuery` already exempts.
///
/// This is scoped to the admission queue only (an opt-in feature), so the legacy
/// `max_concurrent_queries` path keeps its existing behavior.
static bool isAdmissionExemptQuery(const IAST * ast)
{
    const auto * system_query = ast ? ast->as<ASTSystemQuery>() : nullptr;
    return system_query && system_query->type == ASTSystemQuery::Type::RELOAD_CONFIG;
}

bool isMetadataQuery(const IAST & ast)
{
    switch (ast.getQueryKind())
    {
        case IAST::QueryKind::Drop: /// Also DETACH and TRUNCATE
        case IAST::QueryKind::Undrop:
        case IAST::QueryKind::Rename:
        case IAST::QueryKind::Move: /// MOVE of access entities
        case IAST::QueryKind::Grant:
        case IAST::QueryKind::Revoke:
        case IAST::QueryKind::System:
            return true;
        case IAST::QueryKind::Create: /// Also ATTACH
        {
            /// A `SELECT` (also of a view) is analyzed and a table function is read to infer the structure.
            const auto * create = ast.as<ASTCreateQuery>();
            return !create || (!create->select && !create->as_table_function);
        }
        case IAST::QueryKind::Alter:
        {
            const auto * alter = ast.as<ASTAlterQuery>();
            if (!alter || !alter->command_list)
                return true;
            for (const auto & child : alter->command_list->children)
            {
                const auto * command = child->as<ASTAlterCommand>();
                if (!command)
                    continue;
                switch (command->type)
                {
                    /// Copy parts in the query.
                    case ASTAlterCommand::MOVE_PARTITION:
                    case ASTAlterCommand::REPLACE_PARTITION: /// Also ATTACH PARTITION ... FROM
                    case ASTAlterCommand::FETCH_PARTITION:
                    case ASTAlterCommand::ATTACH_PARTITION:
                    case ASTAlterCommand::FREEZE_PARTITION:
                    case ASTAlterCommand::FREEZE_ALL:
                    case ASTAlterCommand::EXECUTE_COMMAND:
                        return false;
                    default:
                        break;
                }
            }
            return true;
        }
        default:
            return false;
    }
}

ProcessList::EntryPtr ProcessList::insert(
    const String & query_,
    UInt64 normalized_query_hash,
    const IAST * ast,
    ContextMutablePtr query_context,
    UInt64 watch_start_nanoseconds,
    bool is_internal)
{
    EntryPtr res;

    const ClientInfo & client_info = query_context->getClientInfo();
    const Settings & settings = query_context->getSettingsRef();

    /// Read before `mutex` is taken: `Context::getUserID` locks the context, and `QueryStatus` is
    /// constructed with `mutex` held (see the constructor's own note about holding both locks).
    const std::optional<UUID> user_id = query_context->getUserID();
    const bool is_ddl_or_on_cluster_internal = query_context->isDDLOrOnClusterInternal();

    if (client_info.current_query_id.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query id cannot be empty");

    bool is_unlimited_query = isUnlimitedQuery(ast) || is_internal || client_info.is_from_introspection_port;
    const IAST::QueryKind query_kind = ast ? ast->getQueryKind() : IAST::QueryKind::Select;
    std::shared_ptr<QueryStatus> query;

    // Acquire a query slot and a memory reservation from the resource scheduler if necessary.
    // NOTE: There is a separate independent limit for the whole server `max_concurrent_queries`.
    // NOTE: If that limit is exhausted, the query will be later blocked and wait while holding a query slot.
    // NOTE: `MemoryReservation` admission may block here and evict other queries. The query may still be
    // rejected below by reject-fast `ProcessList` checks (`max_concurrent_queries*`, duplicate query id,
    // etc.), in which case the reservation was performed in vain. We accept this trade-off: the query slot
    // is already acquired at this point, and the upcoming multi-resource scheduler will admit query slots
    // and memory reservations together as a single allocation. Splitting their admission across the
    // `ProcessList` mutex would prevent that unification and is a worse design overall.
    QuerySlotPtr query_slot;
    MemoryReservationPtr memory_reservation;
    if (!is_unlimited_query)
    {
        // One deadline shared by the query slot and the memory reservation (acquired sequentially below),
        // so the whole pre-execution admission wait is bounded by a single `workload_admission_timeout_ms`
        // budget. `saturatedMilliseconds` caps the wait at ~1 year (the standard idiom — a longer timeout
        // is effectively no timeout); 0 is the explicit "no timeout" and maps to an infinite deadline.
        const UInt64 admission_timeout_ms = static_cast<UInt64>(settings[Setting::workload_admission_timeout_ms].totalMilliseconds());
        const auto admission_deadline = admission_timeout_ms
            ? std::chrono::steady_clock::now() + saturatedMilliseconds(admission_timeout_ms)
            : std::chrono::steady_clock::time_point::max();

        /// Hold a shared_ptr to keep the storage alive for the duration of this call, in case of concurrent shutdown.
        auto workload_entity_storage = query_context->getWorkloadEntityStoragePtr();
        String query_resource_name = workload_entity_storage->getQueryResourceName();
        if (!query_resource_name.empty())
        {
            // A link of another unit comes from a resource being recreated with another cost unit: run without a slot
            if (ResourceLink link = query_context->getWorkloadClassifier()->get(query_resource_name); link.unit == CostUnit::QuerySlot)
                query_slot = std::make_unique<QuerySlot>(link, admission_deadline, client_info.current_query_id);
        }
        /// No reservation for BACKUP and RESTORE: an ASYNC one runs pipelines after its request has released the reservation.
        String memory_reservation_resource_name;
        if (query_kind != IAST::QueryKind::Backup && query_kind != IAST::QueryKind::Restore)
            memory_reservation_resource_name = workload_entity_storage->getMemoryReservationResourceName();
        if (!memory_reservation_resource_name.empty())
        {
            // The same for a resource being recreated: run without a reservation
            if (ResourceLink link = query_context->getWorkloadClassifier()->get(memory_reservation_resource_name); link.unit == CostUnit::MemoryByte)
            {
                memory_reservation = std::make_unique<MemoryReservation>(
                    link, client_info.current_query_id, settings[Setting::reserve_memory], settings[Setting::min_bytes_to_spill], admission_deadline);
            }
        }
    }

    bool got_admission_slot = false;

    {
        LockAndOverCommitTrackerBlocker<std::unique_lock, Mutex> locker(mutex); /// To avoid deadlock in case of OOM
        auto & lock = locker.getUnderlyingLock();
        const auto queue_max_wait_ms = settings[Setting::queue_max_wait_ms].totalMilliseconds();

        /// Effective admission wait budget: queue_max_wait_ms → max_execution_time → default receive timeout (300s).
        /// This is the timeout used by the FIFO admission wait below, and also by the secondary-limit waits
        /// (`max_concurrent_queries_for_all_users` / `max_concurrent_queries_for_user`) once an admission slot
        /// has been transferred to us by a finishing query. A single `admission_deadline` is computed once the
        /// admission stage starts, so the admission wait and the post-handoff secondary waits share one budget
        /// and the total time a query can spend admitting is bounded by `effective_wait_ms` regardless of how
        /// many of these waits it goes through.
        UInt64 effective_wait_ms = queue_max_wait_ms
            ? queue_max_wait_ms
            : settings[Setting::max_execution_time].totalMilliseconds();

        if (effective_wait_ms == 0)
            effective_wait_ms = DBMS_DEFAULT_RECEIVE_TIMEOUT_SEC * 1000;

        /// `queue_max_wait_ms` / `max_execution_time` are user-controllable and may be set to enormous values.
        /// `steady_clock::now() + milliseconds(effective_wait_ms)` converts the duration to nanoseconds
        /// (multiplying by 1'000'000), which overflows `int64_t` for huge waits and is undefined behavior.
        /// Clamp with the shared `saturatedMilliseconds` helper, whose cap is "effectively infinite" for an
        /// admission wait, so the deadline arithmetic here and the `wait_until` calls below cannot overflow.
        const auto effective_wait = saturatedMilliseconds(effective_wait_ms);
        effective_wait_ms = effective_wait.count();

        /// --- FIFO admission control (see ProcessList.h for design overview) ---
        /// An `admission_tracked` query holds an admission slot for its whole lifetime whenever the
        /// feature is enabled, so `admission_running` stays an accurate count of running tracked
        /// queries even while `max_concurrent_queries == 0` (unlimited). This is what makes a runtime
        /// `0 -> N` reload of `max_concurrent_queries` behave correctly: the queries admitted while the
        /// limit was unlimited are already counted, so once the limit becomes finite the next arrivals
        /// observe the real running count instead of `0` and queue as expected, rather than slipping
        /// past the limit on the fast path. The FIFO *wait* only happens for a finite limit
        /// (`max_size > 0`); when unlimited, a slot is always taken immediately.
        ///
        /// `isAdmissionExemptQuery` (currently `SYSTEM RELOAD CONFIG`) is never tracked: it must stay
        /// available to raise `max_concurrent_queries` while the limit is saturated.
        const bool admission_tracked = !is_unlimited_query && admission_queue_enabled && !isAdmissionExemptQuery(ast);

        /// Connection liveness callback and its polling interval, shared by the `replace_running_query` wait,
        /// the FIFO admission wait and the post-handoff secondary-limit waits below. All of them can park a
        /// query for a user-controlled amount of time, so all of them must give up once the client is gone —
        /// the last two additionally hold (or are about to hold) an admission slot that has to be handed to
        /// the next waiter. This is deliberately *not* conditional on `admission_tracked`: the replacement
        /// wait exists with the admission queue disabled too, and a disconnected client must not sit out
        /// `replace_running_query_max_wait_ms` and then run its query. It is empty when the protocol does not
        /// provide a liveness check, in which case the waits skip the liveness loop.
        const std::function<bool()> is_alive = query_context->getConnectionAliveCheck();
        const UInt64 alive_check_interval_ms = std::clamp(static_cast<UInt64>(
            query_context->getServerSettings()[ServerSetting::admission_queue_alive_check_interval_ms]),
            UInt64(500), UInt64(10000));

        /// Call `is_alive` without holding `mutex`: the native protocol's callback reads the packets the client
        /// has sent meanwhile (to notice its `Cancel`, see `TCPHandler`), which may wait for the rest of a
        /// packet. Every caller below rechecks the state guarded by `mutex` afterwards. `mutex` is taken back
        /// even if the callback throws, because the cleanup guards of the waits need it.
        auto client_alive = [&]
        {
            lock.unlock();
            SCOPE_EXIT(lock.lock());
            return is_alive();
        };

        /// From here until the registration below, the waits (starting with the `replace_running_query` wait)
        /// can park the query for a long time while it is not reachable through `processes`. Publish it in
        /// `admission_waiters`, so that the out-of-band cancellation paths and the bulk cancellation in
        /// `killAllQueries` can still cancel it (see `cancelAdmissionWaitersLocked`).
        AdmissionWaiter waiter{
            .query_id = client_info.current_query_id, .user = client_info.current_user, .user_id = user_id, .interface = client_info.interface,
            .is_ddl_backup_or_restore = is_ddl_or_on_cluster_internal
                && (query_kind == IAST::QueryKind::Backup || query_kind == IAST::QueryKind::Restore),
            .granted = false, .cancelled = false, .cv = {}};
        admission_waiters.push_back(&waiter);
        SCOPE_EXIT(std::erase(admission_waiters, &waiter));

        auto throw_if_cancelled = [&]
        {
            if (waiter.cancelled)
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled while waiting for admission");
        };

        /// Replacing a query must happen before taking an admission slot. The old query can take up to
        /// `replace_running_query_max_wait_ms` to leave the process list; occupying a FIFO slot during
        /// that wait would block unrelated queries despite no replacement query executing yet.
        if (auto user_process_list = user_to_queries.find(client_info.current_user);
            user_process_list != user_to_queries.end())
        {
            /// References and pointers to elements of `unordered_map` stay valid after a rehash,
            /// unlike iterators. `user_to_queries` entries are never erased, so this remains valid
            /// while `query_finished.wait_*` temporarily releases `mutex`.
            auto * user_process_list_ptr = &user_process_list->second;
            auto running_query = user_process_list_ptr->queries.find(client_info.current_query_id);
            if (running_query != user_process_list_ptr->queries.end())
            {
                if (!settings[Setting::replace_running_query])
                    throw Exception(ErrorCodes::QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING, "Query with id = {} is already running.", client_info.current_query_id);

                const auto replace_running_query_max_wait_ms = settings[Setting::replace_running_query_max_wait_ms].totalMilliseconds();
                const auto replace_deadline = std::chrono::steady_clock::now()
                    + saturatedMilliseconds(replace_running_query_max_wait_ms);
                /// Bind the cancellation to the query being replaced: the waits below release `mutex`, so once
                /// it has left, an unrelated query may register under the same id. That one must not be
                /// killed; the duplicate id check before the registration rejects this replacement instead.
                const QueryStatusPtr victim = running_query->second;
                auto old_query_finished = [&]
                {
                    running_query = user_process_list_ptr->queries.find(client_info.current_query_id);
                    if (running_query == user_process_list_ptr->queries.end() || running_query->second != victim)
                        return true;
                    running_query->second->is_killed.store(true, std::memory_order_relaxed);
                    return false;
                };

                /// Ask the old query to cancel before every wait, including the first one.
                if (!old_query_finished())
                {
                    if (!replace_running_query_max_wait_ms)
                        throw Exception(ErrorCodes::QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING,
                                        "Query with id = {} is already running and can't be stopped",
                                        client_info.current_query_id);

                    /// Setting `is_killed` alone does not stop the old query's executors; cancel it properly.
                    /// Do it without the lock: a cancellation can destroy process list entries, which take it.
                    /// `mutex` is taken back even if the cancellation throws, because the cleanup guards need it.
                    {
                        lock.unlock();
                        SCOPE_EXIT(lock.lock());
                        sendCancelToQuery(victim);
                    }

                    /// The wait also ends when this query is cancelled (`cancelAdmissionWaitersLocked` notifies
                    /// `query_finished`), e.g. by the bulk cancellation at shutdown: otherwise it would start once
                    /// the victim is gone, after the cancellation snapshot.
                    auto replacement_wait_over = [&] { return waiter.cancelled || old_query_finished(); };

                    if (is_alive && alive_check_interval_ms > 0)
                    {
                        while (!replacement_wait_over())
                        {
                            auto now = std::chrono::steady_clock::now();
                            if (now >= replace_deadline)
                                break;

                            auto chunk = std::min(
                                std::chrono::milliseconds(alive_check_interval_ms),
                                std::chrono::duration_cast<std::chrono::milliseconds>(replace_deadline - now));
                            query_finished.wait_for(lock, chunk, replacement_wait_over);

                            if (!replacement_wait_over() && !client_alive())
                                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                                                "Query replacement cancelled: client disconnected while waiting for the old query");
                        }
                    }
                    else if (!query_finished.wait_until(lock, replace_deadline, replacement_wait_over))
                    {
                        throw Exception(ErrorCodes::QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING,
                                        "Query with id = {} is already running and can't be stopped",
                                        client_info.current_query_id);
                    }

                    throw_if_cancelled();

                    if (is_alive && !client_alive())
                        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                                        "Query replacement cancelled: client disconnected while waiting for the old query");

                    if (!old_query_finished())
                        throw Exception(ErrorCodes::QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING,
                                        "Query with id = {} is already running and can't be stopped",
                                        client_info.current_query_id);
                }
            }
        }

        /// The admission budget starts here, after the `replace_running_query` wait: that wait has its own
        /// budget (`replace_running_query_max_wait_ms`) and must not eat into `queue_max_wait_ms`. Otherwise a
        /// replacement whose victim took a while to shut down would reach the queue with most of its admission
        /// budget already spent and be rejected with `TOO_MANY_SIMULTANEOUS_QUERIES` without ever having
        /// queued for that long.
        const auto admission_deadline = std::chrono::steady_clock::now() + effective_wait;

        /// Read `max_size` only now, after the `replace_running_query` wait above, which releases `mutex`:
        /// `max_concurrent_queries` may have been reloaded meanwhile. A stale finite limit would park this
        /// query in a queue that `setMaxSize` has already drained for the switch to unlimited, where no
        /// release would ever grant it a slot; a stale `0` would let it bypass a newly finite limit.
        const bool needs_admission = admission_tracked && max_size;

        if (needs_admission && admission_running >= max_size)
        {
            /// Enqueue the waiter (FIFO).
            admission_queue.push_back(&waiter);

            /// Guard: on exception, clean up our deque entry or release a
            /// slot that was granted to us just before the throw.
            SCOPE_EXIT({
                if (!got_admission_slot)
                {
                    if (waiter.granted)
                    {
                        /// We were granted but are throwing — release the slot.
                        releaseAdmissionSlotLocked(lock);
                    }
                    else
                    {
                        std::erase(admission_queue, &waiter);
                    }
                }
            });

            CurrentMetrics::Increment queue_length_increment(CurrentMetrics::QueryAdmissionQueueLength);
            Stopwatch admission_watch;

            /// The event is documented as the total time spent waiting in the FIFO admission queue, so it
            /// must be recorded on every exit path, not only on the one where the slot was granted: a
            /// waiter that times out or is cancelled is exactly the case that spends the most time queued,
            /// and reporting zero for it would hide the overload it is evidence of.
            SCOPE_EXIT({
                ProfileEvents::increment(
                    ProfileEvents::QueryAdmissionQueueWaitMicroseconds, admission_watch.elapsedMicroseconds());
            });

            /// Predicate: the releaser has granted us the slot, or the query was cancelled.
            auto my_turn = [&] { return waiter.granted || waiter.cancelled; };

            if (is_alive && alive_check_interval_ms > 0)
            {
                /// Periodic alive-check loop, bounded by the shared admission deadline.
                while (!my_turn())
                {
                    auto now = std::chrono::steady_clock::now();
                    if (now >= admission_deadline)
                    {
                        throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
                                        "Too many simultaneous queries. Maximum: {}. Waited {} ms.",
                                        max_size, effective_wait_ms);
                    }

                    auto chunk = std::min(
                        std::chrono::milliseconds(alive_check_interval_ms),
                        std::chrono::duration_cast<std::chrono::milliseconds>(admission_deadline - now));

                    waiter.cv.wait_for(lock, chunk, my_turn);

                    if (!my_turn() && is_alive && !client_alive())
                    {
                        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                                        "Query admission cancelled: client disconnected while waiting in queue");
                    }
                }
            }
            else
            {
                /// Simple wait, bounded by the shared admission deadline, no alive check.
                if (!waiter.cv.wait_until(lock, admission_deadline, my_turn))
                {
                    throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
                                    "Too many simultaneous queries. Maximum: {}. Waited {} ms.",
                                    max_size, effective_wait_ms);
                }
            }

            throw_if_cancelled();

            /// Final alive-check after the slot has been granted but before we commit to using it.
            /// The periodic loop above only checks liveness while still waiting (`!my_turn()`). If the
            /// releaser transferred the slot to us between two periodic checks, a client that disconnected
            /// in the meantime would otherwise be admitted and execute its query. Re-check here so that a
            /// disconnected waiter is cancelled before consuming the slot; the `SCOPE_EXIT` above releases
            /// the already-granted slot when we throw.
            if (is_alive && !client_alive())
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                                "Query admission cancelled: client disconnected while waiting in queue");

            /// Slot was transferred to us by the releaser (no counter change).
            got_admission_slot = true;
        }
        else if (admission_tracked)
        {
            /// A slot is free under a finite limit, or the limit is unlimited (`max_size == 0`). Either
            /// way take a slot immediately and keep the running count accurate; it is released through
            /// the same paths (early release in `executeQuery` or `~ProcessListEntry`) as any admitted query.
            ++admission_running;
            got_admission_slot = true;
        }

        /// Guard: if any subsequent check throws (max_insert_queries_amount,
        /// max_concurrent_queries_for_all_users, etc.), release the admission slot.
        scope_guard admission_rollback([&]
        {
            if (got_admission_slot)
            {
                releaseAdmissionSlotLocked(lock);
                got_admission_slot = false;
                /// If `QueryStatus` was already constructed, also clear its flag so that a
                /// destructing `ProcessListEntry` does not release the same slot a second time.
                if (query)
                    query->holds_admission_slot = false;
            }
        });

        /// Secondary-limit checks vs the admission early-release window: a finishing query releases
        /// its admission slot early (in `executeQuery`), before its `ProcessListEntry` destructor
        /// decrements `non_internal_processes` / `query_kind_amounts` / the per-user counters. A query
        /// admitted on that freed slot — transferred from the finishing query, or acquired on the fast
        /// path right after the release — can therefore observe the finishing query as still counted.
        /// Rejecting on such a transient overcount would fail a query holding a valid admission slot,
        /// so when we hold one, wait on `query_finished` for the relevant early-released teardowns to
        /// drain, bounded by the remaining admission budget (`admission_deadline`).
        ///
        /// But we must wait only while draining those teardowns can actually bring the counter under
        /// the limit. A completing teardown decrements both the live counter and its pending-teardown
        /// count under the same lock (see `~ProcessListEntry`), so `current - pending` — the genuinely
        /// running, not-early-released queries of this scope — is invariant as teardowns drain. Hence
        /// `current - pending < limit` (written `current < limit + pending` to avoid unsigned
        /// underflow) is exactly the condition under which waiting can succeed. When it does not hold,
        /// the limit is full of running queries that no teardown will clear, so we throw immediately
        /// instead of parking — a long wait would hoard the global admission slot for the whole
        /// teardown window (which can be long, e.g. a slow client still receiving results), forcing
        /// queries of other kinds/users into the queue while an execution slot sits idle. On throw,
        /// the rollback guard above hands the slot to the next waiter.
        ///
        /// The teardown count is scoped to the counter under test: per-query-kind for the kind limits,
        /// per-user for the user limit, and the global `admission_pending_teardowns` only for the
        /// all-users limit on `non_internal_processes`. An unrelated teardown (a different kind/user)
        /// cannot decrement *this* counter, so it is excluded from `pending`. Without an admission slot
        /// (admission queue disabled) the checks keep their legacy behavior.
        ///
        /// Set whenever one of the concurrency-limit waits below may have released `mutex`. Another query can
        /// register while we wait for one limit, invalidating a limit checked earlier, so after any such wait
        /// all limits are checked again (see the loop below).
        bool limits_waited = false;

        auto passes_secondary_limit = [&](auto && under_limit, auto && drain_can_clear)
        {
            if (!got_admission_slot)
                return under_limit();

            /// We hold an admission slot and may park here until the relevant early-release teardowns
            /// drain. Mirror the FIFO admission loop's liveness handling: if the client disconnects while
            /// we wait, stop holding `admission_running` for an abandoned request — throw so the
            /// `admission_rollback` guard hands the slot to the next waiter, instead of keeping other
            /// clients queued behind a dead one for up to the fallback timeout. Reaching the deadline is
            /// not an error here: fall through and let `under_limit()` decide, so the caller throws the
            /// precise `TOO_MANY_SIMULTANEOUS_QUERIES` message for the limit in question.
            auto should_stop = [&] { return waiter.cancelled || under_limit() || !drain_can_clear(); };
            bool waited = false;
            std::optional<CurrentMetrics::Increment> limit_waiting_increment;
            if (!should_stop() && std::chrono::steady_clock::now() < admission_deadline)
                limit_waiting_increment.emplace(CurrentMetrics::QueryConcurrencyLimitWaiting);
            if (is_alive && alive_check_interval_ms > 0)
            {
                while (!should_stop())
                {
                    auto now = std::chrono::steady_clock::now();
                    if (now >= admission_deadline)
                        break;

                    auto chunk = std::min(
                        std::chrono::milliseconds(alive_check_interval_ms),
                        std::chrono::duration_cast<std::chrono::milliseconds>(admission_deadline - now));

                    limits_waited = true;
                    waited = true;
                    query_finished.wait_for(lock, chunk, should_stop);

                    if (!should_stop() && is_alive && !client_alive())
                        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                                        "Query admission cancelled: client disconnected while waiting at a secondary limit");
                }
            }
            else if (!should_stop() && std::chrono::steady_clock::now() < admission_deadline)
            {
                limits_waited = true;
                waited = true;
                query_finished.wait_until(lock, admission_deadline, should_stop);
            }

            throw_if_cancelled();

            /// Post-wakeup liveness recheck, mirroring the FIFO admission wait. The loop above exits as
            /// soon as `should_stop()` holds, so a client that hung up during the very interval in which
            /// the finishing query dropped the counter would otherwise slip through and run its query
            /// while holding the transferred admission slot. Only a successful outcome needs the check:
            /// if we are still over the limit, the caller throws `TOO_MANY_SIMULTANEOUS_QUERIES` anyway.
            /// Only a wait can let the client go away unnoticed, and the check releases `mutex` (so the limits
            /// are checked again, see `limits_waited`), so do it only after a wait.
            const bool passes = under_limit();
            if (passes && waited && is_alive && !client_alive())
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                                "Query admission cancelled: client disconnected while waiting at a secondary limit");

            return passes;
        };

        /// Number of early-released-but-not-yet-destroyed queries of `kind` (see the scoping note above).
        auto query_kind_pending_teardowns_count = [&](IAST::QueryKind kind) -> ProcessList::QueryAmount
        {
            auto found = query_kind_pending_teardowns.find(kind);
            return found != query_kind_pending_teardowns.end() ? found->second : 0;
        };

        /// Without an admission slot (admission queue disabled, or a query it does not track) the limits keep
        /// their legacy `queue_max_wait_ms`-bounded wait. All of them share one deadline, so that rechecking
        /// the limits after a wait does not restart the wait for each of them.
        const auto legacy_limits_deadline = std::chrono::steady_clock::now() + saturatedMilliseconds(queue_max_wait_ms);
        /// Like the other waits, it gives up once the client is gone (polling `is_alive` without holding `mutex`,
        /// see `client_alive`), so that a query of a disconnected client is not run once the limit clears.
        auto passes_legacy_limit = [&](auto && under_limit)
        {
            if (under_limit())
                return true;
            if (!queue_max_wait_ms || std::chrono::steady_clock::now() >= legacy_limits_deadline)
                return false;
            limits_waited = true;
            CurrentMetrics::Increment limit_waiting_increment(CurrentMetrics::QueryConcurrencyLimitWaiting);
            auto should_stop = [&] { return waiter.cancelled || under_limit(); };
            if (is_alive && alive_check_interval_ms > 0)
            {
                while (!should_stop())
                {
                    auto now = std::chrono::steady_clock::now();
                    if (now >= legacy_limits_deadline)
                        break;

                    auto chunk = std::min(
                        std::chrono::milliseconds(alive_check_interval_ms),
                        std::chrono::duration_cast<std::chrono::milliseconds>(legacy_limits_deadline - now));
                    query_finished.wait_for(lock, chunk, should_stop);

                    if (!should_stop() && !client_alive())
                        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                                        "Query cancelled: client disconnected while waiting at a concurrency limit");
                }
            }
            else
            {
                query_finished.wait_until(lock, legacy_limits_deadline, should_stop);
            }
            throw_if_cancelled();

            /// The loop above exits as soon as the limit clears, so a client that went away meanwhile is noticed
            /// only here. The check releases `mutex`, which is fine: `limits_waited` makes the caller check all
            /// limits again.
            const bool passes = under_limit();
            if (passes && is_alive && !client_alive())
                throw Exception(ErrorCodes::QUERY_WAS_CANCELLED,
                                "Query cancelled: client disconnected while waiting at a concurrency limit");
            return passes;
        };

        /// Every wait below releases `mutex`, and another query may register meanwhile, so a limit that
        /// passed before a later wait may be exceeded after it. Check all limits again until a full pass
        /// completes without waiting: only then do they all hold together under `mutex` up to the
        /// registration below. Every wait is bounded by a deadline fixed before the loop, and a pass after
        /// the deadlines does not wait, so the loop terminates.
        do
        {
            limits_waited = false;

            if (!is_unlimited_query && max_size && !admission_queue_enabled)
            {
                /// Legacy path: broadcast condvar (admission queue disabled).
                auto under_limit = [&] { return non_internal_processes < max_size; };
                if (!under_limit())
                {
                    if (queue_max_wait_ms)
                        LOG_WARNING(getLogger("ProcessList"), "Too many simultaneous queries, will wait {} ms.", queue_max_wait_ms);
                    if (!passes_legacy_limit(under_limit))
                        throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
                                        "Too many simultaneous queries. Maximum: {}",
                                        max_size);
                }
            }

            if (!is_unlimited_query)
            {
                /// See the comment at `passes_secondary_limit` above: wait out in-flight early-release
                /// teardowns (a finishing query that already freed its admission slot still counts toward
                /// `query_kind_amounts` until its `ProcessListEntry` destructor runs), then reject if the
                /// limit is genuinely full.
                if (max_insert_queries_amount && query_kind == IAST::QueryKind::Insert)
                {
                    /// `max_insert_queries_amount` may be reloaded while `passes_secondary_limit` waits; `0` means unlimited.
                    auto under_limit = [&] { return !max_insert_queries_amount || getQueryKindAmount(query_kind) < max_insert_queries_amount; };
                    auto drain_can_clear = [&]
                    {
                        return !max_insert_queries_amount
                            || getQueryKindAmount(query_kind) < max_insert_queries_amount + query_kind_pending_teardowns_count(query_kind);
                    };
                    if (!passes_secondary_limit(under_limit, drain_can_clear))
                        throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
                                        "Too many simultaneous insert queries. Maximum: {}, current: {}",
                                        max_insert_queries_amount, getQueryKindAmount(query_kind));
                }
                if (max_select_queries_amount && query_kind == IAST::QueryKind::Select)
                {
                    /// `max_select_queries_amount` may be reloaded while `passes_secondary_limit` waits; `0` means unlimited.
                    auto under_limit = [&] { return !max_select_queries_amount || getQueryKindAmount(query_kind) < max_select_queries_amount; };
                    auto drain_can_clear = [&]
                    {
                        return !max_select_queries_amount
                            || getQueryKindAmount(query_kind) < max_select_queries_amount + query_kind_pending_teardowns_count(query_kind);
                    };
                    if (!passes_secondary_limit(under_limit, drain_can_clear))
                        throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
                                        "Too many simultaneous select queries. Maximum: {}, current: {}",
                                        max_select_queries_amount, getQueryKindAmount(query_kind));
                }
            }

            {
                /**
                 * `max_size` check above is controlled by `max_concurrent_queries` server setting and is a "hard" limit for how many
                 * queries the server can process concurrently. It is configured at startup. When the server is overloaded with queries and the
                 * hard limit is reached it is impossible to connect to the server to run queries for investigation.
                 *
                 * With `max_concurrent_queries_for_all_users` it is possible to configure an additional, runtime configurable, limit for query concurrency.
                 * Usually it should be configured just once for `default_profile` which is inherited by all users. DBAs can override
                 * this setting when connecting to ClickHouse, or it can be configured for a DBA profile to have a value greater than that of
                 * the default profile (or 0 for unlimited).
                 *
                 * One example is to set `max_size=X`, `max_concurrent_queries_for_all_users=X-10` for default profile,
                 * and `max_concurrent_queries_for_all_users=0` for DBAs or accounts that are vital for ClickHouse operations (like metrics
                 * exporters).
                 *
                 * Another creative example is to configure `max_concurrent_queries_for_all_users=50` for "analyst" profiles running adhoc queries
                 * and `max_concurrent_queries_for_all_users=100` for "customer facing" services. This way "analyst" queries will be rejected
                 * once is already processing 50+ concurrent queries (including analysts or any other users).
                 */

                if (!is_unlimited_query && settings[Setting::max_concurrent_queries_for_all_users]
                    && non_internal_processes >= settings[Setting::max_concurrent_queries_for_all_users])
                {
                    const size_t limit = settings[Setting::max_concurrent_queries_for_all_users];
                    auto under_limit = [&] { return non_internal_processes < limit; };

                    /// Unlike the per-user and per-kind limits, this one keeps its legacy contract even when we
                    /// hold an admission slot: with an explicit `queue_max_wait_ms` the query waits for the
                    /// running count to drop under the limit for the rest of the shared admission budget
                    /// (`admission_deadline`), not only for the in-flight early-release teardowns. The
                    /// slot-hoarding argument for fast-failing does not apply here: every query subject to
                    /// this limit is blocked until `non_internal_processes < limit` anyway, so the slot we
                    /// hold cannot be used by another such query. With `queue_max_wait_ms = 0` the legacy
                    /// path rejects immediately, so we only wait out in-flight early-release teardowns (a
                    /// finishing query that already freed its slot still counts toward
                    /// `non_internal_processes` until its destructor runs), while draining them can clear the
                    /// limit. This is the global limit, so any teardown is relevant — use
                    /// `admission_pending_teardowns`. Without a slot (admission queue disabled), keep the
                    /// legacy `queue_max_wait_ms`-bounded wait.
                    auto drain_can_clear = [&]
                    {
                        return queue_max_wait_ms != 0 || non_internal_processes < limit + admission_pending_teardowns;
                    };
                    if (got_admission_slot
                        ? !passes_secondary_limit(under_limit, drain_can_clear)
                        : !passes_legacy_limit(under_limit))
                        throw Exception(
                            ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
                            "Too many simultaneous queries for all users. "
                            "Current: {}, maximum: {}",
                            non_internal_processes,
                            settings[Setting::max_concurrent_queries_for_all_users].toString());
                }
            }

            /** Why we use current user?
              * Because initial one is passed by client and credentials for it is not verified,
              *  and using initial_user for limits will be insecure.
              *
              * Why we use current_query_id?
              * Because we want to allow distributed queries that will run multiple secondary queries on same server,
              *  like SELECT count() FROM remote('127.0.0.{1,2}', system.numbers)
              *  so they must have different query_ids.
              */

            {
                auto user_process_list_it = user_to_queries.find(client_info.current_user);

                if (user_process_list_it != user_to_queries.end())
                {
                    /// The waits below release `mutex`, and another user's first query may then rehash
                    /// `user_to_queries`, invalidating the iterator. References to its elements stay valid
                    /// (entries are never erased), so only the reference is used after this point.
                    ProcessListForUser & user_process_list = user_process_list_it->second;
                    /// A query of the DDL queue runs an entry of an already counted query, which may be waiting for it on this host.
                    if (!is_unlimited_query && !is_ddl_or_on_cluster_internal && settings[Setting::max_concurrent_queries_for_user]
                        && user_process_list.non_internal_queries >= settings[Setting::max_concurrent_queries_for_user])
                    {
                        const size_t limit = settings[Setting::max_concurrent_queries_for_user];
                        auto & user_queries = user_process_list.non_internal_queries;
                        auto under_limit = [&] { return user_queries < limit; };

                        /// Same as `max_concurrent_queries_for_all_users` above, but scoped to this user:
                        /// only this user's early-release teardowns can decrement `non_internal_queries`,
                        /// so wait on the per-user counter while draining it can clear the limit, then reject.
                        auto & user_pending_teardowns = user_process_list.admission_pending_teardowns;
                        auto drain_can_clear = [&] { return user_queries < limit + user_pending_teardowns; };
                        if (got_admission_slot
                            ? !passes_secondary_limit(under_limit, drain_can_clear)
                            : !passes_legacy_limit(under_limit))
                            throw Exception(
                                ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
                                "Too many simultaneous queries for user {}. "
                                "Current: {}, maximum: {}",
                                client_info.current_user,
                                user_queries,
                                settings[Setting::max_concurrent_queries_for_user].toString());
                    }

                }
            }
        }
        while (limits_waited);

        /// Nothing between this check and the registration below releases `mutex`, so a cancellation that
        /// arrived during any of the waits above (or after the last of them) is not lost.
        throw_if_cancelled();

        /// Check other users running query with our query_id
        if (auto query_user = queries_to_user.find(client_info.current_query_id); query_user != queries_to_user.end() && query_user->second != client_info.current_user)
        {
            throw Exception(ErrorCodes::QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING,
                            "Query with id = {} is already running by user {}",
                            client_info.current_query_id, query_user->second);
        }

        /// Re-check that this user has no query with our `query_id` any more.
        ///
        /// The `replace_running_query` stage above runs *before* the admission queue and the
        /// secondary-limit waits, and every one of those waits releases `mutex`. So two replacements of
        /// the same victim can both observe the victim gone, both leave the replacement stage, and then
        /// both reach the registration below: the second `user_process_list.queries.emplace(...)` would
        /// silently do nothing (the key already belongs to the first one) while the second query is still
        /// linked into `processes`, and its `~ProcessListEntry` would then fail to find itself and call
        /// `std::terminate`. Nothing between this check and the registration below releases `mutex`, so
        /// checking here closes that window.
        ///
        /// Waiting for the winner to finish instead of throwing is deliberately not done: by this point we
        /// may already hold an admission slot, and parking on it for up to `replace_running_query_max_wait_ms`
        /// would hoard that slot — the very thing the early placement of the replacement wait avoids.
        if (auto user_queries = user_to_queries.find(client_info.current_user);
            user_queries != user_to_queries.end() && user_queries->second.queries.contains(client_info.current_query_id))
        {
            throw Exception(ErrorCodes::QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING,
                            "Query with id = {} is already running.",
                            client_info.current_query_id);
        }

        auto user_process_list_it = user_to_queries.find(client_info.current_user);
        if (user_process_list_it == user_to_queries.end())
        {
            /// Lives as long as the server (entries are never erased), not the query that first comes from this user.
            ServerOwnedMemoryScope not_charged_to_the_query;
            user_process_list_it = user_to_queries.emplace(std::piecewise_construct,
                std::forward_as_tuple(client_info.current_user),
                std::forward_as_tuple(query_context->getGlobalContext(), this)).first;
        }
        ProcessListForUser & user_process_list = user_process_list_it->second;

        /// A new period starts with the user's next query rather than when its last one left, because a query
        /// settles what it holds after it leaves the list. Set the limits before the group is attached below, so
        /// that what the query already allocated is checked against them.
        const bool starts_a_new_period = user_process_list.queries.empty();
        if (starts_a_new_period)
            user_process_list.startNewPeriod();

        /// Track memory usage for all simultaneously running queries from single user.
        /// A value above the Int64 range would turn into a negative limit.
        const Int64 max_memory_usage_for_user = static_cast<Int64>(
            std::min<UInt64>(settings[Setting::max_memory_usage_for_user], std::numeric_limits<Int64>::max()));
        if (starts_a_new_period)
            user_process_list.user_memory_tracker.setHardLimit(max_memory_usage_for_user);
        else
            user_process_list.user_memory_tracker.setOrRaiseHardLimit(max_memory_usage_for_user);
        user_process_list.user_memory_tracker.setSoftLimit(static_cast<Int64>(
            std::min<UInt64>(settings[Setting::memory_overcommit_ratio_denominator_for_user], std::numeric_limits<Int64>::max())));
        user_process_list.user_memory_tracker.setDescription("User");

        /// Actualize thread group info
        CurrentThread::attachQueryForLog(query_);
        auto thread_group = CurrentThread::getGroup();
        if (thread_group)
        {
            thread_group->performance_counters.setUserCounters(&user_process_list.user_performance_counters);

            /// A nested group (a view, a flush run by `SYSTEM FLUSH ASYNC INSERT QUEUE`, a dictionary load) is
            /// charged through the group above it, and would be charged to the user twice.
            if (!thread_group->isNested())
            {
                thread_group->memory_tracker.reparent(&user_process_list.user_memory_tracker);
                thread_group->memory_pressure_monitor.setParent(user_process_list.user_memory_pressure_monitor);
            }
            if (user_process_list.user_temp_data_on_disk)
            {
                TemporaryDataOnDiskSettings temporary_data_on_disk_settings
                {
                    .max_size_on_disk = settings[Setting::max_temporary_data_on_disk_size_for_query],
                    .compression_codec = settings[Setting::temporary_files_codec],
                    .buffer_size = settings[Setting::temporary_files_buffer_size],
                    .metrics = {}, /// Metrics are set by child scopes
                };

                if (user_process_list.user_temp_data_on_disk)
                    query_context->setTempDataOnDisk(std::make_shared<TemporaryDataOnDiskScope>(
                        user_process_list.user_temp_data_on_disk, std::move(temporary_data_on_disk_settings)));
            }

            /// Set query-level memory trackers
            thread_group->memory_tracker.setOrRaiseHardLimit(settings[Setting::max_memory_usage]);
            configureMemoryTrackerFromSettings(query_context->hasTraceCollector(), thread_group->memory_tracker, settings);

            /// Reapply sampling
            if (current_thread)
                current_thread->resolveMemorySampleConfig();

            if (query_context->hasTraceCollector() && settings[Setting::trace_profile_events])
            {
                const String & list_of_events_to_trace = settings[Setting::trace_profile_events_list];
                if (!list_of_events_to_trace.empty())
                {
                    /// Trace specific profile events
                    thread_group->performance_counters.setTraceProfileEvents(list_of_events_to_trace);
                }
                else
                {
                    /// Trace all profile events
                    thread_group->performance_counters.setTraceAllProfileEvents();
                }
            }

            thread_group->memory_tracker.setDescription("Query");
            thread_group->memory_tracker.setOvercommitWaitingTime(settings[Setting::memory_usage_overcommit_max_wait_microseconds]);

            /// NOTE: Do not set the limit for thread-level memory tracker since it could show unreal values
            ///  since allocation and deallocation could happen in different threads
        }

        query = std::make_shared<QueryStatus>(
            query_context,
            query_,
            normalized_query_hash,
            client_info,
            user_id,
            priorities.insert(
                settings[Setting::priority],
                saturatedMilliseconds(settings[Setting::low_priority_query_wait_time_ms].totalMilliseconds())),
            std::move(query_slot),
            std::move(memory_reservation),
            got_admission_slot,
            std::move(thread_group),
            query_kind,
            settings,
            watch_start_nanoseconds,
            is_internal);

        /// Pre-create the per-query-kind map keys before the query is registered in `processes`, so the
        /// counter updates below cannot allocate. `query_kind_amounts` and `query_kind_pending_teardowns`
        /// are only ever grown together and never erase keys, so seeding both here keeps them in lockstep
        /// and makes the post-registration `increaseQueryKindAmount` allocation-free. Throwing here is
        /// safe: nothing has been registered yet, so there is nothing to roll back (the `admission_rollback`
        /// guard still releases the admission slot).
        if (!is_internal)
        {
            query_kind_amounts.try_emplace(query_kind, 0);
            query_kind_pending_teardowns.try_emplace(query_kind, 0);
        }

        auto process_it = processes.emplace(
            processes.end(),
            query);

        /// Only the entry removes the query from `processes`, so nothing may throw until it is registered.
        std::optional<LockMemoryExceptionInThread> lock_memory_exception(std::in_place, VariableContext::Global);

        /// We should not include internal queries for limiting the number of simultaneous queries.
        if (!is_internal)
        {
            ++non_internal_processes;
            increaseQueryKindAmount(query_kind);
        }

        /// Until the owning `ProcessListEntry` is constructed below, nothing rolls back this `processes`
        /// entry or the counters just incremented for it. A throwing allocation in `appendTask` or in the
        /// `Entry` construction would otherwise leave `system.processes` and the secondary concurrency
        /// counters inflated for a query that has no `ProcessListEntry` to clean it up. Guard that window.
        ///
        /// The per-user registration below (the `user_process_list.queries` / `queries_to_user` maps and the
        /// per-user counter) allocates and can throw `bad_alloc`. It is done *before* constructing the owning
        /// `ProcessListEntry`, inside this same guard, so that registration is complete and self-consistent
        /// by the time the `Entry` takes over cleanup. Otherwise a throw there would leave `~ProcessListEntry`
        /// unable to find the query (it would `std::terminate`), or decrementing `non_internal_queries` that
        /// was never incremented. The map erases here are idempotent (no-ops when the key was never inserted,
        /// so a partial registration rolls back exactly), and `non_internal_queries` is only undone once it
        /// was actually incremented. The guard is dismissed as soon as the `Entry` takes ownership.
        ///
        /// The same applies to the `CancellationChecker` registration below: once `appendTask` has
        /// inserted the query into the checker's set, the checker keeps the `QueryStatus` (and with it
        /// the acquired `QuerySlot` / `MemoryReservation`) alive until `max_execution_time` expires.
        /// If the `Entry` construction then throws, no `~ProcessListEntry` will ever run to call
        /// `appendDoneTasks`, so the guard has to do it.
        bool non_internal_queries_incremented = false;
        bool registered_in_cancellation_checker = false;
        scope_guard registration_rollback([&]
        {
            if (registered_in_cancellation_checker)
                CancellationChecker::getInstance().appendDoneTasks(query);
            user_process_list.queries.erase(client_info.current_query_id);
            queries_to_user.erase(client_info.current_query_id);
            if (non_internal_queries_incremented)
                --user_process_list.non_internal_queries;
            if (!is_internal)
            {
                decreaseQueryKindAmount(query_kind);
                --non_internal_processes;
            }
            processes.erase(process_it);
        });

        (*process_it)->setUserProcessList(&user_process_list);

        user_process_list.queries.emplace(client_info.current_query_id, query);
        queries_to_user.emplace(client_info.current_query_id, client_info.current_user);
        if (!is_internal)
        {
            ++user_process_list.non_internal_queries;
            non_internal_queries_incremented = true;
        }
        lock_memory_exception.reset();

        registered_in_cancellation_checker = CancellationChecker::getInstance().appendTask(query, query_context->getSettingsRef()[Setting::max_execution_time].totalMicroseconds(), query_context->getSettingsRef()[Setting::timeout_overflow_mode]);

        res = std::make_shared<Entry>(*this, process_it, registered_in_cancellation_checker);
        registration_rollback.release();

        (*process_it)->setProcessListEntry(res);

        /// `ProcessListEntry` now owns the query's admission slot and will either release it
        /// during normal teardown or account for an early release. Do not leave the rollback
        /// guard armed across the throttler setup below: those allocations may throw after the
        /// query is visible in the secondary-limit counters, and releasing the slot without
        /// pending-teardown accounting would let the next admitted query observe a transient
        /// overcount and be rejected.
        admission_rollback.release();

        if (!total_network_throttler && settings[Setting::max_network_bandwidth_for_all_users])
        {
            total_network_throttler = std::make_shared<Throttler>(
                settings[Setting::max_network_bandwidth_for_all_users],
                ProfileEvents::AllUsersThrottlerBytes,
                ProfileEvents::AllUsersThrottlerSleepMicroseconds);
        }

        if (!user_process_list.user_throttler)
        {
            if (settings[Setting::max_network_bandwidth_for_user])
                user_process_list.user_throttler = std::make_shared<Throttler>(
                    settings[Setting::max_network_bandwidth_for_user],
                    total_network_throttler,
                    ProfileEvents::UserThrottlerBytes,
                    ProfileEvents::UserThrottlerSleepMicroseconds);
            else if (settings[Setting::max_network_bandwidth_for_all_users])
                user_process_list.user_throttler = total_network_throttler;
        }
    }

    return res;
}


ProcessListEntry::~ProcessListEntry()
{
    /// The teardown allocates, and an exception must not leave a destructor.
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);

    if (registered_in_cancellation_checker)
    {
        /// We need to block the overcommit tracker here to avoid lock inversion because OvercommitTracker takes a lock on the ProcessList::mutex.
        /// When task is added, we lock the ProcessList::mutex, and then the CancellationChecker mutex.
        OvercommitTrackerBlockerInThread blocker;
        CancellationChecker::getInstance().appendDoneTasks(*it);
    }

    LockAndOverCommitTrackerBlocker<std::unique_lock, ProcessList::Mutex> lock(parent.getMutex());

    const String user = (*it)->getClientInfo().current_user;
    const String query_id = (*it)->getClientInfo().current_query_id;
    const IAST::QueryKind query_kind = (*it)->query_kind;
    const bool is_internal = (*it)->isInternal();

    const QueryStatusPtr process_list_element_ptr = *it;

    auto user_process_list_it = parent.user_to_queries.find(user);
    if (user_process_list_it == parent.user_to_queries.end())
    {
        LOG_ERROR(getLogger("ProcessList"), "Cannot find user in ProcessList");
        std::terminate();
    }

    ProcessListForUser & user_process_list = user_process_list_it->second;

    bool found = false;
    bool user_pending_teardown_removed = false;

    if (auto running_query = user_process_list.queries.find(query_id); running_query != user_process_list.queries.end())
    {
        if (running_query->second == process_list_element_ptr)
        {
            user_process_list.queries.erase(running_query->first);
            if (!is_internal)
            {
                --user_process_list.non_internal_queries;
            }
            /// Remove the per-user pending teardown together with the live count it stands for: the wait for
            /// the cancellation below releases `mutex`, and a teardown that can no longer decrease the live
            /// count must not keep the per-user limit waiters waiting for it.
            if (process_list_element_ptr->admission_slot_released_early)
            {
                ProcessList::decreaseUserAdmissionPendingTeardowns(user_process_list);
                user_pending_teardown_removed = true;
            }
            found = true;
        }
    }

    /// Wait for the query if it is in the cancellation right now.
    parent.cancelled_cv.wait(lock.getUnderlyingLock(), [&]() { return process_list_element_ptr->is_cancelling == false; });

    if (auto query_user = parent.queries_to_user.find(query_id); query_user != parent.queries_to_user.end())
        parent.queries_to_user.erase(query_user);

    /// This removes the memory_tracker of one request.
    parent.processes.erase(it);

    if (!is_internal)
    {
        --parent.non_internal_processes;
        parent.decreaseQueryKindAmount(query_kind);
    }

    if (!found)
    {
        LOG_ERROR(getLogger("ProcessList"), "Cannot find query by query_id and pointer to ProcessListElement in ProcessListForUser");
        std::terminate();
    }

    /// Release admission slot (if still held) via the FIFO mechanism.
    if (process_list_element_ptr->holds_admission_slot)
    {
        process_list_element_ptr->holds_admission_slot = false;
        parent.releaseAdmissionSlotLocked(lock.getUnderlyingLock());
    }

    /// The early-released slot's teardown is complete: the counters decremented above no longer
    /// include this query, so the secondary-limit waiters in `insert` may stop waiting for it. The
    /// user entry in `user_to_queries` still exists here (it is not erased by this destructor), so the
    /// per-user counter is decremented through it.
    if (process_list_element_ptr->admission_slot_released_early)
    {
        parent.decreaseAdmissionPendingTeardowns(query_kind);
        /// The slot may have been released early while `mutex` was released above.
        if (!user_pending_teardown_removed)
            ProcessList::decreaseUserAdmissionPendingTeardowns(user_process_list);
    }

    /// Broadcast to `replace_running_query` waiters (they use `query_finished`).
    parent.query_finished.notify_all();

    /// The `user_to_queries` entry is intentionally kept (do not erase it here): `getUserInfo`
    /// reads entries lock-free via raw pointers and relies on them never being erased. Its trackers are reset
    /// when the user's next query arrives, see `ProcessList::insert`.
}


QueryStatus::QueryStatus(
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
    bool is_internal_)
    : WithContext(context_)
    , query(query_)
    , normalized_query_hash(normalized_query_hash_)
    , client_info(client_info_)
    , user_id(user_id_)
    , query_slot(std::move(query_slot_))
    , memory_reservation(std::move(memory_reservation_))
    , holds_admission_slot(holds_admission_slot_)
    , thread_group(std::move(thread_group_))
    , total_watch(CLOCK_MONOTONIC, watch_start_nanoseconds, true)
    , execution_watch(CLOCK_MONOTONIC)
    , priority_handle(std::move(priority_handle_))
    , global_overcommit_tracker(context_->getGlobalOvercommitTracker())
    , query_kind(query_kind_)
    , num_queries_increment(CurrentMetrics::Query)
    , is_internal(is_internal_)
    , is_ddl_or_on_cluster_internal(context_->isDDLOrOnClusterInternal())
{
    if (!is_internal)
        num_non_internal_queries_increment.emplace(CurrentMetrics::QueryNonInternal);

    /// We have to pass `query_settings_` to this constructor because we can't use `context_->getSettings().max_execution_time` here:
    /// a QueryStatus is created with `ProcessList::mutex` locked (see ProcessList::insert) and calling `context_->getSettings()`
    /// would lock the context's lock too, whereas holding two those locks simultaneously is not good.
    limits.max_execution_time = query_settings_[Setting::max_execution_time];
    overflow_mode = query_settings_[Setting::timeout_overflow_mode];
}

void QueryStatus::releaseWorkloadResources()
{
    releaseMemoryReservation();
    releaseQuerySlot();
}

void QueryStatus::releaseQuerySlot()
{
    query_slot.reset();
}

void QueryStatus::releaseMemoryReservation()
{
    MemoryReservationPtr delete_memory_reservation;
    {
        std::lock_guard lock(memory_reservation_mutex);
        delete_memory_reservation = std::move(memory_reservation);
    }
}

QueryStatus::~QueryStatus()
{
#if !defined(NDEBUG)
    /// Check that all executors were invalidated.
    for (const auto & [_, e] : executors)
        chassert(!e->executor);
#endif

    if (auto * memory_tracker = getMemoryTracker())
    {
        if (user_process_list)
            user_process_list->user_overcommit_tracker.onQueryStop(memory_tracker);
        if (global_overcommit_tracker)
            global_overcommit_tracker->onQueryStop(memory_tracker);
    }
}

void QueryStatus::ExecutorHolder::cancel()
{
    std::lock_guard lock(mutex);
    if (executor)
        executor->cancel(IProcessor::CancelReason::CancelledByUser);
}

void QueryStatus::ExecutorHolder::remove()
{
    std::lock_guard lock(mutex);
    executor = nullptr;
}

CancellationCode QueryStatus::cancelQuery(CancelReason reason, const std::exception_ptr & exception)
{
    {
        std::lock_guard<std::mutex> lock(cancel_mutex);

        if (is_killed)
            return CancellationCode::CancelSent;

        LOG_TRACE(getLogger("ProcessList"), "Cancelling the query (reason: {})", reason);

        is_killed = true;
        cancel_reason = reason;
        /// Only ever read (copied) after this, so it must not alias an object a caller still decorates.
        cancellation_exception = exception ? copyMutableException(exception) : nullptr;
    }

    std::vector<ExecutorHolderPtr> executors_snapshot;

    {
        /// Create a snapshot of executors under a mutex.
        std::lock_guard lock(executors_mutex);
        executors_snapshot.reserve(executors.size());
        for (const auto & [_, e] : executors)
            executors_snapshot.push_back(e);
    }

    /// We should call cancel() for each executor with unlocked executors_mutex, because
    /// cancel() can try to lock some internal mutex that is already locked by query executing
    /// thread, and query executing thread can call removePipelineExecutor and lock executors_mutex,
    /// which will lead to deadlock.
    /// Note that the size and the content of executors cannot be changed while
    /// executors_mutex is unlocked, because:
    /// 1) We don't allow adding new executors while cancelling query in addPipelineExecutor
    /// 2) We don't actually remove executor holder from executors in removePipelineExecutor,
    /// just mark that executor is invalid.
    /// So, it's ok to use a snapshot created above under a mutex, it won't be any differ from actual executors.
    for (const auto & e : executors_snapshot)
        e->cancel();

    return CancellationCode::CancelSent;
}

void QueryStatus::throwProperExceptionIfNeeded(const UInt64 & max_execution_time_us, const UInt64 & elapsed_ns)
{
    {
        std::lock_guard<std::mutex> lock(cancel_mutex);
        if (is_killed)
        {
            String additional_error_part;
            if (elapsed_ns)
                additional_error_part = fmt::format("elapsed {:.3f} ms, ", static_cast<double>(elapsed_ns) / 1000000ULL);

            if (cancel_reason == CancelReason::TIMEOUT)
                throw Exception(
                    ErrorCodes::TIMEOUT_EXCEEDED,
                    "Timeout exceeded: {}maximum: {:.3f} ms",
                    additional_error_part,
                    static_cast<double>(max_execution_time_us) / 1000);
            throwQueryWasCancelled();
        }
    }
}

void QueryStatus::addPipelineExecutor(IExecutor * e)
{
    /// In case of asynchronous distributed queries it is possible to call
    /// addPipelineExecutor() from the cancelQuery() context, and this will
    /// lead to deadlock.
    UInt64 max_exec_time = getContext()->getSettingsRef()[Setting::max_execution_time].totalMicroseconds();
    throwProperExceptionIfNeeded(max_exec_time, 0);

    std::lock_guard lock(executors_mutex);
    chassert(!executors.contains(e));
    executors[e] = std::make_shared<ExecutorHolder>(e);
}

void QueryStatus::removePipelineExecutor(IExecutor * e)
{
    ExecutorHolderPtr executor_holder;

    {
        std::lock_guard lock(executors_mutex);
        chassert(executors.contains(e));
        executor_holder = executors[e];
        executors.erase(e);
    }

    /// Invalidate executor pointer inside holder.
    /// We should do it with released executors_mutex to avoid possible lock order inversion.
    executor_holder->remove();
}

bool QueryStatus::checkTimeLimit()
{
    return checkTimeLimit(overflow_mode);
}

bool QueryStatus::checkTimeLimit(OverflowMode mode)
{
    auto elapsed_ns = execution_watch.elapsed();
    throwProperExceptionIfNeeded(limits.max_execution_time.totalMicroseconds(), elapsed_ns);

    return limits.checkTimeLimit(elapsed_ns, mode);
}

void QueryStatus::throwQueryWasCancelled() const
{
    /// A private copy per caller: `catch (Exception &)` handlers up the stack decorate what they catch.
    if (cancellation_exception)
        std::rethrow_exception(copyMutableException(cancellation_exception));
    else
        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled");
}

void QueryStatus::throwIfKilled()
{
    if (!is_killed.load())
        return;
    throwProperExceptionIfNeeded(limits.max_execution_time.totalMicroseconds(), 0);
}

CancelReason QueryStatus::getCancelReason() const
{
    std::lock_guard<std::mutex> lock(cancel_mutex);
    return cancel_reason;
}

bool QueryStatus::checkTimeLimitSoft()
{
    if (is_killed.load())
        return false;

    return limits.checkTimeLimit(execution_watch.elapsedNanoseconds(), OverflowMode::BREAK);
}

void QueryStatus::setUserProcessList(ProcessListForUser * user_process_list_)
{
    user_process_list = user_process_list_;
}


void QueryStatus::setProcessListEntry(std::weak_ptr<ProcessListEntry> process_list_entry_)
{
    /// Synchronization is not required here because this function is only called from ProcessList::insert()
    /// when `ProcessList::mutex` is locked.
    if (!process_list_entry.expired() && !process_list_entry_.expired())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Two entries in the process list cannot both use the same query status");
    process_list_entry = process_list_entry_;
}


std::shared_ptr<ProcessListEntry> QueryStatus::getProcessListEntry() const
{
    return process_list_entry.lock();
}


ThrottlerPtr QueryStatus::getUserNetworkThrottler()
{
    if (!user_process_list)
        return {};
    return user_process_list->user_throttler;
}

MemoryTracker * QueryStatus::getMemoryTracker() const
{
    if (!thread_group)
        return nullptr;
    return &thread_group->memory_tracker;
}

QueryStatusPtr ProcessList::tryGetProcessListElement(const String & current_query_id, const String & current_user)
{
    auto user_it = user_to_queries.find(current_user);
    if (user_it != user_to_queries.end())
    {
        const auto & user_queries = user_it->second.queries;
        auto query_it = user_queries.find(current_query_id);

        if (query_it != user_queries.end())
            return query_it->second;
    }

    return {};
}


std::optional<ProcessList::OwnQuery> ProcessList::tryGetOwnRunningQuery(const String & current_query_id, const UUID & user_id)
{
    LockAndBlocker lock(mutex);

    /// Not through `queries_to_user`: an entry there is erased by key alone, so it can be gone while a
    /// query that took the id over still runs. In `processes` an entry leaves only through its own
    /// iterator, and a query taking an id over is appended after the one it replaces, hence newest first.
    for (auto it = processes.rbegin(); it != processes.rend(); ++it)
    {
        const auto & elem = *it;
        if (elem->user_id != user_id || elem->getClientInfo().current_query_id != current_query_id)
            continue;

        /// `query` is set by the constructor and never mutated afterwards, so plain reads are safe.
        return OwnQuery{elem->getClientInfo().current_user, elem->query};
    }

    return {};
}


CancellationCode ProcessList::sendCancelToQueryImpl(
    const String & current_query_id, const String & current_user, const std::optional<UUID> & expected_user_id)
{
    QueryStatusPtr elem;

    /// Cancelling the query should be done without the lock.
    ///
    /// Since it may be not that trivial, for example in case of distributed
    /// queries it tries to cancel the query gracefully on shards and this can
    /// take a while, so acquiring a lock during this time will lead to wait
    /// all new queries for this cancellation.
    ///
    /// Another problem is that it can lead to a deadlock, because of
    /// OvercommitTracker.
    ///
    /// So here we first set is_cancelling, and later reset it.
    /// The ProcessListEntry cannot be destroy if is_cancelling is true.
    {
        LockAndBlocker lock(mutex);

        /// The query may still be waiting for admission, before it is registered in `processes`. Cancel such
        /// waiters even when a running query with this id is found: a `replace_running_query` replacement
        /// waits under the id of the query it replaces, and would otherwise start once that query is gone.
        const size_t cancelled_waiters = cancelAdmissionWaitersLocked([&](const AdmissionWaiter & waiter)
        {
            return waiter.query_id == current_query_id && waiter.user == current_user
                && (!expected_user_id || waiter.user_id == *expected_user_id);
        });

        elem = tryGetProcessListElement(current_query_id, current_user);
        if (elem && expected_user_id && elem->user_id != *expected_user_id)
            elem = nullptr;
        if (!elem)
            return cancelled_waiters ? CancellationCode::CancelSent : CancellationCode::NotFound;
        elem->is_cancelling = true;
    }

    SCOPE_EXIT({
        DENY_ALLOCATIONS_IN_SCOPE;

        Lock lock(mutex);
        elem->is_cancelling = false;
        cancelled_cv.notify_all();
    });

    return elem->cancelQuery(CancelReason::CANCELLED_BY_USER);
}


CancellationCode ProcessList::sendCancelToQuery(const String & current_query_id, const String & current_user)
{
    return sendCancelToQueryImpl(current_query_id, current_user, {});
}


CancellationCode ProcessList::sendCancelToQuery(
    const String & current_query_id, const String & current_user, const UUID & expected_user_id)
{
    return sendCancelToQueryImpl(current_query_id, current_user, expected_user_id);
}


CancellationCode ProcessList::sendCancelToQuery(QueryStatusPtr elem)
{
    /// Cancelling the query should be done without the lock.
    /// So here we first set is_cancelling, and later reset it.
    /// The ProcessListEntry cannot be destroy if is_cancelling is true.
    {
        LockAndBlocker lock(mutex);
        elem->is_cancelling = true;
    }

    SCOPE_EXIT({
        DENY_ALLOCATIONS_IN_SCOPE;

        Lock lock(mutex);
        elem->is_cancelling = false;
        cancelled_cv.notify_all();
    });

    return elem->cancelQuery(CancelReason::CANCELLED_BY_USER);
}


void ProcessList::registerPostgreSQLCancellationKey(Int32 connection_id, UInt32 secret_key, const String & query_id)
{
    LockAndBlocker lock(mutex);
    postgresql_cancellation_keys[{connection_id, secret_key}] = query_id;
}


void ProcessList::unregisterPostgreSQLCancellationKey(Int32 connection_id, UInt32 secret_key)
{
    LockAndBlocker lock(mutex);
    postgresql_cancellation_keys.erase({connection_id, secret_key});
}


CancellationCode ProcessList::sendCancelToPostgreSQLQuery(Int32 process_id, UInt32 secret_key)
{
    QueryStatusPtr elem;

    {
        LockAndBlocker lock(mutex);

        /// The request is unauthenticated, so a wrong secret must be indistinguishable from an
        /// unknown connection.
        auto cancellation_key = postgresql_cancellation_keys.find({process_id, secret_key});
        if (cancellation_key == postgresql_cancellation_keys.end())
            return CancellationCode::NotFound;

        const String & current_query_id = cancellation_key->second;

        /// The query may still be waiting for admission, before it is registered in `queries_to_user`. Cancel
        /// such waiters even when a running query with this id is found, because a `replace_running_query`
        /// replacement waits under the id of the query it replaces (see `sendCancelToQueryImpl`).
        const size_t cancelled_waiters = cancelAdmissionWaitersLocked([&](const AdmissionWaiter & waiter)
        {
            return waiter.query_id == current_query_id && waiter.interface == ClientInfo::Interface::POSTGRESQL;
        });

        /// Other interfaces can forge this query-id shape, so only cancel PostgreSQL queries.
        if (auto query_user = queries_to_user.find(current_query_id); query_user != queries_to_user.end())
            elem = tryGetProcessListElement(current_query_id, query_user->second);
        if (elem && elem->getClientInfo().interface != ClientInfo::Interface::POSTGRESQL)
            elem = nullptr;
        if (!elem)
            return cancelled_waiters ? CancellationCode::CancelSent : CancellationCode::NotFound;

        /// Keep the verified entry by pointer to prevent query-id reuse races.
        elem->is_cancelling = true;
    }

    SCOPE_EXIT({
        DENY_ALLOCATIONS_IN_SCOPE;

        Lock lock(mutex);
        elem->is_cancelling = false;
        cancelled_cv.notify_all();
    });

    return elem->cancelQuery(CancelReason::CANCELLED_BY_USER);
}


void ProcessList::killAllQueries(bool except_ddl_backups_and_restores)
{
    std::vector<QueryStatusPtr> processes_to_cancel;

    {
        LockAndBlocker lock(mutex);
        processes_to_cancel.reserve(processes.size());
        for (auto & process : processes)
        {
            if (except_ddl_backups_and_restores
                && (process->query_kind == IAST::QueryKind::Backup || process->query_kind == IAST::QueryKind::Restore)
                && process->is_ddl_or_on_cluster_internal)
                continue;

            processes_to_cancel.push_back(process);
        }

        /// Also cancel the queries that are being admitted, under the same lock: otherwise a queued query would
        /// receive the slot released by a cancelled one, register after this snapshot and run (e.g. during shutdown).
        cancelAdmissionWaitersLocked([&](const AdmissionWaiter & waiter)
        {
            return !(except_ddl_backups_and_restores && waiter.is_ddl_backup_or_restore);
        });
    }

    /// Mark, cancel and unmark the queries one at a time, as `killQuery` does, instead of marking all of them first.
    /// Cancelling a query can wait for other queries of the list to finish: e.g. a distributed query plan joins
    /// the threads of its local tasks, each of which has its own process list entry. The destructor of an entry
    /// waits while the entry is marked, so with all of them marked the cancellation never finished.
    for (auto & process : processes_to_cancel)
    {
        {
            LockAndBlocker lock(mutex);
            /// The query could have finished since the list was taken, and then there is nothing to cancel.
            if (std::find(processes.begin(), processes.end(), process) == processes.end())
                continue;
            process->is_cancelling = true;
        }

        SCOPE_EXIT({
            DENY_ALLOCATIONS_IN_SCOPE;

            Lock lock(mutex);
            process->is_cancelling = false;
            cancelled_cv.notify_all();
        });

        process->cancelQuery(CancelReason::CANCELLED_BY_USER);
    }
}

bool QueryStatus::updateProgressIn(const Progress & value)
{
    CurrentThread::updateProgressIn(value);
    progress_in.incrementPiecewiseAtomically(value);

    if (priority_handle)
        priority_handle->waitIfNeed();

    return !is_killed.load(std::memory_order_relaxed);
}

bool QueryStatus::updateProgressOut(const Progress & value)
{
    CurrentThread::updateProgressOut(value);
    progress_out.incrementPiecewiseAtomically(value);

    return !is_killed.load(std::memory_order_relaxed);
}


void QueryStatus::addRemoteProfileEvents(const Block & block, bool from_insert)
{
    const auto & types = typeid_cast<const ColumnInt8 &>(*block.getByName("type").column).getData();
    const auto & names = typeid_cast<const ColumnString &>(*block.getByName("name").column);
    const auto & values = typeid_cast<const ColumnInt64 &>(*block.getByName("value").column).getData();

    std::lock_guard lock(remote_profile_events_mutex);
    for (size_t row = 0; row < block.rows(); ++row)
    {
        /// The packet of a remote server carries the increments of its own query and, verbatim, those
        /// it has received from the servers it has in turn sent parts of the query to, so the sum of
        /// all increments is what the whole subtree of the query has produced.
        if (types[row] != ProfileEvents::Type::INCREMENT || values[row] <= 0)
            continue;

        auto event = ProfileEvents::tryGetByName(names.getDataAt(row));
        if (!event)
            continue;

        /// For a distributed `SELECT`, these two are already incremented locally from the progress the
        /// remote servers report (see `ReadProgressCallback`), so taking them from here as well would count
        /// them twice. A distributed `INSERT` ignores the progress of the remote servers (see `RemoteInserter`),
        /// so what they read for it (e.g. a materialized view joining a table) is taken from here. A server in
        /// the middle does not forward these two for its own remote `SELECT`s, which it counts itself
        /// (see `RemoteQueryExecutor::processProfileEventsPacket`), so they are not counted twice either.
        /// The rows and bytes inserted by the remote side of a distributed `INSERT` are already deduplicated
        /// against what this server has sent by `RemoteInserter`.
        if (!from_insert && (*event == ProfileEvents::SelectedRows || *event == ProfileEvents::SelectedBytes))
            continue;

        if (!remote_profile_events)
            remote_profile_events = std::make_unique<ProfileEvents::Counters>(VariableContext::Process, /* parent = */ nullptr);
        ProfileEvents::Count headroom = std::numeric_limits<ProfileEvents::Count>::max() - (*remote_profile_events)[*event];
        remote_profile_events->incrementNoTrace(*event, std::min(static_cast<ProfileEvents::Count>(values[row]), headroom));
    }
}


static UInt64 addUpToMax(std::atomic<UInt64> & total, UInt64 value)
{
    UInt64 old_total = total.load(std::memory_order_relaxed);
    UInt64 added = 0;
    do
    {
        added = std::min(value, std::numeric_limits<UInt64>::max() - old_total);
    }
    while (!total.compare_exchange_weak(old_total, old_total + added, std::memory_order_relaxed));
    return added;
}


std::pair<UInt64, UInt64> QueryStatus::addSelected(UInt64 rows, UInt64 bytes)
{
    return {addUpToMax(selected_rows, rows), addUpToMax(selected_bytes, bytes)};
}


std::optional<ProfileEvents::Counters::Snapshot> QueryStatus::getRemoteProfileEvents() const
{
    std::lock_guard lock(remote_profile_events_mutex);
    if (!remote_profile_events)
        return {};
    return remote_profile_events->getPartiallyAtomicSnapshot();
}


void QueryStatus::addExcludedProfileEvents(const ProfileEvents::Counters::Snapshot & snapshot)
{
    std::lock_guard lock(excluded_profile_events_mutex);
    for (auto event = ProfileEvents::Event(0); event < ProfileEvents::end(); ++event)
    {
        if (const auto value = snapshot[event])
        {
            if (!excluded_profile_events)
                excluded_profile_events = std::make_unique<ProfileEvents::Counters>(VariableContext::Process, /* parent = */ nullptr);
            excluded_profile_events->incrementNoTrace(event, value);
        }
    }
}


std::optional<ProfileEvents::Counters::Snapshot> QueryStatus::getExcludedProfileEvents() const
{
    std::lock_guard lock(excluded_profile_events_mutex);
    if (!excluded_profile_events)
        return {};
    return excluded_profile_events->getPartiallyAtomicSnapshot();
}


QueryStatusInfo QueryStatus::getInfo(bool get_thread_list, bool get_profile_events, bool get_settings) const
{
    QueryStatusInfo res{};

    res.query             = query;
    res.normalized_query_hash = normalized_query_hash;
    res.query_kind        = query_kind;
    res.client_info       = client_info;
    res.elapsed_microseconds = total_watch.elapsedMicroseconds();
    res.is_cancelled      = is_killed.load(std::memory_order_relaxed);
    res.is_all_data_sent  = is_all_data_sent.load(std::memory_order_relaxed);
    /// The flag inherited from the initiator comes from the wire, so it is only reported and never gates limits.
    res.is_internal       = is_internal || client_info.is_internal;
    res.read_rows         = progress_in.read_rows;
    res.read_bytes        = progress_in.read_bytes;
    res.total_rows        = progress_in.total_rows_to_read;
    res.total_bytes       = progress_in.total_bytes_to_read;

    res.written_rows      = progress_out.written_rows;
    res.written_bytes     = progress_out.written_bytes;

    if (thread_group)
    {
        res.memory_usage = thread_group->memory_tracker.get();
        res.peak_memory_usage = thread_group->memory_tracker.getPeak();

        if (get_thread_list)
        {
            res.thread_ids = thread_group->getInvolvedThreadIds();
            res.peak_threads_usage = thread_group->getPeakThreadsUsage();
        }
        if (get_profile_events)
            res.profile_counters = std::make_shared<ProfileEvents::Counters::Snapshot>(thread_group->performance_counters.getPartiallyAtomicSnapshot());
    }
    {
        std::lock_guard lock(memory_reservation_mutex);
        if (auto * reservation = memory_reservation.get())
            res.spillable_memory_bytes = reservation->getTotalReclaimable();
    }

    if (get_settings)
    {
        if (auto ctx = context.lock())
        {
            res.query_settings = std::make_shared<Settings>(ctx->getSettingsCopy());
            res.current_database = ctx->getCurrentDatabase();
        }
    }

    return res;
}


ProcessList::Info ProcessList::getInfo(bool get_thread_list, bool get_profile_events, bool get_settings) const
{
    /// We have to copy `processes` first because `process->getInfo()` below can access the context to get the query settings,
    /// and it's better not to keep the process list's lock while doing that.
    std::vector<QueryStatusPtr> processes_copy;

    {
        LockAndBlocker lock(mutex);
        processes_copy.assign(processes.begin(), processes.end());
    }

    Info per_query_infos;
    per_query_infos.reserve(processes_copy.size());
    for (const auto & process : processes_copy)
        per_query_infos.emplace_back(process->getInfo(get_thread_list, get_profile_events, get_settings));

    return per_query_infos;
}

QueryStatusPtr ProcessList::getProcessListElement(const String & query_id) const
{
    LockAndBlocker lock(mutex);
    for (const auto & process : processes)
    {
        if (process->client_info.current_query_id == query_id)
            return process;
    }

    return nullptr;
}

QueryStatusInfoPtr ProcessList::getQueryInfo(const String & query_id, bool get_thread_list, bool get_profile_events, bool get_settings) const
{
    auto process = getProcessListElement(query_id);
    if (process)
        return std::make_shared<QueryStatusInfo>(process->getInfo(get_thread_list, get_profile_events, get_settings));

    return nullptr;
}

ProcessListForUser::ProcessListForUser(ProcessList * global_process_list)
    : ProcessListForUser(nullptr, global_process_list)
{}

ProcessListForUser::ProcessListForUser(ContextPtr global_context, ProcessList * global_process_list)
    : user_overcommit_tracker(global_process_list, this)
{
    user_memory_tracker.setOvercommitTracker(&user_overcommit_tracker);

    if (global_context)
    {
        const auto & settings = global_context->getSettingsRef();
        TemporaryDataOnDiskSettings temporary_data_on_disk_settings
        {
            .max_size_on_disk = settings[Setting::max_temporary_data_on_disk_size_for_user],
            .compression_codec = settings[Setting::temporary_files_codec],
            .buffer_size = settings[Setting::temporary_files_buffer_size],
            .metrics = {}, /// Metrics are set by child scopes
        };

        if (auto shared_temp_data = global_context->getSharedTempDataOnDisk())
            user_temp_data_on_disk = std::make_shared<TemporaryDataOnDiskScope>(std::move(shared_temp_data),
                std::move(temporary_data_on_disk_settings));
    }
}


ProcessListForUserInfo ProcessListForUser::getInfo(bool get_profile_events) const
{
    ProcessListForUserInfo res;

    res.memory_usage = user_memory_tracker.get();
    res.peak_memory_usage = user_memory_tracker.getPeak();

    if (get_profile_events)
        res.profile_counters = std::make_shared<ProfileEvents::Counters::Snapshot>(user_performance_counters.getPartiallyAtomicSnapshot());

    return res;
}


ProcessList::UserInfo ProcessList::getUserInfo(bool get_profile_events) const
{
    /// Snapshot each user outside the lock (with sharded `User` counters `getInfo(true)` is
    /// O(num_events * cpus)). Safe: `user_to_queries` entries are never erased (see the comment in
    /// `ProcessListEntry`'s destructor) and `unordered_map` keeps element pointers valid across
    /// inserts, so they outlive the lock; `getInfo` reads only atomics.
    std::vector<std::pair<String, const ProcessListForUser *>> users;
    {
        LockAndBlocker lock(mutex);
        users.reserve(user_to_queries.size());
        for (const auto & [user, user_queries] : user_to_queries)
            users.emplace_back(user, &user_queries);
    }

    UserInfo per_user_infos;
    per_user_infos.reserve(users.size());
    for (const auto & [user, user_queries] : users)
        per_user_infos.emplace(user, user_queries->getInfo(get_profile_events));

    return per_user_infos;
}

void ProcessList::increaseQueryKindAmount(const IAST::QueryKind & query_kind)
{
    auto found = query_kind_amounts.find(query_kind);
    if (found == query_kind_amounts.end())
        query_kind_amounts[query_kind] = 1;
    else
        found->second += 1;

    /// Keep `query_kind_pending_teardowns` in lockstep with `query_kind_amounts`: both maps are only ever
    /// grown together and neither erases keys, so they share one key set. On the registration path in
    /// `insert` both keys are pre-seeded before the query is counted, so this `try_emplace` does not
    /// allocate there; it stays as the canonical lockstep grow-point and guarantees the key exists by the
    /// time the query releases its admission slot. That lets `increaseAdmissionPendingTeardowns` be
    /// allocation-free, which is required because it runs from cleanup/destructor paths (`BlockIO::~BlockIO`),
    /// where a throw would call `std::terminate`.
    query_kind_pending_teardowns.try_emplace(query_kind, 0);
}

void ProcessList::decreaseQueryKindAmount(const IAST::QueryKind & query_kind)
{
    auto found = query_kind_amounts.find(query_kind);
    /// TODO: we could just rebuild the map, as we have saved all query_kind.
    if (found == query_kind_amounts.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong query kind amount: decrease before increase on '{}'", query_kind);
    if (found->second == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong query kind amount: decrease to negative on '{}', {}", query_kind, found->second);
    found->second -= 1;
}

ProcessList::QueryAmount ProcessList::getQueryKindAmount(const IAST::QueryKind & query_kind) const
{
    auto found = query_kind_amounts.find(query_kind);
    if (found == query_kind_amounts.end())
        return 0;
    return found->second;
}

void ProcessList::increaseAdmissionPendingTeardowns(const IAST::QueryKind & query_kind, const String & user)
{
    /// Must be allocation-free / non-throwing: it runs from the early-release path
    /// (`QueryStatus::releaseAdmissionSlot`), which is reachable from `BlockIO::~BlockIO`, where a throw
    /// would call `std::terminate`. The per-kind key is pre-created in `increaseQueryKindAmount` when the
    /// query is first counted (an admission slot is only ever held by a non-internal query, and such a
    /// query is always counted there), so the lookup below always finds it and never inserts; everything
    /// else here is a plain integer increment.
    auto kind_found = query_kind_pending_teardowns.find(query_kind);
    chassert(kind_found != query_kind_pending_teardowns.end());
    ++kind_found->second;
    ++admission_pending_teardowns;
    if (auto found = user_to_queries.find(user); found != user_to_queries.end())
        ++found->second.admission_pending_teardowns;
}

void ProcessList::decreaseAdmissionPendingTeardowns(const IAST::QueryKind & query_kind)
{
    chassert(admission_pending_teardowns > 0);
    --admission_pending_teardowns;

    auto kind_found = query_kind_pending_teardowns.find(query_kind);
    chassert(kind_found != query_kind_pending_teardowns.end() && kind_found->second > 0);
    --kind_found->second;
}

void ProcessList::decreaseUserAdmissionPendingTeardowns(ProcessListForUser & user_process_list)
{
    chassert(user_process_list.admission_pending_teardowns > 0);
    --user_process_list.admission_pending_teardowns;
}

/// --- Admission control helpers ---

size_t ProcessList::cancelAdmissionWaitersLocked(const std::function<bool(const AdmissionWaiter &)> & predicate)
{
    size_t cancelled = 0;
    for (AdmissionWaiter * waiter : admission_waiters)
    {
        if (!predicate(*waiter))
            continue;
        waiter->cancelled = true;
        waiter->cv.notify_one();
        ++cancelled;
    }

    /// The waits at the concurrency limits in `insert` sleep on `query_finished`.
    if (cancelled)
        query_finished.notify_all();

    return cancelled;
}

size_t ProcessList::cancelAdmissionOfMySQLConnection(UInt64 connection_id, const String & current_user, bool may_kill_other_users)
{
    const String query_id_prefix = fmt::format("mysql:{}:", connection_id);

    LockAndBlocker lock(mutex);
    return cancelAdmissionWaitersLocked([&](const AdmissionWaiter & waiter)
    {
        return waiter.interface == ClientInfo::Interface::MYSQL && waiter.query_id.starts_with(query_id_prefix)
            && (may_kill_other_users || waiter.user == current_user);
    });
}

void ProcessList::releaseAdmissionSlotLocked(Lock & /* acquired_lock */)
{
    chassert(admission_running > 0);

    /// Respect runtime decreases of `max_concurrent_queries`: when we are over
    /// the current limit, decrement instead of transferring so the new (smaller)
    /// limit takes effect. The next release that brings `admission_running` back
    /// to `max_size` will hand the slot to the front waiter.
    if (admission_queue.empty() || admission_running > max_size)
    {
        --admission_running;
        return;
    }

    /// Transfer the slot to the front waiter (FIFO).
    AdmissionWaiter * front = admission_queue.front();
    admission_queue.pop_front();
    front->granted = true;
    front->cv.notify_one();
}

void ProcessList::setMaxSize(size_t max_size_)
{
    Lock lock(mutex);

    max_size = max_size_;

    /// Drain queued waiters that the new limit now admits. Without this,
    /// raising `max_concurrent_queries` (or setting it to 0/unlimited) would
    /// leave existing waiters blocked until their `queue_max_wait_ms` timeout,
    /// because finishing queries decrement `admission_running` instead of
    /// transferring slots (see `releaseAdmissionSlotLocked`) and new queries
    /// bypass admission entirely when `max_size == 0`.
    while (!admission_queue.empty() && (max_size == 0 || admission_running < max_size))
    {
        AdmissionWaiter * front = admission_queue.front();
        admission_queue.pop_front();
        ++admission_running;
        front->granted = true;
        front->cv.notify_one();
    }
}

void QueryStatus::releaseAdmissionSlot()
{
    if (!holds_admission_slot || admission_slot_pinned)
        return;

    /// We need ProcessList::mutex because all admission fields are guarded by it.
    auto entry = getProcessListEntry();
    if (!entry)
        return;

    ProcessList & process_list = entry->getProcessList();
    {
        LockAndOverCommitTrackerBlocker<std::unique_lock, ProcessList::Mutex> locker(process_list.getMutex());
        auto & lock = locker.getUnderlyingLock();

        if (!holds_admission_slot || admission_slot_pinned)
            return; /// Double-check under lock.

        /// This whole sequence is allocation-free and cannot throw: `increaseAdmissionPendingTeardowns`
        /// only touches counters whose storage is pre-created at query registration (see its comment), and
        /// `releaseAdmissionSlotLocked` only manipulates `admission_running` and the waiter deque. That
        /// matters because `releaseAdmissionSlot` runs from cleanup/destructor paths (`BlockIO::~BlockIO`,
        /// `BlockIO::reset`), where a throw would call `std::terminate`, or would abort `BlockIO::onFinish`
        /// before the pipeline is finalized and the memory reservation is released.
        process_list.increaseAdmissionPendingTeardowns(query_kind, client_info.current_user);
        holds_admission_slot = false;
        admission_slot_released_early = true;
        process_list.releaseAdmissionSlotLocked(lock);
    }
}

void ProcessList::increaseWaitingQueryAmount()
{
    const UInt64 limit = max_waiting_queries_amount.load();
    UInt64 value = waiting_queries_amount.load();
    while (true)
    {
        if (limit && value >= limit)
            throw Exception(ErrorCodes::TOO_MANY_SIMULTANEOUS_QUERIES,
                            "Too many simultaneous waiting queries. Maximum: {}, waiting: {}",
                            limit, value);
        if (waiting_queries_amount.compare_exchange_weak(value, value + 1))
            break;
    }

    /// WARNING: do not throw below this point, or the matching `decreaseWaitingQueryAmount` is never called.

    CurrentMetrics::add(CurrentMetrics::WaitingQuery);
}

void ProcessList::decreaseWaitingQueryAmount()
{
    UInt64 value = waiting_queries_amount.load();
    while (true)
    {
        if (value == 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong waiting query amount: decrease to negative");
        if (waiting_queries_amount.compare_exchange_weak(value, value - 1))
            break;
    }

    CurrentMetrics::sub(CurrentMetrics::WaitingQuery);
}

void ProcessList::incrementWaiters(const QueryStatusPtr & status)
{
    std::lock_guard lock(status->waiting_mutex);
    if (status->waiting_threads == 0)
        increaseWaitingQueryAmount();
    ++status->waiting_threads;
}

void ProcessList::decrementWaiters(const QueryStatusPtr & status)
{
    std::lock_guard lock(status->waiting_mutex);
    if (status->waiting_threads == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong waiting thread amount: decrease to negative");

    --status->waiting_threads;
    if (status->waiting_threads == 0)
        decreaseWaitingQueryAmount();
}

/// Process list and the query to account for, or nullptr when the waiter is not a counted query:
/// server or `clickhouse-local` startup, an AsyncLoader worker, or an internal query. A query's
/// process list element does not change, so one wait's increment and decrement always agree.
static ProcessList * getProcessListForWaitingQuery(QueryStatusPtr & status)
{
    auto query_context = CurrentThread::tryGetQueryContext();
    if (!query_context)
        return nullptr;
    status = query_context->getProcessListElementSafe();
    if (!status || status->isInternal())
        return nullptr;
    return &query_context->getGlobalContext()->getProcessList();
}

void onLoadJobWaitersIncrement(const LoadJobPtr &)
{
    QueryStatusPtr status;
    if (auto * process_list = getProcessListForWaitingQuery(status))
        process_list->incrementWaiters(status);
}

void onLoadJobWaitersDecrement(const LoadJobPtr &)
{
    QueryStatusPtr status;
    if (auto * process_list = getProcessListForWaitingQuery(status))
        process_list->decrementWaiters(status);
}

}
