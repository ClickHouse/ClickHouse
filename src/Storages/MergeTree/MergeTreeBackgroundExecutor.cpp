#include <Storages/MergeTree/MergeTreeBackgroundExecutor.h>
#include <Storages/MergeTree/BackgroundJobsAssignee.h>

#include <algorithm>
#include <chrono>
#include <optional>

#include <base/scope_guard.h>
#include <Common/ThreadPool.h>
#include <Common/setThreadName.h>
#include <Common/Exception.h>
#include <Common/noexcept_scope.h>
#include <Common/logger_useful.h>
#include <Common/LockGuardWithStopWatch.h>
#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/FailPoint.h>


namespace CurrentMetrics
{
    extern const Metric MergeTreeBackgroundExecutorThreads;
    extern const Metric MergeTreeBackgroundExecutorThreadsActive;
    extern const Metric MergeTreeBackgroundExecutorThreadsScheduled;
}

namespace DB
{

namespace FailPoints
{
    extern const char merge_tree_background_task_marked_for_deletion[];
    extern const char mt_background_executor_pretend_busy[];
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int NOT_IMPLEMENTED;
}

void RoundRobinRuntimeQueue::updatePolicy(std::string_view)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method updatePolicy() is not implemented");
}

void PriorityRuntimeQueue::updatePolicy(std::string_view)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method updatePolicy() is not implemented");
}

template <class Queue>
MergeTreeBackgroundExecutor<Queue>::MergeTreeBackgroundExecutor(
    ThreadName name_,
    size_t threads_count_,
    size_t max_tasks_count_,
    CurrentMetrics::Metric metric_,
    CurrentMetrics::Metric max_tasks_metric_,
    ProfileEvents::Event execute_profile_event_,
    ProfileEvents::Event cancel_profile_event_,
    ProfileEvents::Event reset_profile_event_,
    ProfileEvents::Event wait_profile_event_,
    std::string_view policy)
    : name(name_)
    , threads_count(threads_count_)
    , max_tasks_count(max_tasks_count_)
    , metric(metric_)
    , max_tasks_metric(max_tasks_metric_, max_tasks_count)
    , pool(std::make_unique<ThreadPool>(
          CurrentMetrics::MergeTreeBackgroundExecutorThreads, CurrentMetrics::MergeTreeBackgroundExecutorThreadsActive, CurrentMetrics::MergeTreeBackgroundExecutorThreadsScheduled))
{
    if (max_tasks_count == 0)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Task count for MergeTreeBackgroundExecutor must not be zero");

    task_events.execute_ms = execute_profile_event_;
    task_events.cancel_ms = cancel_profile_event_;
    task_events.reset_ms = reset_profile_event_;
    task_events.wait_ms = wait_profile_event_;

    pending.setCapacity(max_tasks_count);
    active.set_capacity(max_tasks_count);

    /// Update policy before starting threads to avoid a data race between
    /// updatePolicy modifying the variant and worker threads calling empty().
    if (!policy.empty())
        pending.updatePolicy(policy);

    pool->setMaxThreads(std::max(1uz, threads_count));
    pool->setMaxFreeThreads(std::max(1uz, threads_count));
    pool->setQueueSize(std::max(1uz, threads_count));

    for (size_t number = 0; number < threads_count; ++number)
        pool->scheduleOrThrowOnError([this] { threadFunction(); });
}

template <class Queue>
MergeTreeBackgroundExecutor<Queue>::~MergeTreeBackgroundExecutor()
{
    wait();
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::requestShutdown()
{
    LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);
    shutdown = true;
    has_tasks.notify_all();
    task_slots_available.notify_all();
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::wait()
{
    requestShutdown();

    /// `threadFunction` breaks before popping once `shutdown` is set, so a task that `routine`
    /// re-pushed keeps what it owns alive forever. Draining after `pool->wait()` is what makes it
    /// complete: no worker can push to `pending` past that point. Also runs if `wait()` rethrows.
    SCOPE_EXIT({ drainPendingTasks(); });

    pool->wait();
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::drainPendingTasks()
{
    std::vector<TaskRuntimeDataPtr> tasks_to_cancel;
    {
        LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);
        while (!pending.empty())
            tasks_to_cancel.push_back(pending.pop());
    }

    /// Cancelling and destroying a task can be slow, so do it outside the lock.
    for (auto & item : tasks_to_cancel)
    {
        item->cancel();
        item.reset();
    }
    if (!tasks_to_cancel.empty())
        notifyTaskSlotsReleased();
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::increaseThreadsAndMaxTasksCount(size_t new_threads_count, size_t new_max_tasks_count)
{
    LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);

    /// Do not throw any exceptions from global pool. Just log a warning and silently return.
    if (new_threads_count < threads_count)
    {
        LOG_WARNING(log, "Loaded new threads count for {}Executor from top level config, but new value ({}) is not greater than current {}", toString(name), new_threads_count, threads_count);
        return;
    }

    if (new_max_tasks_count < max_tasks_count.load(std::memory_order_relaxed))
    {
        LOG_WARNING(log, "Loaded new max tasks count for {}Executor from top level config, but new value ({}) is not greater than current {}", toString(name), new_max_tasks_count, max_tasks_count.load());
        return;
    }

    LOG_INFO(log, "Loaded new threads count ({}) and max tasks count ({}) for {}Executor", new_threads_count, new_max_tasks_count, toString(name));

    pending.setCapacity(new_max_tasks_count);
    active.set_capacity(new_max_tasks_count);

    pool->setMaxThreads(std::max(1uz, new_threads_count));
    pool->setMaxFreeThreads(std::max(1uz, new_threads_count));
    pool->setQueueSize(std::max(1uz, new_threads_count));

    for (size_t number = threads_count; number < new_threads_count; ++number)
        pool->scheduleOrThrowOnError([this] { threadFunction(); });

    max_tasks_metric.changeTo(new_max_tasks_count);
    max_tasks_count.store(new_max_tasks_count, std::memory_order_relaxed);
    threads_count = new_threads_count;
    task_slots_available.notify_all();
}

template <class Queue>
size_t MergeTreeBackgroundExecutor<Queue>::getMaxThreads() const
{
    LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);
    return threads_count;
}

template <class Queue>
size_t MergeTreeBackgroundExecutor<Queue>::getMaxTasksCount() const
{
    return max_tasks_count.load(std::memory_order_relaxed);
}

template <class Queue>
bool MergeTreeBackgroundExecutor<Queue>::trySchedule(ExecutableTaskPtr task)
{
    fiu_do_on(FailPoints::mt_background_executor_pretend_busy, { return false; });

    LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);

    if (shutdown || scheduling_pause_count != 0)
        return false;

    auto & value = CurrentMetrics::values[metric];
    if (value.load() >= static_cast<int64_t>(max_tasks_count))
        return false;

    /// From now on the task waits in the queue for a free thread.
    task->setWaitingForPoolSlot(true);
    pending.push(std::make_shared<TaskRuntimeData>(std::move(task), metric, task_events));

    has_tasks.notify_one();
    return true;
}

template <class Queue>
typename MergeTreeBackgroundExecutor<Queue>::SchedulingPause MergeTreeBackgroundExecutor<Queue>::pauseScheduling()
{
    LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);
    ++scheduling_pause_count;
    return SchedulingPause(*this);
}

template <class Queue>
MergeTreeBackgroundExecutor<Queue>::SchedulingPause::~SchedulingPause()
{
    if (executor)
        executor->resumeScheduling();
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::resumeScheduling() noexcept
{
    std::lock_guard lock(mutex);
    chassert(scheduling_pause_count != 0);
    --scheduling_pause_count;
    if (scheduling_pause_count == 0)
        task_slots_available.notify_all();
}

template <class Queue>
bool MergeTreeBackgroundExecutor<Queue>::SchedulingPause::waitForIdle(std::chrono::steady_clock::time_point deadline)
    TSA_NO_THREAD_SAFETY_ANALYSIS
{
    std::unique_lock executor_lock(executor->mutex);
    return executor->task_slots_available.wait_until(
        executor_lock, deadline, [this] { return CurrentMetrics::values[executor->metric].load() == 0; });
}

template <class Queue>
size_t MergeTreeBackgroundExecutor<Queue>::tryReserveTaskSlots(size_t desired)
{
    if (desired == 0)
        return 0;

    /// Same lock as trySchedule, so the check-and-increment of the task metric is atomic with
    /// scheduling and the metric never exceeds max_tasks_count (CompactionStatistics treats that
    /// as a logical error).
    LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);

    if (shutdown || scheduling_pause_count != 0)
        return 0;

    auto & value = CurrentMetrics::values[metric];

    /// Bound the number of reservations by the number of worker threads, not the (larger)
    /// task-slot count. Reserved slots are consumed by merges that run synchronously on dedicated
    /// threads and cannot be postponed the way scheduled executor tasks can, so with a concurrency
    /// ratio > 1 reserving up to the task-slot count could run several times more merge threads
    /// than the pool has workers, exceeding the operator's configured merge parallelism.
    ///
    /// The bound is checked against other reservations only. The shared task metric also counts
    /// in-flight background tasks (pending and active), and on a busy server their steady churn
    /// keeps the metric at or above the worker-thread bound most of the time; counting them
    /// against the (smaller) foreground bound starves foreground merges indefinitely. The total
    /// number of in-flight tasks - reservations included - is still capped by `max_tasks_count`,
    /// the same invariant `trySchedule` maintains.
    const Int64 fg_limit = std::min(static_cast<Int64>(max_tasks_count.load()), static_cast<Int64>(threads_count));
    const Int64 reserved = reserved_task_slots.load();
    const Int64 current = value.load();
    if (reserved >= fg_limit || current >= static_cast<Int64>(max_tasks_count.load()))
        return 0;

    const size_t granted = std::min({desired, static_cast<size_t>(fg_limit - reserved), static_cast<size_t>(max_tasks_count.load() - current)});
    reserved_task_slots.fetch_add(static_cast<Int64>(granted));
    value.fetch_add(static_cast<Int64>(granted));
    return granted;
}

template <class Queue>
size_t MergeTreeBackgroundExecutor<Queue>::reserveTaskSlots(size_t desired) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    if (desired == 0)
        return 0;

    std::unique_lock lock(mutex);
    auto & value = CurrentMetrics::values[metric];
    const auto get_fg_limit = [this] TSA_REQUIRES(mutex)
    {
        return std::min(static_cast<Int64>(max_tasks_count.load()), static_cast<Int64>(threads_count));
    };

    /// See `tryReserveTaskSlots` for why the foreground bound is checked against other
    /// reservations only, while the shared task metric is checked against `max_tasks_count`.
    const auto saturated = [&] TSA_REQUIRES(mutex)
    {
        return scheduling_pause_count != 0 || reserved_task_slots.load() >= get_fg_limit()
            || value.load() >= static_cast<Int64>(max_tasks_count.load());
    };

    /// This is called by foreground `OPTIMIZE FINAL`, so do not wait indefinitely without
    /// observing query cancellation. `wait_for` also handles a notification caused by a
    /// configuration change or executor shutdown without delaying it by the polling interval.
    while (!shutdown && saturated())
    {
        task_slots_available.wait_for(lock, std::chrono::milliseconds(100));
        CurrentThread::checkIfNotCancelled();
    }

    if (shutdown)
        return 0;

    CurrentThread::checkIfNotCancelled();
    const size_t granted = std::min(
        {desired,
         static_cast<size_t>(get_fg_limit() - reserved_task_slots.load()),
         static_cast<size_t>(max_tasks_count.load() - value.load())});
    reserved_task_slots.fetch_add(static_cast<Int64>(granted));
    value.fetch_add(static_cast<Int64>(granted));
    return granted;
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::releaseTaskSlots(size_t count) noexcept
{
    /// Decrement without the lock, mirroring how TaskRuntimeData releases its slot on destruction.
    if (count)
    {
        reserved_task_slots.fetch_sub(static_cast<Int64>(count));
        CurrentMetrics::values[metric].fetch_sub(static_cast<Int64>(count));
        notifyTaskSlotsReleased();
    }
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::notifyTaskSlotsReleased() noexcept
{
    /// Waiters check the task metric under `mutex`, so notifying under it cannot fall between
    /// a waiter's check of the old value and the start of its wait.
    std::lock_guard lock(mutex);
    task_slots_available.notify_all();
}

static void printExceptionWithRespectToAbort(LoggerPtr log, const String & query_id)
{
    std::exception_ptr ex = std::current_exception();

    if (ex == nullptr)
        return;

    try
    {
        std::rethrow_exception(ex);
    }
    catch (const TestException &) // NOLINT
    {
        /// Exception from a unit test, ignore it.
    }
    catch (const Exception & e)
    {
        NOEXCEPT_SCOPE({
            ALLOW_ALLOCATIONS_IN_SCOPE;
            /// Cancelled merging parts is not an error - log normally.
            if (e.code() == ErrorCodes::ABORTED)
                LOG_DEBUG(log, getExceptionMessageAndPattern(e, /* with_stacktrace */ false));
            else
                tryLogCurrentException(log, "Exception while executing background task {" + query_id + "}");
        });
    }
    catch (...)
    {
        NOEXCEPT_SCOPE({
            ALLOW_ALLOCATIONS_IN_SCOPE;
            tryLogCurrentException(log, "Exception while executing background task {" + query_id + "}");
        });
    }
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::removeTasksCorrespondingToStorage(const StorageID & id)
{
    std::vector<TaskRuntimeDataPtr> tasks_to_cancel;
    std::vector<TaskRuntimeDataPtr> tasks_to_wait;
    {
        LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);

        /// Erase storage related tasks from pending and select active tasks to wait for
        tasks_to_cancel = pending.removeTasks(id);

        tasks_to_wait.reserve(active.size());
        for (auto & item : active)
        {
            /// Use cached storage_id because task may be null during destruction
            /// (resetTask already called but item still in active queue).
            if (item->storage_id == id)
            {
                item->is_currently_deleting = true;
                tasks_to_wait.push_back(item);
            }
        }
    }

    /// At this point every active task for this storage is flagged is_currently_deleting, so when
    /// it resumes it is guaranteed to take the destruction path (cancel + destroy) rather than
    /// being requeued and finalized normally. A test can synchronize here to be sure a paused
    /// task will be torn down while still holding its resources (e.g. a zero-copy lock). Pause only
    /// when this executor actually owns a task being deleted, and outside the mutex.
    if (!tasks_to_wait.empty())
        FailPointInjection::pauseFailPoint(FailPoints::merge_tree_background_task_marked_for_deletion);

    for (auto & item : tasks_to_cancel)
    {
        item->cancel();
        item.reset();
    }
    if (!tasks_to_cancel.empty())
        notifyTaskSlotsReleased();

    /// Wait for each task to be executed
    for (auto & item : tasks_to_wait)
    {
        item->wait();
        item.reset();
    }
    if (!tasks_to_wait.empty())
        notifyTaskSlotsReleased();
}

template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::routine(TaskRuntimeDataPtr item)
{
    /// FIXME Review exception-safety of this, remove NOEXCEPT_SCOPE and ALLOW_ALLOCATIONS_IN_SCOPE if possible
    DENY_ALLOCATIONS_IN_SCOPE;

    /// All operations with queues are considered no to do any allocations

    auto erase_from_active = [this](TaskRuntimeDataPtr & item_) TSA_REQUIRES(mutex)
    {
        active.erase(std::remove(active.begin(), active.end(), item_), active.end());
    };

    /// Destroy the task and clean up.
    /// The item stays in `active` during resetTask so that removeTasksCorrespondingToStorage
    /// can discover it (via cached storage_id) and wait for is_done.
    /// Must be called WITHOUT holding the mutex.
    auto release_task = [this, &erase_from_active] (TaskRuntimeDataPtr && item_) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        std::optional<String> captured_storage_id;
        std::optional<String> captured_query_id;

        Stopwatch destruction_watch;

        /// Slow part: destroy the task outside the lock.
        NOEXCEPT_SCOPE({
            ALLOW_ALLOCATIONS_IN_SCOPE;
            captured_storage_id = item_->storage_id.getNameForLogs();
            if (item_->task)
                captured_query_id = item_->task->getQueryId();
            item_->resetTask();
        });

#if defined(SANITIZER) || !defined(NDEBUG)
        static constexpr auto THRESHOLD_MILLISECONDS = 10 * 1000ULL;
#else
        static constexpr auto THRESHOLD_MILLISECONDS = 1000ULL;
#endif
        UInt64 elapsed_ms = destruction_watch.elapsedMilliseconds();
        NOEXCEPT_SCOPE({
            ALLOW_ALLOCATIONS_IN_SCOPE;

            if (elapsed_ms > THRESHOLD_MILLISECONDS)
            {
                LOG_WARNING(log,
                    "Destroying background task took {} milliseconds, executor={}, storage={}, query_id={}",
                    elapsed_ms,
                    toString(name),
                    captured_storage_id.value_or("unknown"),
                    captured_query_id.value_or("unknown"));
            }
        });

        /// Fast part: clean up under the lock.
        LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);
        erase_from_active(item_);
        has_tasks.notify_one();
        item_->is_done.set();
        item_.reset();
        task_slots_available.notify_all();
    };

    /// No TSA because LockGuardWithStopWatch wraps mutex locking and is not understood by TSA
    auto restart_task = [this, &erase_from_active, &release_task] (TaskRuntimeDataPtr && item_) TSA_NO_THREAD_SAFETY_ANALYSIS
    {
        {
            LockGuardWithStopWatch lock(mutex, log, __PRETTY_FUNCTION__);

            if (!item_->is_currently_deleting)
            {
                erase_from_active(item_);
                /// The task waits in the queue for a free thread again, until its next step.
                item_->task->setWaitingForPoolSlot(true);
                /// After the `guard` destruction `item` has to be in moved from state
                /// Not to own the object it points to.
                /// Otherwise the destruction of the task won't be ordered with the destruction of the
                /// storage.
                pending.push(std::move(item_));
                has_tasks.notify_one();
                return;
            }
        }

        /// No lock here. The storage is being deleted, do the heavy work outside the lock.
        /// removeTasksCorrespondingToStorage has already found this item and is waiting on is_done,
        /// so the storage won't be destroyed until we signal completion below.
        {
            ALLOW_ALLOCATIONS_IN_SCOPE;
            item_->cancel();
        }
        /// release_task handles destruction outside the lock, then cleanup under the lock.
        release_task(std::move(item_));
    };

    String query_id;

    auto complete_task = [this, &release_task] (TaskRuntimeDataPtr && item_)
    {
        /// Run onCompleted outside the lock — it can be slow (especially under sanitizers)
        /// and holding the mutex here was the root cause of lock-contention warnings.
        /// The item stays in `active` during onCompleted, so removeTasksCorrespondingToStorage
        /// can still find it and wait on is_done.
        {
            Stopwatch watch_on_completed;
            ALLOW_ALLOCATIONS_IN_SCOPE;
            /// In a situation of a lack of memory this method can throw an exception,
            /// because it may interact somehow with BackgroundSchedulePool, which may allocate memory
            /// But it is rather safe, because we have try...catch block here, and another one in ThreadPool.
            item_->task->onCompleted();

            if (watch_on_completed.elapsedMilliseconds() > 1000)
            {
                LOG_WARNING(log, "Execution of callback onCompleted took {} ms in [{}], Stack trace (when copying this message, always include the lines below):\n{}",
                    watch_on_completed.elapsedMilliseconds(), __PRETTY_FUNCTION__, StackTrace().toString());
            }
        }

        /// release_task handles destruction outside the lock, then cleanup under the lock.
        release_task(std::move(item_));
    };

    bool need_execute_again = false;

    try
    {
        ALLOW_ALLOCATIONS_IN_SCOPE;
        query_id = item->task->getQueryId();
        need_execute_again = item->executeStep();

        if (!need_execute_again)
        {
            complete_task(std::move(item));
            return;
        }
    }
    catch (...)
    {
        /// Function __cxa_allocate_dependent_exception in
        /// libcxxabi/src/cxa_exception.cpp calls malloc.
        ALLOW_ALLOCATIONS_IN_SCOPE;
        if (item->task->printExecutionException())
            printExceptionWithRespectToAbort(log, query_id);

        try
        {
            ALLOW_ALLOCATIONS_IN_SCOPE;
            item->cancel();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }

        /// Release the task with exception context.
        /// An exception context is needed to proper delete write buffers without finalization.
        /// release_task handles destruction outside the lock, then cleanup under the lock.
        release_task(std::move(item));
        return;
    }

    restart_task(std::move(item));
}


template <class Queue>
void MergeTreeBackgroundExecutor<Queue>::threadFunction()
{
    setThreadName(name);

    current_thread->flushUntrackedMemory();

    DENY_ALLOCATIONS_IN_SCOPE;

    while (true)
    {
        try
        {
            TaskRuntimeDataPtr item;
            {
                /// The only place without lock tracing.
                std::unique_lock lock(mutex);
                has_tasks.wait(lock, [this]() TSA_REQUIRES(mutex) { return !pending.empty() || shutdown; });

                if (shutdown)
                    break;

                item = std::move(pending.pop());
                active.push_back(item);
                /// The task has got a thread: it does not wait in the queue any more.
                item->task->setWaitingForPoolSlot(false);
            }

            routine(std::move(item));
        }
        catch (...)
        {
            NOEXCEPT_SCOPE({
                ALLOW_ALLOCATIONS_IN_SCOPE;
                tryLogCurrentException(__PRETTY_FUNCTION__);
            });
        }

        current_thread->flushUntrackedMemory();
    }
}


template class MergeTreeBackgroundExecutor<RoundRobinRuntimeQueue>;
template class MergeTreeBackgroundExecutor<PriorityRuntimeQueue>;
template class MergeTreeBackgroundExecutor<DynamicRuntimeQueue>;
}
