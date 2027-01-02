#include <Dictionaries/CacheDictionaryUpdateQueue.h>

#include <Common/CurrentThread.h>
#include <Common/saturatedDuration.h>
#include <Common/setThreadName.h>

#include <base/scope_guard.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CACHE_DICTIONARY_UPDATE_FAIL;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int UNSUPPORTED_METHOD;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

Exception noFreeThreadException(const String & dictionary_name)
{
    return Exception(ErrorCodes::CANNOT_SCHEDULE_TASK,
        "Cannot start an update of dictionary {}: no thread is available for it. Either the pool for updates of cache dictionaries is full "
        "(see the server setting `max_cache_dictionary_update_thread_pool_size`), or the global thread pool cannot start a thread",
        dictionary_name);
}

}

/// The blocking waits of a lookup run in slices of this length, so that cancellation of the query is observed
/// instead of being deferred until the configured timeout expires.
static constexpr auto wait_slice = std::chrono::milliseconds(100);

template class CacheDictionaryUpdateUnit<DictionaryKeyType::Simple>;
template class CacheDictionaryUpdateUnit<DictionaryKeyType::Complex>;

template <DictionaryKeyType dictionary_key_type>
CacheDictionaryUpdateQueue<dictionary_key_type>::CacheDictionaryUpdateQueue(
    String dictionary_name_for_logs_,
    CacheDictionaryUpdateQueueConfiguration configuration_,
    ThreadPool & update_pool_,
    UpdateFunction && update_func_)
    : dictionary_name_for_logs(std::move(dictionary_name_for_logs_))
    , configuration(configuration_)
    , update_func(std::move(update_func_))
    , update_queue(configuration.max_update_queue_size)
    , update_pool(update_pool_)
{
}

template <DictionaryKeyType dictionary_key_type>
CacheDictionaryUpdateQueue<dictionary_key_type>::~CacheDictionaryUpdateQueue()
{
    if (update_queue.isFinished())
        return;

    try {
        stopAndWait();
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// TODO: Write log
    }
}

template <DictionaryKeyType dictionary_key_type>
void CacheDictionaryUpdateQueue<dictionary_key_type>::tryPushToUpdateQueueOrThrow(CacheDictionaryUpdateUnitPtr<dictionary_key_type> & update_unit_ptr)
{
    if (update_queue.isFinished())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "CacheDictionaryUpdateQueue finished");

    auto push = [&]
    {
        const auto deadline
            = std::chrono::steady_clock::now() + saturatedMilliseconds(configuration.update_queue_push_timeout_milliseconds);

        while (true)
        {
            const auto remaining = std::max(
                std::chrono::ceil<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()), std::chrono::milliseconds(0));

            if (update_queue.tryPush(update_unit_ptr, static_cast<UInt64>(std::min(wait_slice, remaining).count())))
                return true;

            if (remaining <= wait_slice || update_queue.isFinished())
                break;

            CurrentThread::checkIfNotCancelled();
        }

        CurrentThread::checkIfNotCancelled();
        return false;
    };

    if (!push())
        throw DB::Exception(ErrorCodes::CACHE_DICTIONARY_UPDATE_FAIL,
            "Cannot push to internal update queue in dictionary {}. "
            "Timelimit of {} ms. exceeded. Current queue size is {}",
            dictionary_name_for_logs,
            std::to_string(configuration.update_queue_push_timeout_milliseconds),
            std::to_string(update_queue.size()));

    const auto thread_wait_deadline
        = std::chrono::steady_clock::now() + saturatedMilliseconds(configuration.update_queue_push_timeout_milliseconds);

    /// A lookup that leaves because its query is cancelled takes its request back, unless a worker has taken it already.
    /// Otherwise such requests would stay in the queue while no worker runs, and they could fill it.
    auto check_cancellation = [&]
    {
        try
        {
            CurrentThread::checkIfNotCancelled();
        }
        catch (...)
        {
            update_queue.remove(update_unit_ptr);
            throw;
        }
    };

    std::unique_lock lock(workers_mutex);

    while (true)
    {
        /// `stopAndWait` discards the requests of a finished queue.
        if (update_queue.isFinished())
            return;

        /// A worker or another lookup can settle this request while the caller waits.
        /// Then there is nothing to schedule, and no reason to wait for a thread again.
        {
            std::lock_guard unit_lock(update_unit_ptr->update_mutex);

            if (update_unit_ptr->status == UpdateUnitStatus::Refused)
                throw noFreeThreadException(dictionary_name_for_logs);

            if (update_unit_ptr->status != UpdateUnitStatus::Pending)
                return;
        }

        if (!is_waiting_for_thread)
            break;

        /// Another lookup waits for a thread for this dictionary, and the outcome settles this request as well:
        /// a worker starts, or all pending requests are refused. If that lookup is cancelled, this one takes over.
        thread_wait_finished.wait_for(lock, wait_slice, [this] { return !is_waiting_for_thread; });
        check_cancellation();
    }

    if (running_workers != 0)
    {
        /// A running worker takes the request later. One more worker starts if the pool has a free thread right now.
        if (running_workers < configuration.max_threads_for_updates
            && update_pool.trySchedule([this] { updateThreadFunction(); }, {}, /*wait_microseconds=*/ 0))
            ++running_workers;

        return;
    }

    /// No worker runs, so this lookup starts one. A worker that has just left still holds its thread for a moment,
    /// so a dictionary without a worker waits a little for a thread. It waits without the mutex and in slices,
    /// so that neither this lookup nor the other lookups of the dictionary ignore the cancellation of their queries.
    /// The worker is counted in advance: it can start and leave before this thread takes the mutex again.
    is_waiting_for_thread = true;
    ++running_workers;
    lock.unlock();

    bool scheduled = false;
    {
        /// Also when the wait reports the cancellation of the query.
        /// The requests of the lookups that wait for the outcome stay in the queue then, and one of these lookups takes over.
        SCOPE_EXIT({
            lock.lock();
            is_waiting_for_thread = false;
            thread_wait_finished.notify_all();

            if (!scheduled)
            {
                --running_workers;
                workers_finished.notify_all();
            }
        });

        while (true)
        {
            const auto slice_start = std::chrono::steady_clock::now();
            const auto slice_end = std::min(slice_start + wait_slice, thread_wait_deadline);
            const auto slice = std::max(std::chrono::ceil<std::chrono::microseconds>(slice_end - slice_start), std::chrono::microseconds(0));

            scheduled = update_pool.trySchedule([this] { updateThreadFunction(); }, {}, slice.count());
            if (scheduled)
                break;

            /// The pool gave no thread during the slice, or it failed before the end of the slice:
            /// for example, it could not start a thread. The latter ends the wait, as the deadline does.
            const auto now = std::chrono::steady_clock::now();
            if (now < slice_end || now >= thread_wait_deadline || update_queue.isFinished())
                break;

            check_cancellation();
        }
    }

    if (scheduled)
        return;

    /// The wait may have expired in the slice in which the query was cancelled:
    /// report the cancellation rather than a lack of threads.
    check_cancellation();

    /// `stopAndWait` discards the requests of a finished queue.
    if (update_queue.isFinished())
        return;

    /// No worker runs and the pool gave no thread, so nothing will take the pending requests: refuse them.
    for (auto & unit : update_queue.drainAll())
    {
        {
            std::lock_guard unit_lock(unit->update_mutex);
            unit->status = UpdateUnitStatus::Refused;
        }
        unit->is_update_finished.notify_all();
    }

    throw noFreeThreadException(dictionary_name_for_logs);
}

template <DictionaryKeyType dictionary_key_type>
void CacheDictionaryUpdateQueue<dictionary_key_type>::waitForCurrentUpdateFinish(CacheDictionaryUpdateUnitPtr<dictionary_key_type> & update_unit_ptr) const
{
    if (update_queue.isFinished())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "CacheDictionaryUpdateQueue finished");

    std::unique_lock<std::mutex> update_lock(update_unit_ptr->update_mutex);

    auto is_update_finished = [&] { return update_unit_ptr->status != UpdateUnitStatus::Pending; };

    const auto deadline
        = std::chrono::steady_clock::now() + saturatedMilliseconds(configuration.query_wait_timeout_milliseconds);

    bool result = is_update_finished();

    while (!result)
    {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
            break;

        CurrentThread::checkIfNotCancelled();

        result = update_unit_ptr->is_update_finished.wait_for(
            update_lock,
            std::min(wait_slice, std::chrono::ceil<std::chrono::milliseconds>(deadline - now)),
            is_update_finished);
    }

    if (!result)
    {
        /// The wait may have expired in the same slice in which the query was cancelled; report the
        /// cancellation rather than a source timeout.
        CurrentThread::checkIfNotCancelled();

        throw DB::Exception(
            ErrorCodes::TIMEOUT_EXCEEDED,
            "Dictionary {} source seems unavailable, because {} ms timeout exceeded.",
            dictionary_name_for_logs,
            toString(configuration.query_wait_timeout_milliseconds));
    }

    if (update_unit_ptr->status == UpdateUnitStatus::Discarded)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "CacheDictionaryUpdateQueue finished");

    if (update_unit_ptr->status == UpdateUnitStatus::Refused)
        throw noFreeThreadException(dictionary_name_for_logs);

    if (update_unit_ptr->status == UpdateUnitStatus::Failed)
    {
        // Don't just rethrow it, because sharing the same exception object
        // between multiple threads can lead to weird effects if they decide to
        // modify it, for example, by adding some error context.
        try
        {
            std::rethrow_exception(update_unit_ptr->current_exception);
        }
        catch (...)
        {
            throw DB::Exception(
                ErrorCodes::CACHE_DICTIONARY_UPDATE_FAIL,
                "Update failed for dictionary '{}': {}",
                dictionary_name_for_logs,
                getCurrentExceptionMessage(true /*with stack trace*/, true /*check embedded stack trace*/));
        }
    }
}

template <DictionaryKeyType dictionary_key_type>
void CacheDictionaryUpdateQueue<dictionary_key_type>::stopAndWait()
{
    update_queue.finish();

    /// A lookup may still be waiting for a request that no thread will run. Must not throw before the join.
    for (auto & unit : update_queue.drainAll())
    {
        {
            std::lock_guard lock(unit->update_mutex);
            unit->status = UpdateUnitStatus::Discarded;
        }
        unit->is_update_finished.notify_all();
    }

    std::unique_lock lock(workers_mutex);
    workers_finished.wait(lock, [this] { return running_workers == 0; });
}

template <DictionaryKeyType dictionary_key_type>
void CacheDictionaryUpdateQueue<dictionary_key_type>::updateThreadFunction()
{
    setThreadName(ThreadName::CACHE_DICTIONARY_UPDATE_QUEUE);

    while (true)
    {
        CacheDictionaryUpdateUnitPtr<dictionary_key_type> unit_to_update;
        {
            /// The check of the queue and the exit are one step under the mutex.
            /// So a concurrent push either is seen here, or sees the decremented counter and starts a worker.
            std::lock_guard lock(workers_mutex);
            if (!update_queue.tryPop(unit_to_update))
            {
                --running_workers;
                workers_finished.notify_all();
                return;
            }
        }

        try
        {
            /// Popped after `stopAndWait` finished the queue: fail it instead of starting it.
            if (update_queue.isFinished())
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "CacheDictionaryUpdateQueue finished");

            /// Update
            update_func(unit_to_update);

            {
                /// Notify thread about finished updating the bunch of ids
                /// where their own ids were included.
                std::lock_guard lock(unit_to_update->update_mutex);
                unit_to_update->status = UpdateUnitStatus::Done;
            }

            unit_to_update->is_update_finished.notify_all();
        }
        catch (...)
        {
            {
                std::lock_guard lock(unit_to_update->update_mutex);
                unit_to_update->current_exception = std::current_exception(); // NOLINT(bugprone-throw-keyword-missing)
                unit_to_update->status = UpdateUnitStatus::Failed;
            }

            unit_to_update->is_update_finished.notify_all();
        }
    }
}

template class CacheDictionaryUpdateQueue<DictionaryKeyType::Simple>;
template class CacheDictionaryUpdateQueue<DictionaryKeyType::Complex>;

}
