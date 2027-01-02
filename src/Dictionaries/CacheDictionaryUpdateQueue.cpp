#include <Dictionaries/CacheDictionaryUpdateQueue.h>

#include <Common/setThreadName.h>

#include <array>
#include <span>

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

    if (!update_queue.tryPush(update_unit_ptr, configuration.update_queue_push_timeout_milliseconds))
        throw DB::Exception(ErrorCodes::CACHE_DICTIONARY_UPDATE_FAIL,
            "Cannot push to internal update queue in dictionary {}. "
            "Timelimit of {} ms. exceeded. Current queue size is {}",
            dictionary_name_for_logs,
            std::to_string(configuration.update_queue_push_timeout_milliseconds),
            std::to_string(update_queue.size()));

    std::lock_guard lock(workers_mutex);

    /// `stopAndWait` discards the requests of a finished queue.
    if (update_queue.isFinished())
        return;

    /// A worker or another lookup can settle this request while the caller waits for the mutex.
    /// Then there is nothing to schedule, and no reason to wait for a thread again.
    {
        std::lock_guard unit_lock(update_unit_ptr->update_mutex);

        if (update_unit_ptr->status == UpdateUnitStatus::Refused)
            throw noFreeThreadException(dictionary_name_for_logs);

        if (update_unit_ptr->status != UpdateUnitStatus::Pending)
            return;
    }

    /// A worker that has just left still holds its thread for a moment. So a dictionary without a worker waits a little for a thread.
    Int64 wait_microseconds = running_workers == 0 ? configuration.update_queue_push_timeout_milliseconds * 1000 : 0;

    if (running_workers < configuration.max_threads_for_updates
        && update_pool.trySchedule([this] { updateThreadFunction(); }, {}, wait_microseconds))
    {
        ++running_workers;
        return;
    }

    /// A running worker takes the request later.
    if (running_workers != 0)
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

    bool result = update_unit_ptr->is_update_finished.wait_for(
        update_lock,
        std::chrono::milliseconds(configuration.query_wait_timeout_milliseconds),
        [&] { return update_unit_ptr->status != UpdateUnitStatus::Pending; });

    if (!result)
    {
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

    /// Each update costs one source query and one exclusive lock of the storage. When the dictionary already runs
    /// max_threads_for_updates workers and recent batches had repeated keys, a worker takes the pending units and updates
    /// them together, so each repeated key is requested and inserted once. Otherwise units are updated one by one, in parallel.
    /// While batching is disabled because of low overlap, every probe_period updates a batch is tried again.
    /// The key limit sums the distinct keys of each unit, so a key requested by several units is counted several times.
    /// It is an upper bound of the keys of one source request, but the last unit taken and a single large unit can go above it.
    static constexpr size_t probe_period = 32;

    /// On the stack, so collecting a batch does not allocate: an exception there would lose the units taken from the queue.
    std::array<CacheDictionaryUpdateUnitPtr<dictionary_key_type>, max_units_in_batch> batch;

    while (true)
    {
        bool all_workers_run = false;
        {
            /// The check of the queue and the exit are one step under the mutex.
            /// So a concurrent push either is seen here, or sees the decremented counter and starts a worker.
            std::lock_guard lock(workers_mutex);
            if (!update_queue.tryPop(batch[0]))
            {
                --running_workers;
                workers_finished.notify_all();
                return;
            }
            all_workers_run = running_workers >= configuration.max_threads_for_updates;
        }
        size_t batch_size = 1;

        if constexpr (dictionary_key_type == DictionaryKeyType::Simple)
        {
            const bool batch_units = all_workers_run
                && (repeated_keys_share.load(std::memory_order_relaxed) >= min_repeated_keys_share
                    || updates_count.fetch_add(1, std::memory_order_relaxed) % probe_period == 0);

            size_t keys_in_batch = batch[0]->distinct_keys_to_update_size;
            while (batch_units && batch_size < max_units_in_batch && keys_in_batch < max_keys_in_batch
                   && !update_queue.isFinished() && update_queue.tryPop(batch[batch_size]))
            {
                keys_in_batch += batch[batch_size]->distinct_keys_to_update_size;
                ++batch_size;
            }
        }

        const std::span<const CacheDictionaryUpdateUnitPtr<dictionary_key_type>> units(batch.data(), batch_size);

        std::exception_ptr exception;
        try
        {
            /// Popped after `stopAndWait` finished the queue: fail it instead of starting it.
            if (update_queue.isFinished())
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "CacheDictionaryUpdateQueue finished");

            auto update_keys = update_func(units);

            if (batch_size > 1 && update_keys.unit_keys > 0)
            {
                double share = 1.0 - static_cast<double>(update_keys.batch_keys) / static_cast<double>(update_keys.unit_keys);
                double previous = repeated_keys_share.load(std::memory_order_relaxed);
                repeated_keys_share.store(0.8 * previous + 0.2 * share, std::memory_order_relaxed);
            }
        }
        catch (...)
        {
            exception = std::current_exception();
        }

        for (auto & unit : units)
        {
            {
                /// Notify the threads that wait for the units of this batch.
                std::lock_guard lock(unit->update_mutex);
                if (exception)
                {
                    unit->current_exception = exception;
                    unit->status = UpdateUnitStatus::Failed;
                }
                else
                {
                    unit->status = UpdateUnitStatus::Done;
                }
            }

            unit->is_update_finished.notify_all();
        }

        /// Release the units, so their memory and metrics do not stay until the next batch of this size.
        for (size_t i = 0; i < batch_size; ++i)
            batch[i].reset();
    }
}

template class CacheDictionaryUpdateQueue<DictionaryKeyType::Simple>;
template class CacheDictionaryUpdateQueue<DictionaryKeyType::Complex>;

}
