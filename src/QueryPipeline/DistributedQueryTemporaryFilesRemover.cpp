#include <QueryPipeline/DistributedQueryTemporaryFilesRemover.h>

#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <base/scope_guard.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event DistributedQueryTemporaryFilesRemoved;
    extern const Event DistributedQueryTemporaryFilesRemovedByQuery;
    extern const Event DistributedQueryTemporaryFilesRemoveFailed;
    extern const Event DistributedQueryTemporaryFilesNotRemovedAtShutdown;
}

namespace CurrentMetrics
{
    extern const Metric DistributedQueryTemporaryFilesPendingRemoval;
    extern const Metric DistributedQueryTemporaryFilesRemoverThreads;
    extern const Metric DistributedQueryTemporaryFilesRemoverThreadsActive;
    extern const Metric DistributedQueryTemporaryFilesRemoverThreadsScheduled;
}

namespace DB
{

namespace
{

/// The largest number of keys in one S3 `DeleteObjects` request.
constexpr size_t max_files_in_one_removal = 1000;

LoggerPtr getRemoverLogger()
{
    return getLogger("DistributedQueryTemporaryFilesRemover");
}

}

DistributedQueryTemporaryFilesRemover & DistributedQueryTemporaryFilesRemover::instance()
{
    static DistributedQueryTemporaryFilesRemover remover;
    return remover;
}

DistributedQueryTemporaryFilesRemover::DistributedQueryTemporaryFilesRemover() = default;

DistributedQueryTemporaryFilesRemover::~DistributedQueryTemporaryFilesRemover()
{
    shutdown(std::chrono::milliseconds(0));
}

void DistributedQueryTemporaryFilesRemover::start(size_t threads_count, size_t max_pending_files_)
{
    std::lock_guard lock(mutex);
    if (pool || stopped || threads_count == 0)
        return;

    max_pending_files = max_pending_files_;
    max_running_jobs = threads_count;
    /// No free threads, so an idle remover holds no threads. `max_running_jobs` limits the jobs, not the pool queue.
    pool = std::make_unique<ThreadPool>(
        CurrentMetrics::DistributedQueryTemporaryFilesRemoverThreads,
        CurrentMetrics::DistributedQueryTemporaryFilesRemoverThreadsActive,
        CurrentMetrics::DistributedQueryTemporaryFilesRemoverThreadsScheduled,
        threads_count, /*max_free_threads=*/ 0, /*queue_size=*/ 0);
    accepts_requests = true;
}

void DistributedQueryTemporaryFilesRemover::remove(ObjectStoragePtr object_storage, const String & path, StoredObjects objects)
{
    if (objects.empty())
        return;

    {
        std::lock_guard lock(mutex);
        if (accepts_requests && pending_files + objects.size() <= max_pending_files)
        {
            if (running_jobs < max_running_jobs && pool->trySchedule([this] { removeRequests(); }))
                ++running_jobs;

            /// A running job takes the request: a job returns only when it sees no requests under `mutex`.
            if (running_jobs > 0)
            {
                size_t files_count = objects.size();
                requests.push_back(Request{std::move(object_storage), path, std::move(objects)});
                pending_files += files_count;
                CurrentMetrics::add(CurrentMetrics::DistributedQueryTemporaryFilesPendingRemoval, files_count);
                return;
            }
        }
    }

    /// Without threads, or when the threads cannot keep up, the query waits for the removal of its files. So the number
    /// of files that wait for removal stays limited.
    ProfileEvents::increment(ProfileEvents::DistributedQueryTemporaryFilesRemovedByQuery, objects.size());
    removeNow(object_storage, {path}, objects);
}

void DistributedQueryTemporaryFilesRemover::shutdown(std::chrono::milliseconds timeout)
{
    std::unique_ptr<ThreadPool> pool_to_wait;
    {
        std::unique_lock lock(mutex);
        accepts_requests = false;
        all_removed.wait_for(lock, timeout, [this] { return pending_files == 0; });
        stopped = true;
        pool_to_wait = std::move(pool);
    }

    /// A job finishes the removal that it does now.
    if (pool_to_wait)
        pool_to_wait->wait();

    std::lock_guard lock(mutex);
    if (!requests.empty())
    {
        size_t files_count = 0;
        for (const auto & request : requests)
            files_count += request.objects.size();
        LOG_WARNING(getRemoverLogger(), "{} temporary files of {} distributed queries were not removed before shutdown",
            files_count, requests.size());
        ProfileEvents::increment(ProfileEvents::DistributedQueryTemporaryFilesNotRemovedAtShutdown, files_count);
        CurrentMetrics::sub(CurrentMetrics::DistributedQueryTemporaryFilesPendingRemoval, files_count);
        pending_files -= files_count;
        requests.clear();
    }
}

void DistributedQueryTemporaryFilesRemover::removeRequests()
{
    DB::setThreadName(ThreadName::DISTRIBUTED_TEMPORARY_FILES_REMOVER);

    while (true)
    {
        ObjectStoragePtr object_storage;
        Strings paths;
        StoredObjects objects;
        size_t taken_files = 0;

        SCOPE_EXIT({
            std::lock_guard lock(mutex);
            pending_files -= taken_files;
            CurrentMetrics::sub(CurrentMetrics::DistributedQueryTemporaryFilesPendingRemoval, taken_files);
            if (pending_files == 0)
                all_removed.notify_all();
        });

        try
        {
            {
                std::lock_guard lock(mutex);
                if (stopped || requests.empty())
                {
                    --running_jobs;
                    return;
                }

                /// The files of several queries go to one removal if they are in the same storage.
                object_storage = requests.front().object_storage;
                while (!requests.empty() && requests.front().object_storage == object_storage
                    && objects.size() < max_files_in_one_removal)
                {
                    Request request = std::move(requests.front());
                    requests.pop_front();
                    taken_files += request.objects.size();
                    paths.push_back(std::move(request.path));
                    objects.insert(objects.end(), std::make_move_iterator(request.objects.begin()), std::make_move_iterator(request.objects.end()));
                }
            }

            removeNow(object_storage, paths, objects);
        }
        catch (...)
        {
            tryLogCurrentException(getRemoverLogger(), "Cannot remove temporary files of distributed queries");
        }
    }
}

void DistributedQueryTemporaryFilesRemover::removeNow(
    const ObjectStoragePtr & object_storage, const Strings & paths, const StoredObjects & objects)
{
    try
    {
        object_storage->removeObjectsIfExist(objects);
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::DistributedQueryTemporaryFilesRemoveFailed, objects.size());
        throw;
    }
    ProfileEvents::increment(ProfileEvents::DistributedQueryTemporaryFilesRemoved, objects.size());
    LOG_TRACE(getRemoverLogger(), "Removed {} temporary files at paths [{}]", objects.size(), fmt::join(paths, ", "));
}

}
