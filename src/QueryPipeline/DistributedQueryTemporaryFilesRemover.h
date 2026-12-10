#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Common/ThreadPool_fwd.h>

#include <chrono>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>

namespace DB
{

/// Removes the temporary files of distributed queries in background threads, so a query does not wait for the removal.
/// `remove` removes the files in the caller's thread when the remover has no threads, when it is stopped, when a thread
/// cannot be started, or when too many files already wait for removal.
class DistributedQueryTemporaryFilesRemover
{
public:
    /// The remover of the server. It removes the files in the caller's thread until `start` is called.
    static DistributedQueryTemporaryFilesRemover & instance();

    DistributedQueryTemporaryFilesRemover();
    ~DistributedQueryTemporaryFilesRemover();

    /// `threads_count` is the maximum number of threads that remove files at the same time.
    void start(size_t threads_count, size_t max_pending_files_);

    /// `path` is the common prefix of the files, for the log.
    void remove(ObjectStoragePtr object_storage, const String & path, StoredObjects objects);

    /// Waits up to `timeout` for the files that wait for removal, then stops the threads.
    void shutdown(std::chrono::milliseconds timeout);

private:
    /// The files of one query.
    struct Request
    {
        ObjectStoragePtr object_storage;
        String path;
        StoredObjects objects;
    };

    /// Removes the files of the requests until there are no requests, then returns its thread to the pool.
    void removeRequests();
    static void removeNow(const ObjectStoragePtr & object_storage, const Strings & paths, const StoredObjects & objects);

    std::mutex mutex;
    std::condition_variable all_removed;
    /// Not `DequeWithMemoryTracking`: `remove` runs when a query ends, also after the query went over its memory limit,
    /// and a refused allocation would leave the files of the query in the storage.
    std::deque<Request> requests; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    /// The files in `requests` and the files that the threads remove now.
    size_t pending_files = 0;
    size_t max_pending_files = 0;
    /// The jobs in `pool` that run `removeRequests` or wait for a thread.
    size_t running_jobs = 0;
    size_t max_running_jobs = 0;
    bool accepts_requests = false;
    bool stopped = false;
    std::unique_ptr<ThreadPool> pool;
};

}
