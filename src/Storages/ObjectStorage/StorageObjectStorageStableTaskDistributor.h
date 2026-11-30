#pragma once

#include <Client/Connection.h>
#include <Common/Logger.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/Cluster.h>
#include <Storages/ObjectStorage/StorageObjectStorageSource.h>
#include <unordered_set>
#include <vector>
#include <atomic>
#include <mutex>
#include <chrono>
#include <optional>
#include <condition_variable>
#include <memory>

namespace DB
{

class QueryStatus;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

class StorageObjectStorageStableTaskDistributor
{
public:
    StorageObjectStorageStableTaskDistributor(
        std::shared_ptr<IObjectIterator> iterator_,
        std::vector<std::string> && ids_of_nodes_,
        bool send_over_whole_archive_,
        std::chrono::milliseconds wait_for_owner_ = std::chrono::milliseconds(0),
        QueryStatusPtr query_status_ = nullptr);

    ObjectInfoPtr getNextTask(size_t number_of_current_replica, const std::atomic_bool * stop_waiting = nullptr);

    /// Returns the next task as `getNextTask` does, and up to `max_tasks - 1` more tasks of the replica that are
    /// available without waiting, without requests to the storage and without taking the tasks of other replicas. Returns nothing when there are no more tasks.
    ObjectInfos getNextTasks(size_t number_of_current_replica, size_t max_tasks, const std::atomic_bool * stop_waiting = nullptr);

private:
    size_t getReplicaForFile(const String & file_path);
    ObjectInfoPtr getPreQueuedFile(size_t number_of_current_replica);
    ObjectInfoPtr getMatchingFileFromIterator(size_t number_of_current_replica, bool only_ready = false);
    ObjectInfoPtr getAnyUnprocessedFile(size_t number_of_current_replica, const std::atomic_bool * stop_waiting);
    ObjectInfoPtr takeQueuedFile(size_t replica);

    const std::shared_ptr<IObjectIterator> iterator;
    const bool send_over_whole_archive;

    const std::chrono::milliseconds wait_for_owner;
    const QueryStatusPtr query_status;

    std::vector<std::vector<ObjectInfoPtr>> connection_to_files;
    std::unordered_map<std::string, ObjectInfoPtr> unprocessed_files;
    /// Archives already handed out or queued when archives are sent as a whole.
    UnorderedSetWithMemoryTracking<String> scheduled_archives;
    std::vector<size_t> remaining_bytes;

    std::vector<std::string> ids_of_nodes;
    std::vector<bool> replica_seen;
    /// Replicas that have received an empty task: they will not ask again.
    std::vector<bool> replica_finished;
    std::optional<std::chrono::steady_clock::time_point> stealing_allowed_since;

    std::mutex mutex;
    std::condition_variable replica_seen_cv;
    bool iterator_exhausted = false;

    LoggerPtr log = getLogger("StorageClusterTaskDistributor");
};

}
