#pragma once

#include <Storages/MergeTree/RequestResponse.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/OpenTelemetryTraceContext.h>

#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>
#include <unordered_set>

namespace DB
{
struct Progress;
using ProgressCallback = std::function<void(const Progress & progress)>;
using ReadCompletedCallback = std::function<void(const SetWithMemoryTracking<size_t> & used_replicas)>;

/// The main class to spread mark ranges across replicas dynamically
class ParallelReplicasReadingCoordinator
{
public:
    class ImplInterface;

    explicit ParallelReplicasReadingCoordinator(size_t replicas_count_);
    ~ParallelReplicasReadingCoordinator();

    InitialAllRangesAnnouncementResponse handleInitialAllRangesAnnouncement(InitialAllRangesAnnouncement announcement);
    ParallelReadResponse handleRequest(ParallelReadRequest request);

    /// Called when some replica is unavailable and we skipped it.
    /// This is needed to "finalize" reading state e.g. spread all the marks using
    /// consistent hashing, because otherwise coordinator will continue working in
    /// "pending" state waiting for the unavailable replica to send the announcement.
    void markReplicaAsUnavailable(size_t replica_number);

    /// The same for a replica that has not been given ranges to read: its share is not lost. Returns false, and leaves
    /// the replica as it is, if it has been given some, or if it is the last replica that could read: then the error of
    /// the replica, not a lost connection, is why the query cannot run.
    bool markReplicaAsUnavailableIfUnused(size_t replica_number);

    /// needed to report total rows to read
    void setProgressCallback(ProgressCallback callback);

    std::optional<size_t> getSnapshotReplicaNum() const { return snapshot_replica_num; }

    /// The fixed number of replicas the coordinator was sized for. Replica numbers in announcements
    /// must stay below it, so a reused coordinator must keep being fed the same set of replicas.
    size_t getReplicasCount() const { return replicas_count; }

    /// Pin the snapshot replica to a specific replica_num before any announcement arrives.
    /// Called by the initiator-local replica during pipeline build (synchronously, before any
    /// follower announcement can reach the coordinator).
    void setSnapshotReplicaNum(size_t replica_num);

    void setReadCompletedCallback(ReadCompletedCallback callback);

    /// Sent along with the first response to each replica, see `ParallelReplicasDataflowStatistics`.
    void setDataflowStatistics(ParallelReplicasDataflowStatistics statistics);

private:
    ParallelReadResponse handleRequestImpl(ParallelReadRequest request);

    /// `markReplicaAsUnavailable` with `mutex` held.
    void markReplicaAsUnavailableLocked(size_t replica_number);

    bool isReadingCompleted() const;
    std::shared_ptr<ImplInterface> getCoordinator(const String & stream_id) const;
    std::shared_ptr<ImplInterface> getOrCreateCoordinator(const String & stream_id, CoordinationMode mode);

    std::mutex mutex;
    const size_t replicas_count{0};
    ProgressCallback progress_callback; // store the callback only to bypass it to coordinator implementation
    SetWithMemoryTracking<size_t> replicas_used;
    std::optional<size_t> snapshot_replica_num;
    std::optional<ReadCompletedCallback> read_completed_callback;
    std::atomic_bool is_reading_completed{false};

    std::optional<ParallelReplicasDataflowStatistics> dataflow_statistics;
    SetWithMemoryTracking<size_t> replicas_sent_dataflow_statistics;

    /// `markReplicaAsUnavailable` might be called before any coordinator is created.
    /// In this case we remember the unavailable replicas and apply when coordinators are created.
    std::unordered_set<size_t> unavailable_replicas;

    /// Per-table coordinators. Each table gets its own ImplInterface instance.
    std::unordered_map<String, std::shared_ptr<ImplInterface>> stream_to_coordinator;

    /// Authoritative parts for each stream, captured from the snapshot replica's announcement.
    std::unordered_map<String, RangesInDataPartsDescription> stream_to_registered_parts;

    /// Summarizes the whole coordination when the coordinator is destroyed
    OpenTelemetry::ManualSpan summary_span{"ParallelReplicasReadingCoordinator"};
};

using ParallelReplicasReadingCoordinatorPtr = std::shared_ptr<ParallelReplicasReadingCoordinator>;

}
