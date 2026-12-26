#pragma once

#include <Core/Streaming/QuerySnapshots/IQuerySnapshotCoordinator.h>
#include <Core/Streaming/QuerySnapshots/IQuerySnapshotParticipant.h>

#include <Common/MapWithMemoryTracking.h>

#include <base/defines.h>
#include <base/types.h>

#include <mutex>
#include <optional>

namespace DB
{

/// The participant of a query that runs in one process.
class LocalQuerySnapshotParticipant final : public IQuerySnapshotParticipant
{
    struct Step
    {
        StepSnapshotFactoryPtr snapshot_factory;
        StepSnapshotPtr snapshot;
        size_t expected_processors = 0;
        size_t reported_processors = 0;
    };

public:
    explicit LocalQuerySnapshotParticipant(QuerySnapshotCoordinatorPtr coordinator_);

    void requestSnapshot(const String & snapshot_id) override;
    std::optional<String> getRequestedSnapshotId() override;
    void registerStep(const String & step_id, StepSnapshotFactoryPtr step_snapshot_factory) override;
    void registerProcessor(const String & step_id) override;
    bool hasProcessors() override;
    void addProcessorSnapshot(const String & snapshot_id, const String & step_id, ProcessorSnapshotPtr snapshot) override;

private:
    const QuerySnapshotCoordinatorPtr coordinator;

    std::mutex mutex;
    MapWithMemoryTracking<String, Step> steps TSA_GUARDED_BY(mutex);
    std::optional<String> requested_snapshot_id TSA_GUARDED_BY(mutex);
};

}
