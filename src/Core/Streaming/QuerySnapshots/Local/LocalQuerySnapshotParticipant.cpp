#include <Core/Streaming/QuerySnapshots/Local/LocalQuerySnapshotParticipant.h>

#include <algorithm>

namespace DB
{

LocalQuerySnapshotParticipant::LocalQuerySnapshotParticipant(QuerySnapshotCoordinatorPtr coordinator_)
    : coordinator(std::move(coordinator_))
{
}

void LocalQuerySnapshotParticipant::requestSnapshot(const String & snapshot_id)
{
    std::lock_guard lock(mutex);

    for (auto & [_, step] : steps)
        step.snapshot = step.factory->createStepSnapshot();

    requested_snapshot_id = snapshot_id;
}

std::optional<String> LocalQuerySnapshotParticipant::getRequestedSnapshotId()
{
    std::lock_guard lock(mutex);
    return requested_snapshot_id;
}

void LocalQuerySnapshotParticipant::registerStep(const String & step_id, size_t processors, StepSnapshotFactoryPtr step_snapshot_factory)
{
    std::lock_guard lock(mutex);

    Step step;
    step.factory = std::move(step_snapshot_factory);
    step.pending_processor_snapshots = processors;
    steps.emplace(step_id, std::move(step));
}

void LocalQuerySnapshotParticipant::addProcessorSnapshot(const String & snapshot_id, const String & step_id, ProcessorSnapshotPtr snapshot)
{
    StepSnapshots step_snapshots;

    {
        std::lock_guard lock(mutex);

        auto & step = steps.at(step_id);
        step.snapshot->addProcessorSnapshot(std::move(snapshot));
        --step.pending_processor_snapshots;

        if (!std::ranges::all_of(steps, [](const auto & id_and_step) { return id_and_step.second.pending_processor_snapshots == 0; }))
            return;

        for (auto & [id, complete_step] : steps)
            step_snapshots.emplace(id, std::move(complete_step.snapshot));

        requested_snapshot_id.reset();
    }

    coordinator->acknowledgeSnapshot("", snapshot_id, std::move(step_snapshots));
}

}
