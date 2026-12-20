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
        step.reported_processors = 0;

    requested_snapshot_id = snapshot_id;
}

std::optional<String> LocalQuerySnapshotParticipant::getRequestedSnapshotId()
{
    std::lock_guard lock(mutex);
    return requested_snapshot_id;
}

void LocalQuerySnapshotParticipant::registerStep(const String & step_id, StepSnapshotFactoryPtr step_snapshot_factory)
{
    std::lock_guard lock(mutex);

    Step step;
    step.snapshot_factory = std::move(step_snapshot_factory);
    steps.emplace(step_id, std::move(step));
}

void LocalQuerySnapshotParticipant::registerProcessor(const String & step_id)
{
    std::lock_guard lock(mutex);
    steps.at(step_id).expected_processors += 1;
}

bool LocalQuerySnapshotParticipant::hasProcessors()
{
    std::lock_guard lock(mutex);
    return std::ranges::any_of(steps, [](const auto & id_and_step) { return id_and_step.second.expected_processors > 0; });
}

void LocalQuerySnapshotParticipant::addProcessorSnapshot(const String & snapshot_id, const String & step_id, ProcessorSnapshotPtr snapshot)
{
    StepSnapshots step_snapshots;

    {
        std::lock_guard lock(mutex);

        auto & step = steps.at(step_id);
        if (!step.snapshot)
            step.snapshot = step.snapshot_factory->createStepSnapshot();

        step.snapshot->addProcessorSnapshot(std::move(snapshot));
        ++step.reported_processors;

        if (!std::ranges::all_of(steps, [](const auto & id_and_step) { return id_and_step.second.reported_processors == id_and_step.second.expected_processors; }))
            return;

        for (auto & [id, complete_step] : steps)
            if (complete_step.snapshot)
                step_snapshots.emplace(id, std::move(complete_step.snapshot));

        requested_snapshot_id.reset();
    }

    coordinator->acknowledgeSnapshot("", snapshot_id, std::move(step_snapshots));
}

}
