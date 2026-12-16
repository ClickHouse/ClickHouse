#include <Core/Streaming/QuerySnapshots/Local/LocalQuerySnapshotCoordinator.h>

#include <Core/UUID.h>

#include <IO/WriteHelpers.h>

namespace DB
{

LocalQuerySnapshotCoordinator::LocalQuerySnapshotCoordinator(QuerySnapshotStorePtr store_)
    : store(std::move(store_))
{
}

void LocalQuerySnapshotCoordinator::setParticipant(const QuerySnapshotParticipantPtr & participant_)
{
    std::lock_guard lock(mutex);
    participant = participant_;
}

void LocalQuerySnapshotCoordinator::startSnapshot()
{
    QuerySnapshotParticipantPtr requested_participant;
    String snapshot_id;

    {
        std::lock_guard lock(mutex);

        if (snapshot_in_progress)
            return;

        requested_participant = participant.lock();
        snapshot_id = toString(UUIDHelpers::generateV4());
        snapshot_in_progress = snapshot_id;
    }

    requested_participant->requestSnapshot(snapshot_id);
}

void LocalQuerySnapshotCoordinator::acknowledgeSnapshot(const String & /*participant_id*/, const String & snapshot_id, StepSnapshots step_snapshots)
{
    std::lock_guard lock(mutex);

    auto snapshot = std::make_shared<QuerySnapshot>();
    snapshot->id = snapshot_id;
    snapshot->steps = std::move(step_snapshots);

    snapshot_in_progress.reset();
    store->commitSnapshot(std::move(snapshot));
}

}
