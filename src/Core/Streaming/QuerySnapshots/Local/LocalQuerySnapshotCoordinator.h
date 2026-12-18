#pragma once

#include <Core/Streaming/QuerySnapshots/IQuerySnapshotCoordinator.h>
#include <Core/Streaming/QuerySnapshots/IQuerySnapshotParticipant.h>
#include <Core/Streaming/QuerySnapshots/IQuerySnapshotStore.h>

#include <base/defines.h>
#include <base/types.h>

#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

/// The coordinator of a query that runs in one process.
class LocalQuerySnapshotCoordinator final : public IQuerySnapshotCoordinator
{
public:
    explicit LocalQuerySnapshotCoordinator(QuerySnapshotStorePtr store_);

    void setParticipant(const QuerySnapshotParticipantPtr & participant_);

    void startSnapshot() override;
    void acknowledgeSnapshot(const String & participant_id, const String & snapshot_id, StepSnapshots step_snapshots) override;

private:
    const QuerySnapshotStorePtr store;

    std::mutex mutex;
    std::weak_ptr<IQuerySnapshotParticipant> participant TSA_GUARDED_BY(mutex);
    std::optional<String> snapshot_in_progress TSA_GUARDED_BY(mutex);
};

}
