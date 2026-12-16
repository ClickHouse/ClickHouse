#pragma once

#include <Core/Streaming/QuerySnapshots/QuerySnapshot.h>

#include <base/types.h>

#include <memory>

namespace DB
{

/// Starts the snapshots of a query and takes the acknowledgements of its participants.
class IQuerySnapshotCoordinator
{
public:
    virtual ~IQuerySnapshotCoordinator() = default;

    /// Starts a new snapshot of the query, unless one is in progress.
    virtual void startSnapshot() = 0;

    /// A participant gives the step snapshots of its part of the query.
    virtual void acknowledgeSnapshot(const String & participant_id, const String & snapshot_id, StepSnapshots step_snapshots) = 0;
};

using QuerySnapshotCoordinatorPtr = std::shared_ptr<IQuerySnapshotCoordinator>;

}
