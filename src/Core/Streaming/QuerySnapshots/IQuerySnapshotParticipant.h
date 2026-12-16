#pragma once

#include <Core/Streaming/QuerySnapshots/QuerySnapshot.h>

#include <base/types.h>

#include <memory>
#include <optional>

namespace DB
{

/// Gathers the step snapshots of its part of a query when the coordinator requests a snapshot.
class IQuerySnapshotParticipant
{
public:
    virtual ~IQuerySnapshotParticipant() = default;

    /// The coordinator asks this participant to take the snapshot.
    virtual void requestSnapshot(const String & snapshot_id) = 0;

    /// The snapshot that is requested and not acknowledged yet, if there is one.
    virtual std::optional<String> getRequestedSnapshotId() = 0;

    /// A plan step says how many of its processors save state in every snapshot.
    virtual void registerStep(const String & step_id, size_t processors, StepSnapshotFactoryPtr step_snapshot_factory) = 0;

    /// A processor of the step gives what it saved for the snapshot.
    virtual void addProcessorSnapshot(const String & snapshot_id, const String & step_id, ProcessorSnapshotPtr snapshot) = 0;
};

using QuerySnapshotParticipantPtr = std::shared_ptr<IQuerySnapshotParticipant>;

}
