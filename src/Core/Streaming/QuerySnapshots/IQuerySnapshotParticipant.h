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

    /// Adds a plan step to those that take part in snapshots.
    virtual void registerStep(const String & step_id, StepSnapshotFactoryPtr step_snapshot_factory) = 0;

    /// Adds a processor of the step to those that give a snapshot.
    virtual void registerProcessor(const String & step_id) = 0;

    /// Whether some processor is registered, so that a snapshot can be completed at all.
    virtual bool hasProcessors() = 0;

    /// A processor of the step gives what it saved for the snapshot.
    virtual void addProcessorSnapshot(const String & snapshot_id, const String & step_id, ProcessorSnapshotPtr snapshot) = 0;
};

using QuerySnapshotParticipantPtr = std::shared_ptr<IQuerySnapshotParticipant>;

}
