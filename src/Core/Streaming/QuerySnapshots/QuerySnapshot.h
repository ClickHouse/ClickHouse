#pragma once

#include <Common/MapWithMemoryTracking.h>

#include <base/types.h>

#include <memory>

namespace DB
{

/// What one processor of a step saved.
class IProcessorSnapshot
{
public:
    virtual ~IProcessorSnapshot() = default;
};

/// The state of one plan step in a snapshot.
class IStepSnapshot
{
public:
    virtual ~IStepSnapshot() = default;

    /// Takes in what one processor of the step saved.
    virtual void addProcessorSnapshot(std::shared_ptr<const IProcessorSnapshot> snapshot) = 0;

    /// Unites with a snapshot of the same step that another participant gave.
    virtual void mergeStepSnapshot(const IStepSnapshot & other) = 0;
};

/// Makes the empty snapshots of one plan step.
class IStepSnapshotFactory
{
public:
    virtual ~IStepSnapshotFactory() = default;

    /// Makes an empty snapshot of the step for one query snapshot.
    [[nodiscard]] virtual std::shared_ptr<IStepSnapshot> createStepSnapshot() const = 0;
};

/// The state of a query at one point of its input.
struct QuerySnapshot
{
    String id;
    MapWithMemoryTracking<String, std::shared_ptr<IStepSnapshot>> steps;
};

using ProcessorSnapshotPtr = std::shared_ptr<IProcessorSnapshot>;
using StepSnapshotPtr = std::shared_ptr<IStepSnapshot>;
using StepSnapshotFactoryPtr = std::shared_ptr<IStepSnapshotFactory>;
using StepSnapshots = MapWithMemoryTracking<String, StepSnapshotPtr>;
using QuerySnapshotPtr = std::shared_ptr<QuerySnapshot>;

}
