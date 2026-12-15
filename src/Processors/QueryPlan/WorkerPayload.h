#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <memory>


namespace DB
{

struct DistributedQueryTask;

/// Data that the tasks of one stage share on one worker, sent once per worker with those tasks: a named list of
/// blobs. A blob is shared by pointer, so the coordinator keeps one copy of a blob that the payloads of several
/// workers hold, and copies it only when it writes a batch.
struct WorkerPayload
{
    String name;
    VectorWithMemoryTracking<std::shared_ptr<const String>> blobs;
};

using WorkerPayloads = VectorWithMemoryTracking<WorkerPayload>;
using WorkerPayloadsPtr = std::shared_ptr<const WorkerPayloads>;

/// Builds the payloads of a stage on one worker when the tasks of the stage are dispatched. A plan step that needs
/// data per worker registers one in its `DistributedQueryStage`.
struct IWorkerPayloadBuilder
{
    virtual ~IWorkerPayloadBuilder() = default;

    /// `tasks` are the tasks of the stage that run on one worker, as they are sent: the builder may replace their
    /// parameters, but not those of the stage, which the other workers' tasks are copied from. Appends to `payloads`.
    /// With local execution, all tasks of the stage are one worker.
    virtual void build(const VectorWithMemoryTracking<DistributedQueryTask *> & tasks, WorkerPayloads & payloads) const = 0;
};

using WorkerPayloadBuilderPtr = std::shared_ptr<const IWorkerPayloadBuilder>;

/// The payload named `name` of `payloads`, or null.
inline const WorkerPayload * findWorkerPayload(const WorkerPayloads * payloads, const String & name)
{
    if (!payloads)
        return nullptr;
    for (const auto & payload : *payloads)
        if (payload.name == name)
            return &payload;
    return nullptr;
}

}
