#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Processors/Executors/Runtime/V2/Pipeline/RemovalGroups.h>
#include <Processors/IProcessor.h>
#include <QueryPipeline/ReadProgressCallback.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>

#include <memory>

namespace DB
{

namespace Runtime::V2
{

class ExecutingPipeline
{
public:
    explicit ExecutingPipeline(std::shared_ptr<Processors> processors_);

    VectorWithMemoryTracking<ExecutingProcessor *> sinks();
    VectorWithMemoryTracking<ExecutingProcessor *> addProcessors(ExecutingProcessor & requester, const Processors & to_add);

    void submitForRemoval(const Processors & group);
    void recordAsFinished(const VectorWithMemoryTracking<IProcessor *> & finished);
    bool hasReadyForRemoval() const;
    Processors removeReady();

    void cancel(IProcessor::CancelReason reason);
    bool cancelled() const;
    IProcessor::CancelReason cancelReason() const;

    void finish();
    bool allProcessorsFinished() const;
    void reportReadProgress(ReadProgressCallback & callback);

    size_t size() const;
    String dump() const;

private:
    mutable Wyrd::Mutex mutex;
    std::shared_ptr<Processors> processors;
    UnorderedMapWithMemoryTracking<const IProcessor *, ExecutingProcessor> records;
    RemovalGroups removals;
    Wyrd::Atomic<IProcessor::CancelReason> cancel_reason = IProcessor::CancelReason::NotCancelled;
};

}

}
