#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsLifecycle.h>
#include <Processors/IProcessor.h>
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
    [[nodiscard]] bool hasReadyForRemoval() const;
    [[nodiscard]] Processors removeReady();

    void cancel(IProcessor::CancelReason reason);
    [[nodiscard]] bool cancelled() const;
    [[nodiscard]] IProcessor::CancelReason cancelReason() const;

    void finish();
    [[nodiscard]] bool allProcessorsFinished() const;

    [[nodiscard]] size_t size() const;
    [[nodiscard]] String dump() const;

private:
    mutable Wyrd::Mutex mutex;
    std::shared_ptr<Processors> processors;
    UnorderedMapWithMemoryTracking<const IProcessor *, ExecutingProcessor> records;
    ProcessorsLifecycle processors_lifecycle;
    Wyrd::Atomic<IProcessor::CancelReason> cancel_reason = IProcessor::CancelReason::NotCancelled;
};

}

}
