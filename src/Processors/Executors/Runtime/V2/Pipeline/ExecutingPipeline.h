#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Processors/Executors/Runtime/V2/Pipeline/PipelineWarden.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsLifecycle.h>
#include <Processors/IProcessor.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>

#include <memory>

namespace DB
{

namespace Runtime::V2
{

/// The processors under execution; the only place that adds, removes and cancels them.
class ExecutingPipeline
{
public:
    explicit ExecutingPipeline(std::shared_ptr<Processors> processors_);

    VectorWithMemoryTracking<ExecutingProcessor *> start();
    VectorWithMemoryTracking<ExecutingProcessor *> applyUpdate(ExecutingProcessor & requester, const IProcessor::PipelineUpdate & update);
    ExecutingProcessor & getRecord(const IProcessor & processor);
    void finish();

    void recordAsFinished(const VectorWithMemoryTracking<IProcessor *> & finished);
    [[nodiscard]] Processors removeFinished();

    void cancel(IProcessor::CancelReason reason);
    [[nodiscard]] IProcessor::CancelReason cancelReason() const;

    [[nodiscard]] size_t size() const;
    PipelineAccessor & createAccessor();

private:
    PipelineWarden warden;
    PipelineAccessor & accessor;

    /// Alive processors.
    std::shared_ptr<Processors> processors;
    UnorderedMapWithMemoryTracking<const IProcessor *, ExecutingProcessor> records;

    /// Synchronization for removed processors.
    ProcessorsLifecycle processors_lifecycle;

    /// Why the execution was cancelled, if it was.
    Wyrd::Atomic<IProcessor::CancelReason> cancel_reason = IProcessor::CancelReason::NotCancelled;
};

}

}
