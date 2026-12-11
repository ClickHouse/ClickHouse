#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingProcessor.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsLifecycle.h>
#include <Processors/IProcessor.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/SharedMutex.h>

#include <memory>
#include <mutex>
#include <shared_mutex>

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

    [[nodiscard]] std::shared_lock<Wyrd::SharedMutex> lockShared() const;
    [[nodiscard]] std::unique_lock<Wyrd::SharedMutex> lockUnique();

private:
    mutable Wyrd::SharedMutex mutex;

    /// Alive processors of the query.
    std::shared_ptr<Processors> processors;
    UnorderedMapWithMemoryTracking<const IProcessor *, ExecutingProcessor> records;

    /// Synchronization for removed processors.
    ProcessorsLifecycle processors_lifecycle;

    /// Why the execution was cancelled, if it was.
    Wyrd::Atomic<IProcessor::CancelReason> cancel_reason = IProcessor::CancelReason::NotCancelled;
};

}

}
