#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/PollRequest.h>
#include <Processors/Executors/Runtime/V2/ExecutionOptions.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingPipeline.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsProfiler.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsSpiller.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Mutex.h>

#include <mutex>

namespace DB
{

namespace Runtime::V2
{

/// Executes one step of a processor and finds what has to be executed after it.
class ProcessorRunner
{
    /// Processor syscalls.
    void runPrepare(ExecutingProcessor & target);
    void runWork(ExecutingProcessor & target);
    void runSpill(ExecutingProcessor & target);
    void runAsyncReady(ExecutingProcessor & target);
    void runUpdatePipeline(ExecutingProcessor & target);

    /// Helper methods.
    template <class PortT>
    void visitNeighbour(PortT & neighbour);
    void notifyOwner(ExecutingProcessor & owner);
    bool prepareRound(ExecutingProcessor & owner, std::unique_lock<Wyrd::Mutex> round_lock);
    [[nodiscard]] std::unique_lock<Wyrd::Mutex> lockRound(ExecutingProcessor & owner) const;

public:
    ProcessorRunner(ExecutingPipeline & pipeline_, ProcessorsProfiler & profiler_, ProcessorsSpiller & spiller_, const ExecutionOptions & options_, size_t worker_id_, size_t max_workers_);

    void run(ExecutingProcessor & target);
    [[nodiscard]] const VectorWithMemoryTracking<ExecutingProcessor *> & getRunnable() const;
    [[nodiscard]] const VectorWithMemoryTracking<PollRequest> & getPollRequests() const;
    [[nodiscard]] const VectorWithMemoryTracking<IProcessor *> & getFinishedProcessors() const;

private:
    ExecutingPipeline & pipeline;
    PipelineAccessor & accessor;
    ProcessorsProfiler & profiler;
    ProcessorsSpiller & spiller;
    const ExecutionOptions & options;
    const size_t worker_id;
    const size_t max_workers;

    /// Graph prepare temporary data.
    VectorWithMemoryTracking<ExecutingProcessor *> runnable;
    VectorWithMemoryTracking<PollRequest> poll_requests;
    VectorWithMemoryTracking<IProcessor *> finished_processors;
    VectorWithMemoryTracking<InputPort *> pending_inputs;
    VectorWithMemoryTracking<OutputPort *> pending_outputs;

    /// Single processor prepare temporary data.
    IProcessor::UpdatedInputPorts hint_inputs;
    IProcessor::UpdatedOutputPorts hint_outputs;
    IProcessor::UpdatedInputPorts changed_inputs;
    IProcessor::UpdatedOutputPorts changed_outputs;
    IProcessor::PipelineUpdate update;
};

}

}
