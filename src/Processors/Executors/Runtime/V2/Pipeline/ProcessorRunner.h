#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/PollRequest.h>
#include <Processors/Executors/Runtime/V2/ExecutionOptions.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingPipeline.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ExecutionStrategy.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsProfiler.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorsSpiller.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Mutex.h>

#include <mutex>

namespace DB
{

namespace Runtime::V2
{

class ProcessorRunner
{
    /// Processor syscalls.
    void runPrepare(ExecutingProcessor & picked);
    void runWork(ExecutingProcessor & picked);
    void runSpill(ExecutingProcessor & picked);
    void runAsyncReady(ExecutingProcessor & picked);
    void runUpdatePipeline(ExecutingProcessor & picked);

    /// Helper methods.
    template <class PortT>
    void visitNeighbour(PortT & neighbour);
    void notifyOwner(ExecutingProcessor & owner);
    bool prepareRound(ExecutingProcessor & owner, std::unique_lock<Wyrd::Mutex> round_lock);

public:
    ProcessorRunner(ExecutingPipeline & pipeline_, ProcessorsProfiler & profiler_, ProcessorsSpiller & spiller_, const ExecutionOptions & options_, size_t worker_id_);

    void run(ExecutingProcessor & picked);
    [[nodiscard]] const VectorWithMemoryTracking<ExecutingProcessor *> & getRunnable() const;
    [[nodiscard]] const VectorWithMemoryTracking<PollRequest> & getPollRequests() const;
    [[nodiscard]] const VectorWithMemoryTracking<IProcessor *> & getFinishedProcessors() const;

private:
    ExecutingPipeline & pipeline;
    ProcessorsProfiler & profiler;
    ProcessorsSpiller & spiller;
    const ExecutionOptions & options;
    const size_t worker_id;

    /// Graph prepare temporary data.
    ExecutionStrategy strategy_order;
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
