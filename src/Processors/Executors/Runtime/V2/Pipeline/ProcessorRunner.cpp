#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorRunner.h>
#include <Processors/Port.h>
#include <Common/Exception.h>
#include <Common/Wyrd/Facade/Invariants.h>
#include <base/scope_guard.h>

#include <type_traits>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
    extern const int QUOTA_EXCEEDED;
    extern const int TOO_MANY_ROWS_OR_BYTES;
}

namespace Runtime::V2
{

namespace
{

bool canNameProcessor(const Exception & exception)
{
    return exception.code() != ErrorCodes::TOO_MANY_ROWS_OR_BYTES
        && exception.code() != ErrorCodes::QUOTA_EXCEEDED
        && exception.code() != ErrorCodes::QUERY_WAS_CANCELLED
        && exception.code() != ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT;
}

[[noreturn]] void rethrowWithProcessorName(const Exception & exception, const IProcessor & processor)
{
    if (!canNameProcessor(exception))
        throw;

    Exception named = exception; /// NOLINT
    named.addMessage("While executing " + processor.getName());
    throw named; /// NOLINT
}

}

void ProcessorRunner::runPrepare(ExecutingProcessor & picked)
{
    const auto pipeline_lock = pipeline.lockShared();

    pending_inputs.clear();
    pending_outputs.clear();

    {
        auto round_lock = picked.lockRound();
        picked.status.store(ExecutingProcessor::Status::Idle);
        if (prepareRound(picked, std::move(round_lock)))
            strategy_order.addRunnable(picked, ExecutionStrategy::Origin::Picked);
    }

    while (!pending_outputs.empty() || !pending_inputs.empty())
    {
        while (!pending_outputs.empty())
        {
            OutputPort * upstream = pending_outputs.back();
            pending_outputs.pop_back();
            visitNeighbour(*upstream);
        }

        while (!pending_inputs.empty())
        {
            InputPort * downstream = pending_inputs.back();
            pending_inputs.pop_back();
            visitNeighbour(*downstream);
        }
    }
}

void ProcessorRunner::runWork(ExecutingProcessor & picked)
{
    IProcessor & processor = *picked.processor;

    profiler.startTask(worker_id, processor);
    SCOPE_EXIT({ profiler.finishTask(worker_id, processor); });

    try
    {
        processor.work();
        reportReadProgress(options, processor);
    }
    catch (Exception & exception)
    {
        rethrowWithProcessorName(exception, processor);
    }
}

void ProcessorRunner::runSpill(ExecutingProcessor & picked)
{
    IProcessor & processor = *picked.processor;

    profiler.startTask(worker_id, processor);
    SCOPE_EXIT({ profiler.finishTask(worker_id, processor); });

    try
    {
        spiller.spill(processor);
    }
    catch (Exception & exception)
    {
        rethrowWithProcessorName(exception, processor);
    }
}

void ProcessorRunner::runAsyncReady(ExecutingProcessor & picked)
{
    picked.processor->onAsyncJobReady();
    picked.status.store(ExecutingProcessor::Status::Work);
}

void ProcessorRunner::runUpdatePipeline(ExecutingProcessor & picked)
{
    const auto pipeline_lock = pipeline.lockUnique();

    IProcessor & processor = *picked.processor;
    processor.updatePipeline(update);

    /// TODO: move to callers (do that in processor implementations).
    for (const auto & added : update.to_add)
        if (!added->getQueryPlanStep())
            added->inheritQueryPlanStepFromParent(processor, processor.getQueryPlanStepGroup());

    if (!update.to_remove.empty())
    {
        pipeline.submitForRemoval(update.to_remove);
    }

    if (!update.to_add.empty())
    {
        spiller.addProcessors(update.to_add);
        auto added_processors = pipeline.addProcessors(picked, update.to_add);
        for (auto * added_processor : added_processors)
            notifyOwner(*added_processor);
    }

    update = {};
}

template <class PortT>
void ProcessorRunner::visitNeighbour(PortT & neighbour)
{
    ExecutingProcessor & owner = neighbour.getRoundUpdatesChannel().getOwner();
    if (owner.status.load() == ExecutingProcessor::Status::Finished)
        return;

    auto round_lock = owner.lockRound();
    owner.incoming_updates.push(neighbour);

    switch (owner.status.load())
    {
        case ExecutingProcessor::Status::Idle:
            if (prepareRound(owner, std::move(round_lock)))
                strategy_order.addRunnable(owner, std::is_same_v<PortT, InputPort> ? ExecutionStrategy::Origin::Downstream : ExecutionStrategy::Origin::Upstream);
            return;
        case ExecutingProcessor::Status::Prepare:
        case ExecutingProcessor::Status::Work:
        case ExecutingProcessor::Status::Spill:
        case ExecutingProcessor::Status::Async:
        case ExecutingProcessor::Status::AsyncReady:
        case ExecutingProcessor::Status::UpdatePipeline:
            owner.processor->onUpdatePorts();
            return;
        case ExecutingProcessor::Status::Finished:
            return;
    }
}

void ProcessorRunner::notifyOwner(ExecutingProcessor & owner)
{
    auto round_lock = owner.lockRound();
    switch (owner.status.load())
    {
        case ExecutingProcessor::Status::Idle:
            owner.status.store(ExecutingProcessor::Status::Prepare);
            strategy_order.addRunnable(owner, ExecutionStrategy::Origin::Upstream);
            return;
        case ExecutingProcessor::Status::Prepare:
        case ExecutingProcessor::Status::Work:
        case ExecutingProcessor::Status::Spill:
        case ExecutingProcessor::Status::Async:
        case ExecutingProcessor::Status::AsyncReady:
        case ExecutingProcessor::Status::UpdatePipeline:
            owner.processor->onUpdatePorts();
            return;
        case ExecutingProcessor::Status::Finished:
            return;
    }
}

bool ProcessorRunner::prepareRound(ExecutingProcessor & owner, std::unique_lock<Wyrd::Mutex>)
{
    IProcessor & processor = *owner.processor;

    owner.incoming_updates.drain(hint_inputs, hint_outputs);
    const auto last_status = owner.last_status;
    const auto new_status = processor.prepare(hint_inputs, hint_outputs);
    owner.last_status = new_status;
    profiler.recordInputWait(processor, last_status == IProcessor::Status::NeedData, new_status == IProcessor::Status::NeedData);
    profiler.recordOutputWait(processor, last_status == IProcessor::Status::PortFull, new_status == IProcessor::Status::PortFull);

    owner.round_updates.drain(changed_inputs, changed_outputs);
    for (auto * output : changed_outputs)
        pending_inputs.push_back(&output->getInputPort());
    for (auto * input : changed_inputs)
        pending_outputs.push_back(&input->getOutputPort());

    switch (new_status)
    {
        case IProcessor::Status::NeedData:
        case IProcessor::Status::PortFull:
            return false;

        case IProcessor::Status::Finished:
            owner.status.store(ExecutingProcessor::Status::Finished);
            finished_processors.push_back(&processor);
            return false;

        case IProcessor::Status::Ready:
            if (spiller.shouldSpill(processor))
                owner.status.store(ExecutingProcessor::Status::Spill);
            else
                owner.status.store(ExecutingProcessor::Status::Work);
            return true;

        case IProcessor::Status::Async:
        {
#if defined(OS_LINUX) || defined(OS_DARWIN)
            auto [fd, events, timeout_ms] = processor.scheduleForEvent();
            owner.status.store(ExecutingProcessor::Status::Async);
            poll_requests.push_back(PollRequest{.processor = &owner, .fd = fd, .events = events, .timeout_ms = timeout_ms});
            return false;
#else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Asynchronous processors are not supported on this platform");
#endif
        }

        case IProcessor::Status::UpdatePipeline:
            owner.status.store(ExecutingProcessor::Status::UpdatePipeline);
            return true;
    }
}

ProcessorRunner::ProcessorRunner(ExecutingPipeline & pipeline_, ProcessorsProfiler & profiler_, ProcessorsSpiller & spiller_, const ExecutionOptions & options_, size_t worker_id_)
    : pipeline(pipeline_)
    , profiler(profiler_)
    , spiller(spiller_)
    , options(options_)
    , worker_id(worker_id_)
{
}

void ProcessorRunner::run(ExecutingProcessor & picked)
{
    strategy_order.startRun(picked);
    poll_requests.clear();
    finished_processors.clear();

    switch (picked.status.load())
    {
        case ExecutingProcessor::Status::Prepare:
            runPrepare(picked);
            break;
        case ExecutingProcessor::Status::Work:
            runWork(picked);
            runPrepare(picked);
            break;
        case ExecutingProcessor::Status::Spill:
            runSpill(picked);
            runPrepare(picked);
            break;
        case ExecutingProcessor::Status::AsyncReady:
            runAsyncReady(picked);
            runWork(picked);
            runPrepare(picked);
            break;
        case ExecutingProcessor::Status::UpdatePipeline:
            runUpdatePipeline(picked);
            runPrepare(picked);
            break;
        case ExecutingProcessor::Status::Idle:
        case ExecutingProcessor::Status::Async:
        case ExecutingProcessor::Status::Finished:
            Wyrd::abort("Processor {} was picked while not scheduled", picked.processor->getName());
    }

    /// TODO: On external spilling request we need to trigger spilling for idle processors.

    strategy_order.chooseRunOrder(runnable);
}

const VectorWithMemoryTracking<ExecutingProcessor *> & ProcessorRunner::getRunnable() const
{
    return runnable;
}

const VectorWithMemoryTracking<PollRequest> & ProcessorRunner::getPollRequests() const
{
    return poll_requests;
}

const VectorWithMemoryTracking<IProcessor *> & ProcessorRunner::getFinishedProcessors() const
{
    return finished_processors;
}

}

}
