#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorRunner.h>
#include <Processors/Port.h>
#include <Common/Exception.h>
#include <Common/Wyrd/Facade/Invariants.h>
#include <base/scope_guard.h>

#include <mutex>
#include <shared_mutex>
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

void setStage(ExecutingProcessor & owner, ExecutingProcessor::Stage stage)
{
    if (owner.stage.load() != stage)
        owner.stage.store(stage);
}

}

void ProcessorRunner::runPrepare(ExecutingProcessor & target)
{
    const std::shared_lock lock(accessor);

    pending_inputs.clear();
    pending_outputs.clear();

    bool is_runnable = false;
    {
        auto round_lock = lockRound(target);
        is_runnable = prepareRound(target, std::move(round_lock));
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

    if (is_runnable)
        runnable.push_back(&target);
}

void ProcessorRunner::runWork(ExecutingProcessor & target)
{
    IProcessor & processor = *target.processor;

    profiler.startTask(worker_id, processor);
    SCOPE_EXIT({ profiler.finishTask(worker_id, processor); });

    try
    {
        processor.work();
        spiller.updateReclaimable(processor);
        reportReadProgress(options, processor);
    }
    catch (Exception & exception)
    {
        rethrowWithProcessorName(exception, processor);
    }
}

void ProcessorRunner::runSpill(ExecutingProcessor & target)
{
    IProcessor & processor = *target.processor;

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

void ProcessorRunner::runAsyncReady(ExecutingProcessor & target)
{
    target.processor->onAsyncJobReady();
    target.stage.store(ExecutingProcessor::Stage::Work);
}

void ProcessorRunner::runUpdatePipeline(ExecutingProcessor & target)
{
    const std::unique_lock lock(accessor);

    IProcessor & processor = *target.processor;
    processor.updatePipeline(update);

    /// TODO: move to callers (do that in processor implementations).
    for (const auto & added : update.to_add)
        if (!added->getQueryPlanStep())
            added->inheritQueryPlanStepFromParent(processor, processor.getQueryPlanStepGroup());

    spiller.registerProcessors(update.to_add);
    const auto added_processors = pipeline.applyUpdate(target, update);
    for (auto * added_processor : added_processors)
        notifyOwner(*added_processor);

    update = {};
}

template <class PortT>
void ProcessorRunner::visitNeighbour(PortT & neighbour)
{
    ExecutingProcessor & owner = neighbour.getUpdatesChannel().getOwner();
    if (owner.stage.load() == ExecutingProcessor::Stage::Finished)
        return;

    auto round_lock = lockRound(owner);
    owner.incoming_updates.push(neighbour);

    switch (owner.stage.load())
    {
        case ExecutingProcessor::Stage::Idle:
            if (prepareRound(owner, std::move(round_lock)))
                runnable.push_back(&owner);
            return;
        case ExecutingProcessor::Stage::Prepare:
        case ExecutingProcessor::Stage::Work:
        case ExecutingProcessor::Stage::Spill:
        case ExecutingProcessor::Stage::Async:
        case ExecutingProcessor::Stage::AsyncReady:
        case ExecutingProcessor::Stage::UpdatePipeline:
            owner.processor->onUpdatePorts();
            return;
        case ExecutingProcessor::Stage::Finished:
            return;
    }
}

void ProcessorRunner::notifyOwner(ExecutingProcessor & owner)
{
    auto round_lock = lockRound(owner);
    switch (owner.stage.load())
    {
        case ExecutingProcessor::Stage::Idle:
            owner.stage.store(ExecutingProcessor::Stage::Prepare);
            runnable.push_back(&owner);
            return;
        case ExecutingProcessor::Stage::Prepare:
        case ExecutingProcessor::Stage::Work:
        case ExecutingProcessor::Stage::Spill:
        case ExecutingProcessor::Stage::Async:
        case ExecutingProcessor::Stage::AsyncReady:
        case ExecutingProcessor::Stage::UpdatePipeline:
            owner.processor->onUpdatePorts();
            return;
        case ExecutingProcessor::Stage::Finished:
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
        {
            if (spiller.shouldSpill(processor))
            {
                setStage(owner, ExecutingProcessor::Stage::Spill);
                return true;
            }
            else
            {
                setStage(owner, ExecutingProcessor::Stage::Idle);
                return false;
            }
        }
        case IProcessor::Status::Finished:
        {
            setStage(owner, ExecutingProcessor::Stage::Finished);
            finished_processors.push_back(&processor);
            return false;
        }
        case IProcessor::Status::Ready:
        {
            if (spiller.shouldSpill(processor))
                setStage(owner, ExecutingProcessor::Stage::Spill);
            else
                setStage(owner, ExecutingProcessor::Stage::Work);
            return true;
        }
        case IProcessor::Status::Async:
        {
#if defined(OS_LINUX) || defined(OS_DARWIN)
            auto [fd, events, timeout_ms] = processor.scheduleForEvent();
            setStage(owner, ExecutingProcessor::Stage::Async);
            poll_requests.push_back(PollRequest{.processor = &owner, .fd = fd, .events = events, .timeout_ms = timeout_ms});
            return false;
#else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Asynchronous processors are not supported on this platform");
#endif
        }

        case IProcessor::Status::UpdatePipeline:
            setStage(owner, ExecutingProcessor::Stage::UpdatePipeline);
            return true;
    }
}

std::unique_lock<Wyrd::Mutex> ProcessorRunner::lockRound(ExecutingProcessor & owner) const
{
    if (max_workers == 1)
        return std::unique_lock(owner.round_mutex, std::defer_lock);
    else
        return std::unique_lock(owner.round_mutex);
}

ProcessorRunner::ProcessorRunner(ExecutingPipeline & pipeline_, ProcessorsProfiler & profiler_, ProcessorsSpiller & spiller_, const ExecutionOptions & options_, size_t worker_id_, size_t max_workers_)
    : pipeline(pipeline_)
    , accessor(pipeline.createAccessor())
    , profiler(profiler_)
    , spiller(spiller_)
    , options(options_)
    , worker_id(worker_id_)
    , max_workers(max_workers_)
{
}

void ProcessorRunner::run(ExecutingProcessor & target)
{
    runnable.clear();
    poll_requests.clear();
    finished_processors.clear();

    switch (target.stage.load())
    {
        case ExecutingProcessor::Stage::Prepare:
            runPrepare(target);
            break;
        case ExecutingProcessor::Stage::Work:
            runWork(target);
            runPrepare(target);
            break;
        case ExecutingProcessor::Stage::Spill:
            runSpill(target);
            runPrepare(target);
            break;
        case ExecutingProcessor::Stage::AsyncReady:
            runAsyncReady(target);
            runWork(target);
            runPrepare(target);
            break;
        case ExecutingProcessor::Stage::UpdatePipeline:
            runUpdatePipeline(target);
            runPrepare(target);
            break;
        case ExecutingProcessor::Stage::Idle:
        case ExecutingProcessor::Stage::Async:
        case ExecutingProcessor::Stage::Finished:
            Wyrd::abort("Processor {} is run while not scheduled", target.processor->getName());
    }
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
