#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingPipeline.h>
#include <Processors/Port.h>
#include <QueryPipeline/printPipeline.h>
#include <IO/WriteBufferFromString.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Invariants.h>
#include <Common/Wyrd/Facade/SpinWait.h>

#include <fmt/format.h>

#include <algorithm>

namespace DB
{

namespace Runtime::V2
{

namespace
{

using Records = UnorderedMapWithMemoryTracking<const IProcessor *, ExecutingProcessor>;

void checkNeighbourIsKnown(const Records & records, const ExecutingProcessor & executing, const Port & connected_port, const char * found_as)
{
    const IProcessor * to = &connected_port.getProcessor();
    if (!records.contains(to))
        Wyrd::abort(
            "Processor {} was found as {} for processor {}, but not found in list of processors",
            to->getUniqID(),
            found_as,
            executing.processor->getUniqID());
}

void checkNeighboursHaveChannels(ExecutingProcessor & executing)
{
    for (auto & input : executing.processor->getInputs())
        if (input.isConnected() && !input.getOutputPort().getRoundUpdatesChannel().isConnected())
            Wyrd::abort("Processor {} got a connected output port from a pipeline update of another processor", input.getOutputPort().getProcessor().getUniqID());

    for (auto & output : executing.processor->getOutputs())
        if (output.isConnected() && !output.getInputPort().getRoundUpdatesChannel().isConnected())
            Wyrd::abort("Processor {} got a connected input port from a pipeline update of another processor", output.getInputPort().getProcessor().getUniqID());
}

void checkConnectedOnlyInsideGroup(const Processors & group)
{
    UnorderedSetWithMemoryTracking<const IProcessor *> members;
    for (const auto & processor : group)
        members.insert(processor.get());

    auto check = [&](const IProcessor & processor, const IProcessor & neighbour)
    {
        if (!members.contains(&neighbour))
            Wyrd::abort(
                "Cannot remove processor {}: it is still connected to {}, which stays in the pipeline",
                processor.getName(),
                neighbour.getName());
    };

    for (const auto & processor : group)
    {
        for (const auto & input : processor->getInputs())
            if (input.isConnected())
                check(*processor, input.getOutputPort().getProcessor());

        for (const auto & output : processor->getOutputs())
            if (output.isConnected())
                check(*processor, output.getInputPort().getProcessor());
    }
}

ExecutingProcessor & addRecord(Records & records, Processors::iterator position)
{
    IProcessor * processor = position->get();
    auto [it, inserted] = records.try_emplace(processor);
    if (!inserted)
        Wyrd::abort("Processor {} was already added to pipeline", processor->getName());

    it->second.setProcessor(*processor);
    it->second.position = position;
    return it->second;
}

void connectPorts(const Records & records, ExecutingProcessor & executing)
{
    for (auto & input : executing.processor->getInputs())
    {
        if (!input.isConnected() || input.getRoundUpdatesChannel().isConnected())
            continue;

        checkNeighbourIsKnown(records, executing, input.getOutputPort(), "input");
        input.getRoundUpdatesChannel().connect(executing, input);
        executing.incoming_updates.push(input);
    }

    for (auto & output : executing.processor->getOutputs())
    {
        if (!output.isConnected() || output.getRoundUpdatesChannel().isConnected())
            continue;

        checkNeighbourIsKnown(records, executing, output.getInputPort(), "output");
        output.getRoundUpdatesChannel().connect(executing, output);
        executing.incoming_updates.push(output);
    }
}

void disconnectPorts(IProcessor & processor)
{
    for (auto & input : processor.getInputs())
        input.getRoundUpdatesChannel().disconnect();

    for (auto & output : processor.getOutputs())
        output.getRoundUpdatesChannel().disconnect();
}

}

ExecutingPipeline::ExecutingPipeline(std::shared_ptr<Processors> processors_)
    : processors(std::move(processors_))
{
    Wyrd::setName(mutex, "pipeline.mutex");
    Wyrd::setName(cancel_reason, "pipeline.cancel_reason");

    for (auto position = processors->begin(); position != processors->end(); ++position)
        addRecord(records, position);

    for (const auto & processor : *processors)
        connectPorts(records, records.at(processor.get()));
}

VectorWithMemoryTracking<ExecutingProcessor *> ExecutingPipeline::sinks()
{
    const auto lock = lockShared();

    VectorWithMemoryTracking<ExecutingProcessor *> result;
    for (const auto & processor : *processors)
    {
        const bool has_connected_output = std::ranges::any_of(processor->getOutputs(), [](const OutputPort & output) { return output.isConnected(); });
        if (!has_connected_output)
            result.push_back(&records.at(processor.get()));
    }

    std::ranges::reverse(result);
    return result;
}

VectorWithMemoryTracking<ExecutingProcessor *> ExecutingPipeline::addProcessors(ExecutingProcessor & requester, const Processors & to_add)
{
    VectorWithMemoryTracking<ExecutingProcessor *> added;
    for (auto position = processors->insert(processors->end(), to_add.begin(), to_add.end()); position != processors->end(); ++position)
        added.push_back(&addRecord(records, position));

    const auto reason = cancel_reason.load();
    if (reason != IProcessor::CancelReason::NotCancelled)
        for (const auto & processor : to_add)
            processor->cancel(reason);

    connectPorts(records, requester);
    for (auto * executing : added)
        connectPorts(records, *executing);

    checkNeighboursHaveChannels(requester);
    for (auto * executing : added)
        checkNeighboursHaveChannels(*executing);

    return added;
}

void ExecutingPipeline::submitForRemoval(const Processors & group)
{
    processors_lifecycle.submitForRemoval(group);
}

void ExecutingPipeline::recordAsFinished(const VectorWithMemoryTracking<IProcessor *> & finished)
{
    processors_lifecycle.markFinished(finished);
}

bool ExecutingPipeline::hasReadyForRemoval() const
{
    return processors_lifecycle.hasReadyForRemoval();
}

Processors ExecutingPipeline::removeReady()
{
    const auto lock = lockUnique();

    Processors ready = processors_lifecycle.takeReadyForRemoval();
    checkConnectedOnlyInsideGroup(ready);

    for (const auto & processor : ready)
    {
        auto it = records.find(processor.get());
        if (it == records.end())
            Wyrd::abort("Processor {} submitted for removal does not exist in pipeline", processor->getName());

        if (it->second.status.load() != ExecutingProcessor::Status::Finished)
            Wyrd::abort("Trying to remove not finished processor {}", processor->getName());

        disconnectPorts(*processor);
        processors->erase(it->second.position);
        records.erase(it);
    }

    return ready;
}

void ExecutingPipeline::cancel(IProcessor::CancelReason reason)
{
    Wyrd::SpinWait spin_wait;
    auto current = cancel_reason.load();
    while (current == IProcessor::CancelReason::NotCancelled || (current == IProcessor::CancelReason::PartialResult && reason != IProcessor::CancelReason::PartialResult))
    {
        if (cancel_reason.compare_exchange_weak(current, reason))
            break;

        spin_wait.spin();
    }

    const auto lock = lockUnique();
    for (const auto & processor : *processors)
        processor->cancel(cancel_reason.load());
}

bool ExecutingPipeline::cancelled() const
{
    const auto reason = cancel_reason.load();
    return reason != IProcessor::CancelReason::NotCancelled && reason != IProcessor::CancelReason::PartialResult;
}

IProcessor::CancelReason ExecutingPipeline::cancelReason() const
{
    return cancel_reason.load();
}

void ExecutingPipeline::finish()
{
    const auto lock = lockShared();
    for (const auto & processor : *processors)
        processor->onPipelineFinished();
}

bool ExecutingPipeline::allProcessorsFinished() const
{
    const auto lock = lockShared();
    return processors_lifecycle.finishedCount() == processors->size();
}

size_t ExecutingPipeline::size() const
{
    const auto lock = lockShared();
    return processors->size();
}

String ExecutingPipeline::dump() const
{
    const auto lock = lockShared();

    VectorWithMemoryTracking<std::optional<IProcessor::Status>> statuses;
    statuses.reserve(processors->size());

    for (const auto & processor : *processors)
        statuses.emplace_back(records.at(processor.get()).last_status);

    WriteBufferFromOwnString out;
    printPipeline(*processors, statuses, out);
    out.finalize();

    return out.str();
}

std::shared_lock<Wyrd::SharedMutex> ExecutingPipeline::lockShared() const
{
    return std::shared_lock(mutex);
}

std::unique_lock<Wyrd::SharedMutex> ExecutingPipeline::lockUnique()
{
    return std::unique_lock(mutex);
}

}

}
