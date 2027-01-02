#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingPipeline.h>
#include <Processors/Port.h>
#include <QueryPipeline/printPipeline.h>
#include <IO/WriteBufferFromString.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Invariants.h>
#include <Common/Wyrd/Facade/SpinWait.h>
#include <base/defines.h>

#include <fmt/format.h>

#include <algorithm>
#include <mutex>

namespace DB
{

namespace Runtime::V2
{

namespace
{

using Records = UnorderedMapWithMemoryTracking<const IProcessor *, ExecutingProcessor>;

#if defined(DEBUG_OR_SANITIZER_BUILD)
constexpr bool checks_enabled = true;
#else
constexpr bool checks_enabled = false;
#endif

void checkNeighbourIsKnown(const Records & records, const ExecutingProcessor & executing, const Port & connected_port, const char * found_as)
{
    if constexpr (checks_enabled)
    {
        const IProcessor * to = &connected_port.getProcessor();
        if (!records.contains(to))
            Wyrd::abort(
                "Processor {} was found as {} for processor {}, but not found in list of processors",
                to->getUniqID(),
                found_as,
                executing.processor->getUniqID());
    }
}

void checkNeighboursHaveChannels(ExecutingProcessor & executing)
{
    if constexpr (checks_enabled)
    {
        for (auto & input : executing.processor->getInputs())
            if (input.isConnected() && !input.getOutputPort().getUpdatesChannel().isConnected())
                Wyrd::abort("Processor {} got a connected output port from a pipeline update of another processor", input.getOutputPort().getProcessor().getUniqID());

        for (auto & output : executing.processor->getOutputs())
            if (output.isConnected() && !output.getInputPort().getUpdatesChannel().isConnected())
                Wyrd::abort("Processor {} got a connected input port from a pipeline update of another processor", output.getInputPort().getProcessor().getUniqID());
    }
}

void checkConnectedOnlyInsideGroup(const Processors & group)
{
    if constexpr (checks_enabled)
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
}

ExecutingProcessor & addRecord(Records & records, Processors::iterator position)
{
    IProcessor * processor = position->get();
    auto [it, inserted] = records.try_emplace(processor);
    if (!inserted)
        Wyrd::abort("Processor {} was already added to pipeline", processor->getName());

    ExecutingProcessor & record = it->second;
    record.processor = processor;
    record.position = position;
    Wyrd::setName(record.round_mutex, "processor[{}].round_mutex", processor->getUniqID());
    Wyrd::setName(record.stage, "processor[{}].stage", processor->getUniqID());
    return record;
}

void connectPorts(const Records & records, ExecutingProcessor & executing)
{
    for (auto & input : executing.processor->getInputs())
    {
        if (!input.isConnected() || input.getUpdatesChannel().isConnected())
            continue;

        checkNeighbourIsKnown(records, executing, input.getOutputPort(), "input");
        input.getUpdatesChannel().connect(executing, input);
        executing.incoming_updates.push(input);
    }

    for (auto & output : executing.processor->getOutputs())
    {
        if (!output.isConnected() || output.getUpdatesChannel().isConnected())
            continue;

        checkNeighbourIsKnown(records, executing, output.getInputPort(), "output");
        output.getUpdatesChannel().connect(executing, output);
        executing.incoming_updates.push(output);
    }
}

void disconnectPorts(IProcessor & processor)
{
    for (auto & input : processor.getInputs())
        input.getUpdatesChannel().disconnect();

    for (auto & output : processor.getOutputs())
        output.getUpdatesChannel().disconnect();
}

String dumpPipeline(const Processors & processors, const Records & records)
{
    VectorWithMemoryTracking<std::optional<IProcessor::Status>> statuses;
    statuses.reserve(processors.size());

    for (const auto & processor : processors)
        statuses.emplace_back(records.at(processor.get()).last_status);

    WriteBufferFromOwnString out;
    printPipeline(processors, statuses, out);
    out.finalize();

    return out.str();
}

}

ExecutingPipeline::ExecutingPipeline(std::shared_ptr<Processors> processors_)
    : accessor(warden.createAccessor())
    , processors(std::move(processors_))
{
    Wyrd::setName(cancel_reason, "pipeline.cancel_reason");

    for (auto position = processors->begin(); position != processors->end(); ++position)
        addRecord(records, position);

    for (const auto & processor : *processors)
        connectPorts(records, records.at(processor.get()));
}

VectorWithMemoryTracking<ExecutingProcessor *> ExecutingPipeline::start()
{
    const std::unique_lock lock(accessor);

    VectorWithMemoryTracking<ExecutingProcessor *> sinks;
    for (const auto & processor : *processors)
    {
        const bool has_connected_output = std::ranges::any_of(processor->getOutputs(), [](const OutputPort & output) { return output.isConnected(); });
        if (!has_connected_output)
            sinks.push_back(&records.at(processor.get()));
    }

    for (auto * sink : sinks)
        sink->stage.store(ExecutingProcessor::Stage::Prepare);

    return sinks;
}

VectorWithMemoryTracking<ExecutingProcessor *> ExecutingPipeline::applyUpdate(ExecutingProcessor & requester, const IProcessor::PipelineUpdate & update)
{
    if (!update.to_remove.empty())
        processors_lifecycle.submitForRemoval(update.to_remove);

    VectorWithMemoryTracking<ExecutingProcessor *> added;
    if (update.to_add.empty())
        return added;

    for (auto position = processors->insert(processors->end(), update.to_add.begin(), update.to_add.end()); position != processors->end(); ++position)
        added.push_back(&addRecord(records, position));

    connectPorts(records, requester);
    for (auto * executing : added)
        connectPorts(records, *executing);

    checkNeighboursHaveChannels(requester);
    for (auto * executing : added)
        checkNeighboursHaveChannels(*executing);

    const auto reason = cancel_reason.load();
    if (reason != IProcessor::CancelReason::NotCancelled)
        for (const auto & processor : update.to_add)
            processor->cancel(reason);

    return added;
}

ExecutingProcessor & ExecutingPipeline::getRecord(const IProcessor & processor)
{
    auto it = records.find(&processor);
    if (it == records.end())
        Wyrd::abort("Processor {} does not exist in pipeline", processor.getName());

    return it->second;
}

void ExecutingPipeline::recordAsFinished(const VectorWithMemoryTracking<IProcessor *> & finished)
{
    processors_lifecycle.markFinished(finished);
}

Processors ExecutingPipeline::removeFinished()
{
    if (!processors_lifecycle.hasReadyForRemoval())
        return {};

    const std::unique_lock lock(accessor);

    Processors ready = processors_lifecycle.takeReadyForRemoval();
    checkConnectedOnlyInsideGroup(ready);

    for (const auto & processor : ready)
    {
        auto it = records.find(processor.get());
        if (it == records.end())
            Wyrd::abort("Processor {} submitted for removal does not exist in pipeline", processor->getName());

        if (it->second.stage.load() != ExecutingProcessor::Stage::Finished)
            Wyrd::abort("Trying to remove not finished processor {}", processor->getName());

        disconnectPorts(*processor);
        processors->erase(it->second.position);
        records.erase(it);
    }

    return ready;
}

void ExecutingPipeline::finish()
{
    const std::unique_lock lock(accessor);

    const auto reason = cancel_reason.load();
    const bool ran_to_the_end = reason == IProcessor::CancelReason::NotCancelled || reason == IProcessor::CancelReason::PartialResult;
    if (ran_to_the_end && processors_lifecycle.finishedCount() != processors->size())
        Wyrd::abort("Pipeline stuck. Current state:\n{}", dumpPipeline(*processors, records));

    for (const auto & processor : *processors)
        processor->onPipelineFinished();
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

    const std::unique_lock lock(accessor);
    for (const auto & processor : *processors)
        processor->cancel(cancel_reason.load());
}

IProcessor::CancelReason ExecutingPipeline::cancelReason() const
{
    return cancel_reason.load();
}

size_t ExecutingPipeline::size() const
{
    const std::unique_lock lock(accessor);
    return processors->size();
}

PipelineAccessor & ExecutingPipeline::createAccessor()
{
    return warden.createAccessor();
}

}

}
