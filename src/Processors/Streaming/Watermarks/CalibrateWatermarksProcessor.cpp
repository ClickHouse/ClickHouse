#include <Common/DequeWithMemoryTracking.h>
#include <Processors/Streaming/Watermarks/CalibrateWatermarksProcessor.h>
#include <Processors/Streaming/Markers.h>

#include <Processors/Port.h>

#include <Common/logger_useful.h>

#include <Core/Block.h>

#include <base/defines.h>

#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

void drainQueue(OutputPort * output, DequeWithMemoryTracking<Chunk> & queue)
{
    if (!queue.empty() && output->canPush())
    {
        output->push(std::move(queue.front()));
        queue.pop_front();
    }
}

}

void CalibrateWatermarksProcessor::handleOutputUpdate(OutputPort * output, OutputState & state)
{
    if (output->isFinished())
    {
        state.queue.clear();
        finished_outputs.insert(output);
        return;
    }

    drainQueue(output, state.queue);
}

void CalibrateWatermarksProcessor::handleInputUpdate(InputPort * input, InputState & input_state)
{
    if (input->isFinished())
    {
        finished_inputs.insert(input);
        return;
    }

    if (!input->hasData())
        return;

    Chunk chunk = input->pull(/*set_not_needed=*/true);

    if (input->isFinished())
        finished_inputs.insert(input);

    if (chunk.getChunkInfos().has<IdleMarker>())
    {
        input_state.idle = true;
        mergeInputStates();
    }
    else if (chunk.getChunkInfos().has<ActiveMarker>())
    {
        input_state.idle = false;
        mergeInputStates();
    }
    else if (auto marker = chunk.getChunkInfos().get<WatermarkMarker>())
    {
        if (marker->watermark > input_state.watermark)
            input_state.watermark = marker->watermark;

        mergeInputStates();
    }
    else
    {
        OutputPort * picked_output = nullptr;
        OutputState * picked_output_state = nullptr;
        for (auto & [output, output_state] : outputs_state)
        {
            if (output->isFinished())
                continue;

            if (!picked_output_state || output_state.queue.size() < picked_output_state->queue.size())
            {
                picked_output = output;
                picked_output_state = &output_state;
            }
        }

        if (!picked_output)
            return;

        picked_output_state->queue.push_back(std::move(chunk));
        drainQueue(picked_output, picked_output_state->queue);
    }
}

size_t CalibrateWatermarksProcessor::getPendingQueuesCount() const
{
    size_t count = 0;

    for (const auto & [output, output_state] : outputs_state)
        if (!output_state.queue.empty())
            count += 1;

    return count;
}

void CalibrateWatermarksProcessor::broadcastMarker(const Chunk & marker)
{
    for (auto & [output, output_state] : outputs_state)
    {
        if (output->isFinished())
            continue;

        output_state.queue.push_back(marker.clone());
        drainQueue(output, output_state.queue);
    }
}

void CalibrateWatermarksProcessor::mergeInputStates()
{
    Field min_active_watermark;
    Field max_idle_watermark;
    bool all_idle = true;
    for (const auto & [input, input_state] : inputs_state)
    {
        if (input_state.idle)
        {
            if (input_state.watermark > max_idle_watermark)
                max_idle_watermark = input_state.watermark;
        }
        else
        {
            if (all_idle || input_state.watermark < min_active_watermark)
                min_active_watermark = input_state.watermark;

            all_idle = false;
        }
    }

    const auto & header = outputs.front().getHeader();
    const auto & watermark = all_idle ? max_idle_watermark : min_active_watermark;

    if (!all_idle && std::exchange(emitted_idle, false))
    {
        LOG_TEST(log, "Broadcasting active marker");
        broadcastMarker(ActiveMarker::create(header));
    }

    if (watermark > last_emitted_watermark)
    {
        last_emitted_watermark = watermark;
        LOG_TEST(log, "Broadcasting watermark: {}", watermark);
        broadcastMarker(WatermarkMarker::create(header, watermark));
    }

    if (all_idle && !std::exchange(emitted_idle, true))
    {
        LOG_TEST(log, "Broadcasting idle marker");
        broadcastMarker(IdleMarker::create(header));
    }
}

CalibrateWatermarksProcessor::CalibrateWatermarksProcessor(SharedHeader header, size_t num_inputs, size_t num_outputs, Field initial_watermark, bool initial_idle)
    : IProcessor(InputPorts(num_inputs, header), OutputPorts(num_outputs, header))
    , log(getLogger("CalibrateWatermarks"))
    , last_emitted_watermark(std::move(initial_watermark))
    , emitted_idle(initial_idle)
{
    if (num_inputs == 0 || num_outputs == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "CalibrateWatermarksProcessor requires at least one input and one output");

    for (auto & port : inputs)
        inputs_state[&port] = InputState{};

    for (auto & port : outputs)
        outputs_state[&port] = OutputState{};
}

IProcessor::Status CalibrateWatermarksProcessor::prepare(const UpdatedInputPorts & updated_input_ports, const UpdatedOutputPorts & updated_output_ports)
{
    if (std::exchange(initialized, true) == false)
    {
        for (auto & port : inputs)
            port.setNeeded();

        mergeInputStates();
    }

    for (auto * input : updated_input_ports)
        handleInputUpdate(input, inputs_state.at(input));

    for (auto * output : updated_output_ports)
        handleOutputUpdate(output, outputs_state.at(output));

    if (finished_outputs.size() == outputs.size())
    {
        for (auto & input : inputs)
            input.close();

        return Status::Finished;
    }

    if (finished_inputs.size() == inputs.size())
    {
        if (getPendingQueuesCount() > 0)
            return Status::PortFull;

        for (auto & output : outputs)
            output.finish();

        return Status::Finished;
    }

    if (getPendingQueuesCount() == outputs.size() - finished_outputs.size())
    {
        for (auto & input : inputs)
            input.setNotNeeded();

        return Status::PortFull;
    }

    for (auto & input : inputs)
        input.setNeeded();

    return IProcessor::Status::NeedData;
}

}
