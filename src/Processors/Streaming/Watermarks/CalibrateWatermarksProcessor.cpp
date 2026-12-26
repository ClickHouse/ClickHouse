#include <Common/DequeWithMemoryTracking.h>
#include <Processors/Streaming/Watermarks/CalibrateWatermarksProcessor.h>
#include <Processors/Streaming/Markers.h>

#include <Processors/Port.h>

#include <Common/logger_useful.h>

#include <Core/Block.h>

#include <base/defines.h>

#include <algorithm>
#include <ranges>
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
        state.finished = true;
        return;
    }

    drainQueue(output, state.queue);
}

void CalibrateWatermarksProcessor::handleInputUpdate(InputPort * input, InputState & input_state)
{
    if (input_state.gave_barrier)
        return;

    if (input->isFinished())
    {
        handleInputEnd(input_state);
        return;
    }

    if (!input->hasData())
        return;

    Chunk chunk = input->pull(/*set_not_needed=*/true);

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
    else if (auto barrier = chunk.getChunkInfos().get<BarrierMarker>())
    {
        if (waited_snapshot_id && *waited_snapshot_id != barrier->snapshot_id)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Got the barrier of snapshot {} while waiting for the barrier of snapshot {}", barrier->snapshot_id, *waited_snapshot_id);

        waited_snapshot_id = barrier->snapshot_id;
        input_state.gave_barrier = true;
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

        if (picked_output)
        {
            picked_output_state->queue.push_back(std::move(chunk));
            drainQueue(picked_output, picked_output_state->queue);
        }
    }

    if (input->isFinished() && !input_state.gave_barrier)
        handleInputEnd(input_state);
}

void CalibrateWatermarksProcessor::handleInputEnd(InputState & input_state)
{
    input_state.finished = true;

    if (ended_input_is_idle)
        input_state.idle = true;

    mergeInputStates();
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

bool CalibrateWatermarksProcessor::hasBarrierFromAllInputs() const
{
    if (!waited_snapshot_id)
        return false;

    return std::ranges::all_of(inputs_state | std::views::values, [](const InputState & input_state)
    {
        return input_state.gave_barrier || input_state.finished;
    });
}

void CalibrateWatermarksProcessor::releaseBarrier()
{
    LOG_TEST(log, "Broadcasting barrier marker of snapshot {}", *waited_snapshot_id);
    broadcastMarker(BarrierMarker::create(outputs.front().getHeader(), *waited_snapshot_id));
    waited_snapshot_id.reset();

    for (auto & [input, input_state] : inputs_state)
        if (std::exchange(input_state.gave_barrier, false))
            handleInputUpdate(input, input_state);
}

CalibrateWatermarksProcessor::CalibrateWatermarksProcessor(SharedHeader header, size_t num_inputs, size_t num_outputs, Field initial_watermark, bool initial_idle, bool ended_input_is_idle_)
    : IProcessor(InputPorts(num_inputs, header), OutputPorts(num_outputs, header))
    , ended_input_is_idle(ended_input_is_idle_)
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

    while (hasBarrierFromAllInputs())
        releaseBarrier();

    for (auto * output : updated_output_ports)
        handleOutputUpdate(output, outputs_state.at(output));

    const bool all_outputs_finished = std::ranges::all_of(outputs_state | std::views::values, &OutputState::finished);
    if (all_outputs_finished)
    {
        for (auto & input : inputs)
            input.close();

        return Status::Finished;
    }

    const bool all_inputs_finished = std::ranges::all_of(inputs_state | std::views::values, &InputState::finished);
    if (all_inputs_finished)
    {
        if (getPendingQueuesCount() > 0)
            return Status::PortFull;

        for (auto & output : outputs)
            output.finish();

        return Status::Finished;
    }

    const bool has_free_output = std::ranges::any_of(outputs_state | std::views::values, [](const OutputState & output_state)
    {
        return !output_state.finished && output_state.queue.empty();
    });

    if (!has_free_output)
    {
        for (auto & input : inputs)
            input.setNotNeeded();

        return Status::PortFull;
    }

    for (auto & [input, input_state] : inputs_state)
        if (!input_state.gave_barrier)
            input->setNeeded();

    return IProcessor::Status::NeedData;
}

}
