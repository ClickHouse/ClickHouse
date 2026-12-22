#pragma once

#include <Common/Logger.h>

#include <Core/Block_fwd.h>
#include <Core/Field.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/Port.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <optional>

namespace DB
{

/// N -> M watermark-aware stream resize.
class CalibrateWatermarksProcessor final : public IProcessor
{
    struct InputState
    {
        Field watermark;
        bool idle = false;
        bool gave_barrier = false;
        bool finished = false;
    };

    struct OutputState
    {
        DequeWithMemoryTracking<Chunk> queue;
        bool finished = false;
    };

    void handleOutputUpdate(OutputPort * output, OutputState & state);
    void handleInputUpdate(InputPort * input, InputState & state);
    void handleInputEnd(InputState & state);

    size_t getPendingQueuesCount() const;
    void broadcastMarker(const Chunk & marker);
    void mergeInputStates();

    [[nodiscard]] bool hasBarrierFromAllInputs() const;
    void releaseBarrier();

public:
    CalibrateWatermarksProcessor(SharedHeader header, size_t num_inputs, size_t num_outputs, Field initial_watermark, bool initial_idle, bool ended_input_is_idle_);

    String getName() const override { return "CalibrateWatermarks"; }
    Status prepare(const UpdatedInputPorts & updated_input_ports, const UpdatedOutputPorts & updated_output_ports) override;

private:
    const bool ended_input_is_idle;
    const LoggerPtr log;

    /// State information.
    UnorderedMapWithMemoryTracking<OutputPort *, OutputState> outputs_state;
    UnorderedMapWithMemoryTracking<InputPort *, InputState> inputs_state;
    bool initialized = false;

    /// Runtime information.
    Field last_emitted_watermark;
    bool emitted_idle = false;
    std::optional<String> waited_snapshot_id;
};

}
