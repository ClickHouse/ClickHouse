#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Core/SortDescription.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/RowsBeforeStepCounter.h>

namespace DB
{

/// Implementation for OFFSET N (without limit)
/// This processor support multiple inputs and outputs (the same number).
/// Each pair of input and output port works independently.
class OffsetTransform final : public IProcessor
{
private:
    UInt64 offset;
    UInt64 rows_read = 0; /// including the last read block

    RowsBeforeStepCounterPtr rows_before_limit_at_least;

    /// State of port's pair.
    /// Chunks from different port pairs are not mixed for better cache locality.
    struct PortsData
    {
        Chunk current_chunk;

        InputPort * input_port = nullptr;
        OutputPort * output_port = nullptr;
        bool is_finished = false;
    };

    VectorWithMemoryTracking<PortsData> ports_data;
    UnorderedMapWithMemoryTracking<const InputPort *, PortsData *> input_port_to_data;
    UnorderedMapWithMemoryTracking<const OutputPort *, PortsData *> output_port_to_data;
    size_t num_finished_port_pairs = 0;

public:
    OffsetTransform(const Block & header_, UInt64 offset_, size_t num_streams = 1);

    String getName() const override { return "Offset"; }

    /// Preview chunks get the offset applied standalone, without advancing `rows_read`.
    bool supportsQueryResultPreviews() const override { return true; }

    Status prepare(const UpdatedInputPorts & /*updated_input_ports*/, const UpdatedOutputPorts & /*updated_output_ports*/) override;
    Status prepare() override; /// Compatibility for TreeExecutor.
    Status preparePair(PortsData & data);
    void splitChunk(PortsData & data) const;

    InputPort & getInputPort() { return inputs.front(); }
    OutputPort & getOutputPort() { return outputs.front(); }
    InputPort & getPairedInputPort(const OutputPort & output) { return *output_port_to_data.at(&output)->input_port; }
    UInt64 getOffset() const { return offset; }

    void setRowsBeforeLimitCounter(RowsBeforeStepCounterPtr counter) override { rows_before_limit_at_least.swap(counter); }
};

}
