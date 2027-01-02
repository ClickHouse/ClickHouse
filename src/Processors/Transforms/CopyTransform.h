#pragma once

#include <Processors/Chunk.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/IProcessor.h>
#include <Processors/Port.h>

namespace DB
{

class Block;

/// Transform which has single input and num_outputs outputs.
/// Read chunk from input and copy it to all outputs.
class CopyTransform final : public IProcessor
{
public:
    CopyTransform(SharedHeader header, size_t num_outputs, bool wait_for_outputs_ = false);

    String getName() const override { return "Copy"; }
    Status prepare() override;

    bool requiresAllOutputsPushable() const override { return true; }

    InputPort & getInputPort() { return inputs.front(); }

private:
    Port::Data data;
    VectorWithMemoryTracking<char> was_output_processed;
    /// Inputs are not requested before an output asks for data.
    bool was_output_needed = false;
    /// Ask for the next chunk only when every output can take it.
    const bool wait_for_outputs;

    Status prepareGenerate();
    Status prepareConsume();
};

}
