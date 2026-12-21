#pragma once

#include <Processors/IProcessor.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStates.h>

#include <Core/Streaming/PaneGrid.h>

#include <Common/DequeWithMemoryTracking.h>

#include <optional>

namespace DB
{

class PartialWindowAggregationTransform final : public IProcessor
{
    [[nodiscard]] String getName() const override;
    Status prepare() override;
    void work() override;

public:
    PartialWindowAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_);

    static Block transformHeader(const StreamingAggregationParams & params);

private:
    const DataTypePtr time_attribute_type;
    const size_t pane_start_position;
    const UInt64 max_buffered_keys;

    std::optional<Chunk> pending_input;
    DequeWithMemoryTracking<Chunk> pending_outputs;

    PaneStates pane_states;
};

}
