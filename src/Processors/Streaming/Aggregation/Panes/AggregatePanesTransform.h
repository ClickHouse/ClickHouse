#pragma once

#include <Processors/IProcessor.h>
#include <Processors/Streaming/Aggregation/Panes/PaneStates.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <Core/Streaming/PaneGrid.h>

#include <Common/DequeWithMemoryTracking.h>

#include <optional>

namespace DB
{

/// Aggregates the rows of every pane and returns the states of a pane when a watermark closes it.
class AggregatePanesTransform final : public IProcessor
{
    [[nodiscard]] String getName() const override;
    Status prepare() override;
    void work() override;

public:
    AggregatePanesTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_);

    static Block transformHeader(const StreamingAggregationParams & params);

private:
    const DataTypePtr time_attribute_type;

    std::optional<Chunk> pending_input;
    DequeWithMemoryTracking<Chunk> pending_outputs;

    PaneStates pane_states;
    std::optional<Int64> watermark;
};

}
