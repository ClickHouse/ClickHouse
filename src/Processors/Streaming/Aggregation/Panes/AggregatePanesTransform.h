#pragma once

#include <Processors/IProcessor.h>
#include <Processors/Streaming/Aggregation/States/StatesTable.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <Core/Streaming/PaneGrid.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>

#include <memory>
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
    const StreamingAggregationParams params;
    const PaneGrid grid;
    const DataTypePtr time_attribute_type;

    std::optional<Chunk> pending_input;
    DequeWithMemoryTracking<Chunk> pending_outputs;

    MapWithMemoryTracking<Int64, std::unique_ptr<StatesTable>> open_panes;
    std::optional<Int64> watermark;
};

}
