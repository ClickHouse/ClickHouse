#pragma once

#include <Processors/IProcessor.h>
#include <Processors/Streaming/Aggregation/Panes/PaneStates.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <Core/Streaming/PaneGrid.h>

#include <Common/DequeWithMemoryTracking.h>

#include <optional>

namespace DB
{

class MergePanesTransform final : public IProcessor
{
    [[nodiscard]] String getName() const override;
    Status prepare() override;
    void work() override;

public:
    MergePanesTransform(SharedHeader header_, const StreamingAggregationParams & params_, const PaneGrid & grid_, DataTypePtr time_attribute_type_);

private:
    const DataTypePtr time_attribute_type;

    std::optional<Chunk> pending_input;
    DequeWithMemoryTracking<Chunk> pending_outputs;

    PaneStates pane_states;
    std::optional<Int64> watermark;
};

}
