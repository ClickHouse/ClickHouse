#pragma once

#include <Processors/IProcessor.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStates.h>

#include <Core/Streaming/Time/PaneGrid.h>

#include <Common/DequeWithMemoryTracking.h>

#include <optional>

namespace DB
{

class PaneAggregationTransform final : public IProcessor
{
    [[nodiscard]] String getName() const override;
    Status prepare() override;
    void work() override;

public:
    PaneAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_);

    static Block transformHeader(const StreamingAggregationParams & params);

private:
    const DataTypePtr time_attribute_type;

    std::optional<Chunk> pending_input;
    DequeWithMemoryTracking<Chunk> pending_outputs;

    PaneStates pane_states;
    std::optional<Int64> last_watermark;
};

}
