#pragma once

#include <Processors/IProcessor.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>
#include <Processors/Streaming/Aggregation/Window/WindowStates.h>
#include <Processors/Transforms/finalizeChunk.h>

#include <Core/Streaming/Time/PaneGrid.h>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>

namespace DB
{

class WindowAggregationTransform final : public IProcessor
{
    [[nodiscard]] String getName() const override;
    Status prepare() override;
    void work() override;

public:
    WindowAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_);

    static Block transformHeader(const StreamingAggregationParams & params, const DataTypePtr & time_attribute_type);

private:
    const StreamingAggregationParams params;
    const PaneGrid grid;
    const DataTypePtr time_attribute_type;
    const ColumnsMask aggregates_mask;
    const VectorWithMemoryTracking<size_t> finalized_positions;

    std::optional<Chunk> pending_input;
    DequeWithMemoryTracking<Chunk> pending_outputs;

    WindowStates window_states;
};

}
