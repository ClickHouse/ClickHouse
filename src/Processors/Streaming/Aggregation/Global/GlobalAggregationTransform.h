#pragma once

#include <Processors/IProcessor.h>
#include <Processors/Streaming/Aggregation/States/StatesTable.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <optional>

namespace DB
{

class GlobalAggregationTransform final : public IProcessor
{
    [[nodiscard]] String getName() const override;
    Status prepare() override;
    void work() override;

public:
    GlobalAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const KeysCounterPtr & keys_counter_);

private:
    const StreamingAggregationParams params;

    std::optional<Chunk> pending_input;
    std::optional<Chunk> pending_output;

    StatesTable states_table;
};

}
