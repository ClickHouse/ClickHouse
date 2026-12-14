#pragma once

#include <Processors/ISimpleTransform.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>
#include <Processors/Transforms/finalizeChunk.h>

#include <Core/Streaming/PaneGrid.h>

#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class TumbleAggregationTransform final : public ISimpleTransform
{
    void transform(Chunk & chunk) override;
    [[nodiscard]] String getName() const override;

public:
    TumbleAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_);

    static Block transformHeader(const StreamingAggregationParams & params, const DataTypePtr & time_attribute_type);

private:
    const StreamingAggregationParams params;
    const PaneGrid grid;
    const DataTypePtr time_attribute_type;
    const ColumnsMask aggregates_mask;
    const VectorWithMemoryTracking<size_t> finalized_positions;
};

}
