#pragma once

#include <Processors/Chunk.h>
#include <Processors/Streaming/Aggregation/States/StatesTable.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <Core/Streaming/PaneGrid.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <optional>

namespace DB
{

struct ClosedPane
{
    Int64 pane = 0;
    Chunks chunks;
};

class PaneStates
{
public:
    PaneStates(const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_);

    StatesTable & getOrCreatePane(Int64 pane);
    std::optional<ClosedPane> tryCloseOldestPane(Int64 watermark);
    VectorWithMemoryTracking<ClosedPane> closeAllPanes();
    [[nodiscard]] ClosedPane aggregateClosedPane(Int64 pane, const Columns & columns, size_t rows) const;

    [[nodiscard]] bool isPaneClosed(Int64 pane, Int64 watermark) const;
    [[nodiscard]] bool empty() const;

private:
    const StreamingAggregationParams params;
    const PaneGrid grid;
    const KeysCounterPtr keys_counter;

    MapWithMemoryTracking<Int64, std::unique_ptr<StatesTable>> panes;
};

}
