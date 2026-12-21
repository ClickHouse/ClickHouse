#pragma once

#include <Processors/Chunk.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStates.h>

#include <Core/Streaming/PaneGrid.h>

#include <optional>

namespace DB
{

struct ClosedWindow
{
    Int64 window_start = 0;
    Chunks chunks;
};

class WindowStates
{
public:
    WindowStates(const StreamingAggregationParams & params_, const PaneGrid & grid_);

    void addPaneStates(Int64 pane, const Columns & columns, size_t rows);
    std::optional<ClosedWindow> tryCloseOldestWindow(Int64 watermark);

private:
    const UInt64 max_rows_to_group_by;

    PaneStates pane_states;
    std::optional<Int64> last_watermark;
};

}
