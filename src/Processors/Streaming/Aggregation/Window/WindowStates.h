#pragma once

#include <Processors/Chunk.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStates.h>

#include <Core/Streaming/Time/PaneGrid.h>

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
    WindowStates(const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_);

    void addPaneStates(Int64 pane, const Columns & columns, size_t rows);
    std::optional<ClosedWindow> tryCloseOldestWindow(Int64 watermark);

private:
    PaneStates pane_states;
    std::optional<Int64> last_watermark;
};

}
