#include <Processors/Streaming/Aggregation/Window/WindowStates.h>

#include <Common/Exception.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_MANY_ROWS;
}

namespace
{

using ClosedPanes = MapWithMemoryTracking<Int64, Chunks>;

std::optional<ClosedWindow> tryCloseOldestTumbleWindow(Int64 watermark, PaneStates & pane_states)
{
    if (auto closed_pane = pane_states.tryCloseOldestPane(watermark))
        return ClosedWindow{closed_pane->pane, std::move(closed_pane->chunks)};

    return std::nullopt;
}

void closePanes(Int64 watermark, PaneStates & pane_states, ClosedPanes & closed_panes)
{
    while (auto closed_pane = pane_states.tryCloseOldestPane(watermark))
        closed_panes.emplace(closed_pane->pane, std::move(closed_pane->chunks));
}

std::optional<Int64> tryGetOldestClosedWindowEnd(const PaneGrid & grid, Int64 watermark, const ClosedPanes & closed_panes, const std::optional<Int64> & next_window_end)
{
    if (!closed_panes.empty())
    {
        Int64 window_end = firstWindowEnd(grid, closed_panes.begin()->first);
        if (next_window_end)
            window_end = std::max(window_end, *next_window_end);

        if (window_end <= watermark)
            return window_end;
    }

    return std::nullopt;
}

Chunks mergePanesBefore(const StreamingAggregationParams & params, const ClosedPanes & closed_panes, Int64 window_end)
{
    StatesTable window_table(params, nullptr);

    for (auto pane = closed_panes.begin(); pane != closed_panes.lower_bound(window_end); ++pane)
        for (const auto & chunk : pane->second)
            window_table.addStates(chunk.getColumns(), chunk.getNumRows());

    return window_table.convertToChunks();
}

std::optional<ClosedWindow> tryCloseOldestHopWindow(
    const StreamingAggregationParams & params,
    const PaneGrid & grid,
    Int64 watermark,
    PaneStates & pane_states,
    ClosedPanes & closed_panes,
    std::optional<Int64> & next_window_end)
{
    closePanes(watermark, pane_states, closed_panes);

    if (const auto window_end = tryGetOldestClosedWindowEnd(grid, watermark, closed_panes, next_window_end))
    {
        const Int64 window_start = addTimeUnits(*window_end, -grid.size);
        chassert(closed_panes.begin()->first >= window_start);

        ClosedWindow closed_window{window_start, mergePanesBefore(params, closed_panes, *window_end)};
        next_window_end = addTimeUnits(*window_end, grid.slide);

        const Int64 next_window_start = addTimeUnits(*next_window_end, -grid.size);
        closed_panes.erase(closed_panes.begin(), closed_panes.lower_bound(next_window_start));

        return closed_window;
    }

    return std::nullopt;
}

}

WindowStates::WindowStates(const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_)
    : params(params_)
    , grid(grid_)
    , pane_states(params_, grid_, keys_counter_)
{
}

void WindowStates::addPaneStates(Int64 pane, const Columns & columns, size_t rows)
{
    if (last_watermark && pane_states.isPaneClosed(pane, *last_watermark))
        return;

    pane_states.getOrCreatePane(pane).addStates(columns, rows);
}

std::optional<ClosedWindow> WindowStates::tryCloseOldestWindow(Int64 watermark)
{
    last_watermark = watermark;

    if (grid.pane == grid.size)
        return tryCloseOldestTumbleWindow(watermark, pane_states);
    else
        return tryCloseOldestHopWindow(params, grid, watermark, pane_states, closed_panes, next_window_end);
}

}
