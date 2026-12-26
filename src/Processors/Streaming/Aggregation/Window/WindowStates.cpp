#include <Processors/Streaming/Aggregation/Window/WindowStates.h>

#include <algorithm>
#include <ranges>
#include <tuple>
#include <utility>

namespace DB
{

namespace
{

using ClosedPanes = MapWithMemoryTracking<Int64, Chunks>;

std::pair<std::optional<ClosedWindow>, Int64> tryCloseOldestTumbleWindow(const PaneGrid & grid, Int64 watermark, PaneStates & pane_states)
{
    if (auto closed_pane = pane_states.tryCloseOldestPane(watermark))
        return {ClosedWindow{closed_pane->pane, std::move(closed_pane->chunks)}, nextWindowStart(grid, closed_pane->pane)};

    return {std::nullopt, firstWindowStart(grid, watermark)};
}

size_t countKeys(const StreamingAggregationParams & params, const Chunks & chunks)
{
    if (params.keys.empty())
        return 0;

    size_t keys = 0;
    for (const auto & chunk : chunks)
        keys += chunk.getNumRows();

    return keys;
}

void closePanes(const StreamingAggregationParams & params, Int64 watermark, PaneStates & pane_states, ClosedPanes & closed_panes, KeysCounter & keys_counter)
{
    while (auto closed_pane = pane_states.tryCloseOldestPane(watermark))
    {
        keys_counter.incrementAndCheck(countKeys(params, closed_pane->chunks));
        closed_panes[closed_pane->pane].append_range(closed_pane->chunks | std::views::as_rvalue);
    }
}

std::optional<Int64> tryGetOldestClosedWindowStart(const PaneGrid & grid, Int64 watermark, const ClosedPanes & closed_panes, Int64 min_window_start)
{
    if (!closed_panes.empty())
    {
        const Int64 oldest_pane_start = closed_panes.begin()->first;
        const Int64 oldest_window_start = std::max(firstWindowStart(grid, oldest_pane_start), min_window_start);
        const Int64 oldest_window_end = windowEnd(grid, oldest_window_start);
        if (oldest_window_end <= watermark)
            return oldest_window_start;
    }

    return std::nullopt;
}

Chunks mergePanesBefore(const StreamingAggregationParams & params, const ClosedPanes & closed_panes, Int64 window_end)
{
    StatesTable window_table(params, std::make_shared<KeysCounter>(params.max_rows_to_group_by));

    for (const auto & [pane, chunks] : closed_panes)
    {
        if (pane >= window_end)
            break;

        for (const auto & chunk : chunks)
            window_table.addStates(chunk.getColumns(), chunk.getNumRows());
    }

    return window_table.convertToStatesChunks();
}

void erasePanesBefore(const StreamingAggregationParams & params, Int64 window_start, ClosedPanes & closed_panes, KeysCounter & keys_counter)
{
    auto pane = closed_panes.begin();
    for (; pane != closed_panes.end(); ++pane)
    {
        if (pane->first >= window_start)
            break;

        keys_counter.decrement(countKeys(params, pane->second));
    }

    closed_panes.erase(closed_panes.begin(), pane);
}

std::pair<std::optional<ClosedWindow>, Int64> tryCloseOldestHopWindow(
    const StreamingAggregationParams & params,
    const PaneGrid & grid,
    Int64 watermark,
    PaneStates & pane_states,
    ClosedPanes & closed_panes,
    KeysCounter & keys_counter,
    Int64 min_window_start)
{
    closePanes(params, watermark, pane_states, closed_panes, keys_counter);

    if (const auto window_start = tryGetOldestClosedWindowStart(grid, watermark, closed_panes, min_window_start))
    {
        ClosedWindow closed_window{*window_start, mergePanesBefore(params, closed_panes, windowEnd(grid, *window_start))};

        const Int64 next_window_start = nextWindowStart(grid, *window_start);
        erasePanesBefore(params, next_window_start, closed_panes, keys_counter);

        return {std::move(closed_window), next_window_start};
    }

    return {std::nullopt, firstWindowStart(grid, watermark)};
}

}

WindowStates::WindowStates(const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_)
    : params(params_)
    , grid(grid_)
    , keys_counter(keys_counter_)
    , pane_states(params_, grid_, keys_counter_)
{
}

void WindowStates::addPaneStates(Int64 pane, const Columns & columns, size_t rows)
{
    const bool is_late = pane < next_window_start;
    if (!is_late)
        pane_states.getOrOpenPane(pane).addStates(columns, rows);
}

std::optional<ClosedWindow> WindowStates::tryCloseOldestWindow(Int64 watermark)
{
    std::optional<ClosedWindow> closed_window;
    if (grid.pane == grid.size)
        std::tie(closed_window, next_window_start) = tryCloseOldestTumbleWindow(grid, watermark, pane_states);
    else
        std::tie(closed_window, next_window_start) = tryCloseOldestHopWindow(params, grid, watermark, pane_states, closed_panes, *keys_counter, next_window_start);

    return closed_window;
}

}
