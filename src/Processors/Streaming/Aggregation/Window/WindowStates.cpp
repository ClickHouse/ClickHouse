#include <Processors/Streaming/Aggregation/Window/WindowStates.h>

namespace DB
{

WindowStates::WindowStates(const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_)
    : pane_states(params_, grid_, keys_counter_)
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

    if (auto closed_pane = pane_states.tryCloseOldestPane(watermark))
        return ClosedWindow{closed_pane->pane, std::move(closed_pane->chunks)};

    return std::nullopt;
}

}
