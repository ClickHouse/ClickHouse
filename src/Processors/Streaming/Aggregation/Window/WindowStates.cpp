#include <Processors/Streaming/Aggregation/Window/WindowStates.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_MANY_ROWS;
}

WindowStates::WindowStates(const StreamingAggregationParams & params_, const PaneGrid & grid_)
    : max_rows_to_group_by(params_.max_rows_to_group_by)
    , pane_states(params_, grid_)
{
}

void WindowStates::addPaneStates(Int64 pane, const Columns & columns, size_t rows)
{
    if (last_watermark && pane_states.isPaneClosed(pane, *last_watermark))
        return;

    auto & table = pane_states.getOrCreatePane(pane);
    table.addStates(columns, rows);

    if (max_rows_to_group_by && table.getNumKeys() > max_rows_to_group_by)
        throw Exception(ErrorCodes::TOO_MANY_ROWS,
            "Too many keys in a streaming aggregation: {}, maximum: {}",
            table.getNumKeys(),
            max_rows_to_group_by);
}

std::optional<ClosedWindow> WindowStates::tryCloseOldestWindow(Int64 watermark)
{
    last_watermark = watermark;

    if (auto closed_pane = pane_states.tryCloseOldestPane(watermark))
        return ClosedWindow{closed_pane->pane, std::move(closed_pane->chunks)};

    return std::nullopt;
}

}
