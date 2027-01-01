#include <Processors/Streaming/Aggregation/Window/Panes/PaneStates.h>

namespace DB
{

static bool isPaneClosed(const PaneGrid & grid, Int64 pane, Int64 watermark)
{
    return paneEnd(grid, pane) <= watermark;
}

PaneStates::PaneStates(const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_)
    : params(params_)
    , grid(grid_)
    , keys_counter(keys_counter_)
{
}

StatesTable & PaneStates::getOrOpenPane(Int64 pane)
{
    auto & table = panes[pane];
    if (!table)
        table = std::make_unique<StatesTable>(params, keys_counter);

    return *table;
}

std::optional<ClosedPane> PaneStates::tryCloseOldestPane(Int64 watermark)
{
    const auto oldest = panes.begin();
    if (oldest != panes.end() && isPaneClosed(grid, oldest->first, watermark))
    {
        ClosedPane closed_pane{oldest->first, oldest->second->convertToStatesChunks()};
        panes.erase(oldest);
        return closed_pane;
    }

    return std::nullopt;
}

VectorWithMemoryTracking<ClosedPane> PaneStates::closeAllPanes()
{
    VectorWithMemoryTracking<ClosedPane> closed_panes;
    closed_panes.reserve(panes.size());

    for (auto & [pane, table] : panes)
        closed_panes.push_back(ClosedPane{pane, table->convertToStatesChunks()});

    panes.clear();
    return closed_panes;
}

bool PaneStates::empty() const
{
    return panes.empty();
}

}
