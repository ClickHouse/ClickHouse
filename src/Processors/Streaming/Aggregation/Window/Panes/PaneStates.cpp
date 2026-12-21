#include <Processors/Streaming/Aggregation/Window/Panes/PaneStates.h>

namespace DB
{

PaneStates::PaneStates(const StreamingAggregationParams & params_, const PaneGrid & grid_)
    : params(params_)
    , grid(grid_)
{
}

StatesTable & PaneStates::getOrCreatePane(Int64 pane)
{
    auto & table = panes[pane];
    if (!table)
        table = std::make_unique<StatesTable>(params);

    return *table;
}

std::optional<ClosedPane> PaneStates::tryCloseOldestPane(Int64 watermark)
{
    const auto oldest = panes.begin();
    if (oldest != panes.end() && isPaneClosed(oldest->first, watermark))
    {
        ClosedPane closed_pane{oldest->first, oldest->second->convertToChunks()};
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
        closed_panes.push_back(ClosedPane{pane, table->convertToChunks()});

    panes.clear();
    return closed_panes;
}

bool PaneStates::isPaneClosed(Int64 pane, Int64 watermark) const
{
    return addTimeUnits(pane, grid.pane) <= watermark;
}

size_t PaneStates::getNumKeys() const
{
    size_t num_keys = 0;
    for (const auto & [pane, table] : panes)
        num_keys += table->getNumKeys();

    return num_keys;
}

}
