#include <Processors/Streaming/Aggregation/Window/PaneAggregationTransform.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStartColumn.h>
#include <Processors/Streaming/Markers.h>

#include <Core/Streaming/StreamColumns.h>

#include <Columns/ColumnsNumber.h>

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <ranges>

namespace DB
{

namespace
{

using PendingChunks = DequeWithMemoryTracking<Chunk>;

struct PaneRows
{
    Int64 pane_start = 0;
    size_t num_rows = 0;
    Columns columns;
};

VectorWithMemoryTracking<PaneRows> splitRowsByPane(const Columns & columns, ColumnInt64::ContainerView pane_starts)
{
    VectorWithMemoryTracking<PaneRows> panes;
    MapWithMemoryTracking<Int64, size_t> pane_indexes;
    IColumn::Selector selector(pane_starts.size());

    for (size_t row = 0; row < pane_starts.size(); ++row)
    {
        const auto [it, is_new_pane] = pane_indexes.try_emplace(pane_starts[row], panes.size());
        if (is_new_pane)
            panes.push_back(PaneRows{pane_starts[row], 0, {}});

        selector[row] = it->second;
        ++panes[it->second].num_rows;
    }

    if (panes.size() == 1)
    {
        panes.front().columns = columns;
        return panes;
    }

    for (const auto & column : columns)
    {
        auto per_pane_columns = column->scatter(panes.size(), selector);
        for (size_t i = 0; i < panes.size(); ++i)
            panes[i].columns.push_back(std::move(per_pane_columns[i]));
    }

    return panes;
}

void pushClosedPane(ClosedPane closed_pane, PendingChunks & pending_outputs)
{
    for (auto & chunk : closed_pane.chunks)
        addPaneStartColumn(chunk, closed_pane.pane);

    pending_outputs.append_range(closed_pane.chunks | std::views::as_rvalue);
}

void addRowsToPanes(Chunk chunk, PaneStates & pane_states, const std::optional<Int64> & last_watermark, PendingChunks & pending_outputs)
{
    if (!chunk.hasRows())
        return;

    const auto pane_start_column = extractPaneStartColumn(chunk);
    for (const auto & pane : splitRowsByPane(chunk.getColumns(), assert_cast<const ColumnInt64 &>(*pane_start_column).getData()))
    {
        if (last_watermark && pane_states.isPaneClosed(pane.pane_start, *last_watermark))
            pushClosedPane(pane_states.aggregateClosedPane(pane.pane_start, pane.columns, pane.num_rows), pending_outputs);
        else
            pane_states.getOrCreatePane(pane.pane_start).addRows(pane.columns, pane.num_rows);
    }
}

void flushAllPanes(PaneStates & pane_states, PendingChunks & pending_outputs)
{
    for (auto & closed_pane : pane_states.closeAllPanes())
        pushClosedPane(std::move(closed_pane), pending_outputs);
}

Chunk convertMarker(Chunk marker, const Block & output_header)
{
    marker.setColumns(output_header.cloneEmptyColumns(), 0);
    return marker;
}

}

String PaneAggregationTransform::getName() const
{
    return "PaneAggregationTransform";
}

IProcessor::Status PaneAggregationTransform::prepare()
{
    auto & input = inputs.front();
    auto & output = outputs.front();

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    if (!pending_outputs.empty())
    {
        output.push(std::move(pending_outputs.front()));
        pending_outputs.pop_front();
        return Status::PortFull;
    }

    if (pending_input)
        return Status::Ready;

    if (input.isFinished())
    {
        if (!pane_states.empty())
            return Status::Ready;

        output.finish();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    pending_input = input.pull(/*set_not_needed=*/true);
    return Status::Ready;
}

void PaneAggregationTransform::work()
{
    if (!pending_input)
    {
        flushAllPanes(pane_states, pending_outputs);
    }
    else if (const auto marker = pending_input->getChunkInfos().get<WatermarkMarker>())
    {
        last_watermark = toTimeUnits(marker->watermark, *time_attribute_type);
        if (auto closed_pane = pane_states.tryCloseOldestPane(*last_watermark))
        {
            pushClosedPane(std::move(*closed_pane), pending_outputs);
        }
        else
        {
            pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
            pending_input.reset();
        }
    }
    else if (pending_input->getChunkInfos().has<IdleMarker>())
    {
        flushAllPanes(pane_states, pending_outputs);
        pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
        pending_input.reset();
    }
    else if (pending_input->getChunkInfos().has<ActiveMarker>())
    {
        pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
        pending_input.reset();
    }
    else
    {
        addRowsToPanes(std::move(*pending_input), pane_states, last_watermark, pending_outputs);
        pending_input.reset();
    }
}

PaneAggregationTransform::PaneAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_)
    : IProcessor({input_header_}, {output_header_})
    , time_attribute_type(input_header_->getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type)
    , pane_states(params_, grid_, keys_counter_)
{
    validateHeaderHasPaneStartColumn(*input_header_);
    validateHeaderHasPaneStartColumn(*output_header_);
}

Block PaneAggregationTransform::transformHeader(const StreamingAggregationParams & params)
{
    return makeHeaderWithPaneStart(params.states_header);
}

}
