#include <Processors/Streaming/Aggregation/Window/PartialWindowAggregationTransform.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStartColumn.h>
#include <Processors/Streaming/Markers.h>

#include <Core/Streaming/StreamColumns.h>

#include <DataTypes/DataTypesNumber.h>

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

void addRowsToPanes(size_t pane_start_position, Chunk chunk, PaneStates & pane_states)
{
    if (!chunk.hasRows())
        return;

    auto columns = chunk.detachColumns();
    const auto pane_start_column = std::move(columns[pane_start_position]);
    columns.erase(columns.begin() + pane_start_position);

    for (const auto & pane : splitRowsByPane(columns, assert_cast<const ColumnInt64 &>(*pane_start_column).getData()))
        pane_states.getOrCreatePane(pane.pane_start).addRows(pane.columns, pane.num_rows);
}

void pushClosedPane(ClosedPane closed_pane, PendingChunks & pending_outputs)
{
    for (auto & chunk : closed_pane.chunks)
        addPaneStartColumn(chunk, closed_pane.pane);

    pending_outputs.append_range(closed_pane.chunks | std::views::as_rvalue);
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

String PartialWindowAggregationTransform::getName() const
{
    return "PartialWindowAggregationTransform";
}

IProcessor::Status PartialWindowAggregationTransform::prepare()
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
        output.finish();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    pending_input = input.pull(/*set_not_needed=*/true);
    return Status::Ready;
}

void PartialWindowAggregationTransform::work()
{
    if (const auto marker = pending_input->getChunkInfos().get<WatermarkMarker>())
    {
        const Int64 watermark = toTimeUnits(marker->watermark, *time_attribute_type);
        while (auto closed_pane = pane_states.tryCloseOldestPane(watermark))
            pushClosedPane(std::move(*closed_pane), pending_outputs);

        pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
        pending_input.reset();
    }
    else if (pending_input->getChunkInfos().has<IdleMarker>())
    {
        flushAllPanes(pane_states, pending_outputs);
        pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
        pending_input.reset();
    }
    else
    {
        addRowsToPanes(pane_start_position, std::move(*pending_input), pane_states);
        if (pane_states.getNumKeys() > max_buffered_keys)
            flushAllPanes(pane_states, pending_outputs);

        pending_input.reset();
    }
}

PartialWindowAggregationTransform::PartialWindowAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_)
    : IProcessor({input_header_}, {output_header_})
    , time_attribute_type(input_header_->getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type)
    , pane_start_position(input_header_->getPositionByName(PaneStartColumn::name))
    , max_buffered_keys(params_.max_block_size)
    , pane_states(params_, grid_)
{
}

Block PartialWindowAggregationTransform::transformHeader(const StreamingAggregationParams & params)
{
    const DataTypePtr type = make_intrusive<DataTypeInt64>();

    Block header = params.states_header;
    header.insert(PaneStartColumn::position_in_panes_header, {type->createColumn(), type, PaneStartColumn::name});

    return header;
}

}
