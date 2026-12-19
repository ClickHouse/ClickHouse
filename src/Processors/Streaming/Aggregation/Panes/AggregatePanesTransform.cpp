#include <Processors/Streaming/Aggregation/Panes/AggregatePanesTransform.h>
#include <Processors/Streaming/Aggregation/Panes/AssignPanesTransform.h>
#include <Processors/Streaming/Markers.h>

#include <Core/Streaming/StreamColumns.h>

#include <DataTypes/DataTypesNumber.h>

#include <Columns/ColumnsNumber.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

namespace DB
{

namespace
{

using OpenPanes = MapWithMemoryTracking<Int64, std::unique_ptr<StatesTable>>;
using PendingChunks = DequeWithMemoryTracking<Chunk>;

struct PaneRows
{
    Int64 pane_start = 0;
    size_t num_rows = 0;
    Columns columns;
};

bool isPaneClosed(const PaneGrid & grid, Int64 pane_start, Int64 watermark)
{
    return addTimeUnits(pane_start, grid.pane) <= watermark;
}

StatesTable & getOrCreatePane(const StreamingAggregationParams & params, OpenPanes & open_panes, Int64 pane_start)
{
    auto & pane = open_panes[pane_start];
    if (!pane)
        pane = std::make_unique<StatesTable>(params);

    return *pane;
}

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

void addRowsToPanes(const StreamingAggregationParams & params, const PaneGrid & grid, const std::optional<Int64> & watermark, Chunk chunk, OpenPanes & open_panes)
{
    if (!chunk.hasRows())
        return;

    auto columns = chunk.detachColumns();
    const auto pane_start_column = std::move(columns.back());
    columns.pop_back();

    for (const auto & pane : splitRowsByPane(columns, assert_cast<const ColumnInt64 &>(*pane_start_column).getData()))
    {
        if (watermark && isPaneClosed(grid, pane.pane_start, *watermark))
            continue;

        getOrCreatePane(params, open_panes, pane.pane_start).addRows(pane.columns, pane.num_rows);
    }
}

bool tryCloseOldestPane(const PaneGrid & grid, Int64 watermark, OpenPanes & open_panes, PendingChunks & pending_outputs)
{
    const auto oldest = open_panes.begin();
    if (oldest == open_panes.end() || !isPaneClosed(grid, oldest->first, watermark))
        return false;

    for (auto & chunk : oldest->second->convertToChunks())
    {
        chunk.addColumn(0, ColumnInt64::create(chunk.getNumRows(), oldest->first));
        pending_outputs.push_back(std::move(chunk));
    }

    open_panes.erase(oldest);
    return true;
}

Chunk convertMarker(Chunk marker, const Block & output_header)
{
    marker.setColumns(output_header.cloneEmptyColumns(), 0);
    return marker;
}

}

String AggregatePanesTransform::getName() const
{
    return "AggregatePanesTransform";
}

IProcessor::Status AggregatePanesTransform::prepare()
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

void AggregatePanesTransform::work()
{
    if (const auto marker = pending_input->getChunkInfos().get<WatermarkMarker>())
    {
        watermark = toTimeUnits(marker->watermark, *time_attribute_type);
        const bool has_closed_pane = tryCloseOldestPane(grid, *watermark, open_panes, pending_outputs);
        if (!has_closed_pane)
        {
            pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
            pending_input.reset();
        }
    }
    else if (isMarker(*pending_input))
    {
        pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
        pending_input.reset();
    }
    else
    {
        addRowsToPanes(params, grid, watermark, std::move(*pending_input), open_panes);
        pending_input.reset();
    }
}

AggregatePanesTransform::AggregatePanesTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_)
    : IProcessor({input_header_}, {output_header_})
    , params(params_)
    , grid(grid_)
    , time_attribute_type(input_header_->getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type)
{
}

Block AggregatePanesTransform::transformHeader(const StreamingAggregationParams & params)
{
    const DataTypePtr type = make_intrusive<DataTypeInt64>();

    Block header;
    header.insert({type->createColumn(), type, PaneStartColumn::name});
    for (const auto & column : params.intermediate_header)
        header.insert(column);

    return header;
}

}
