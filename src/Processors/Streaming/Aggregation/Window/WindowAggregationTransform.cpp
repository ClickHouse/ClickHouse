#include <Processors/Streaming/Aggregation/Window/WindowAggregationTransform.h>
#include <Processors/Streaming/Aggregation/Window/Panes/PaneStartColumn.h>
#include <Processors/Streaming/Markers.h>

#include <Core/Streaming/StreamColumns.h>

#include <Columns/ColumnConst.h>

#include <ranges>

namespace DB
{

namespace
{

using PendingChunks = DequeWithMemoryTracking<Chunk>;

VectorWithMemoryTracking<size_t> findFinalizedPositions(const Block & finalized_header, const Block & output_header)
{
    return output_header.getNames()
        | std::views::filter([](const String & name) { return !isStreamColumnName(name); })
        | std::views::transform([&](const String & name) { return finalized_header.getPositionByName(name); })
        | std::ranges::to<VectorWithMemoryTracking<size_t>>();
}

ColumnPtr makeTimeColumn(Int64 units, const DataTypePtr & type, size_t rows)
{
    return type->createColumnConst(rows, fromTimeUnits(units, *type))->convertToFullColumnIfConst();
}

Columns makeStreamColumns(const DataTypePtr & time_attribute_type, Int64 time_attribute, Int64 window_start, Int64 window_end, size_t rows)
{
    return {
        makeTimeColumn(time_attribute, time_attribute_type, rows),
        makeTimeColumn(window_start, time_attribute_type, rows),
        makeTimeColumn(window_end, time_attribute_type, rows),
    };
}

void addStatesToWindows(Chunk chunk, WindowStates & window_states)
{
    if (!chunk.hasRows())
        return;

    const Int64 pane = extractPaneStart(chunk);
    window_states.addPaneStates(pane, chunk.getColumns(), chunk.getNumRows());
}

void finalizeWindowChunk(
    const StreamingAggregationParams & params,
    const PaneGrid & grid,
    const DataTypePtr & time_attribute_type,
    const ColumnsMask & aggregates_mask,
    const VectorWithMemoryTracking<size_t> & finalized_positions,
    Int64 window_start,
    Chunk & chunk)
{
    const size_t rows = chunk.getNumRows();
    const Int64 window_end = windowEnd(grid, window_start);
    const Int64 time_attribute = windowTimeAttribute(grid, window_start);

    finalizeChunk(chunk, aggregates_mask, params.finalized_header);
    const auto finalized_columns = chunk.detachColumns();

    Columns columns;
    for (const size_t position : finalized_positions)
        columns.push_back(finalized_columns[position]);

    columns.append_range(makeStreamColumns(time_attribute_type, time_attribute, window_start, window_end, rows));
    chunk.setColumns(std::move(columns), rows);
}

void pushClosedWindow(
    const StreamingAggregationParams & params,
    const PaneGrid & grid,
    const DataTypePtr & time_attribute_type,
    const ColumnsMask & aggregates_mask,
    const VectorWithMemoryTracking<size_t> & finalized_positions,
    ClosedWindow closed_window,
    PendingChunks & pending_outputs)
{
    for (auto & chunk : closed_window.chunks)
        finalizeWindowChunk(params, grid, time_attribute_type, aggregates_mask, finalized_positions, closed_window.window_start, chunk);

    pending_outputs.append_range(closed_window.chunks | std::views::as_rvalue);
}

Chunk convertMarker(Chunk marker, const Block & output_header)
{
    marker.setColumns(output_header.cloneEmptyColumns(), 0);
    return marker;
}

}

String WindowAggregationTransform::getName() const
{
    return "WindowAggregationTransform";
}

IProcessor::Status WindowAggregationTransform::prepare()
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

void WindowAggregationTransform::work()
{
    if (const auto marker = pending_input->getChunkInfos().get<WatermarkMarker>())
    {
        const Int64 watermark = toTimeUnits(marker->watermark, *time_attribute_type);
        if (auto closed_window = window_states.tryCloseOldestWindow(watermark))
        {
            pushClosedWindow(params, grid, time_attribute_type, aggregates_mask, finalized_positions, std::move(*closed_window), pending_outputs);
        }
        else
        {
            pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
            pending_input.reset();
        }
    }
    else if (pending_input->getChunkInfos().has<IdleMarker>() || pending_input->getChunkInfos().has<ActiveMarker>())
    {
        pending_outputs.push_back(convertMarker(std::move(*pending_input), outputs.front().getHeader()));
        pending_input.reset();
    }
    else
    {
        addStatesToWindows(std::move(*pending_input), window_states);
        pending_input.reset();
    }
}

WindowAggregationTransform::WindowAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_, const KeysCounterPtr & keys_counter_)
    : IProcessor({input_header_}, {output_header_})
    , params(params_)
    , grid(grid_)
    , time_attribute_type(output_header_->getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type)
    , aggregates_mask(getAggregatesMask(params.states_header, params.aggregates))
    , finalized_positions(findFinalizedPositions(params.finalized_header, *output_header_))
    , window_states(params_, grid_, keys_counter_)
{
    validateHeaderHasPaneStartColumn(*input_header_);
}

Block WindowAggregationTransform::transformHeader(const StreamingAggregationParams & params, const DataTypePtr & time_attribute_type)
{
    Block header;

    for (const auto & column : params.finalized_header)
        if (!isStreamColumnName(column.name))
            header.insert(column);

    for (const auto column : {StreamColumn::TimeAttribute, StreamColumn::WindowStart, StreamColumn::WindowEnd})
        header.insert({time_attribute_type->createColumn(), time_attribute_type, getStreamColumnName(column)});

    return header;
}

}
