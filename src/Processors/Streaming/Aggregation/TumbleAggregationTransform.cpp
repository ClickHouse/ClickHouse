#include <Processors/Streaming/Aggregation/TumbleAggregationTransform.h>
#include <Processors/Streaming/Aggregation/Panes/AssignPanesTransform.h>

#include <Core/Streaming/StreamColumns.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnsNumber.h>

#include <Common/Exception.h>
#include <Common/assert_cast.h>

#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr size_t pane_start_position = 0;

void validateInputHeader(const Block & input_header)
{
    const bool has_pane_start = input_header.columns() > pane_start_position
                             && input_header.getByPosition(pane_start_position).name == PaneStartColumn::name;
    if (!has_pane_start)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The input of TumbleAggregationTransform must have the column {} at position {}: {}",
            PaneStartColumn::name,
            pane_start_position,
            input_header.dumpStructure());
}

VectorWithMemoryTracking<size_t> findFinalizedPositions(const Block & finalized_header, const Block & output_header)
{
    return output_header.getNames()
        | std::views::filter([](const String & name) { return !isStreamColumnName(name); })
        | std::views::transform([&](const String & name) { return finalized_header.getPositionByName(name); })
        | std::ranges::to<VectorWithMemoryTracking<size_t>>();
}

Int64 getWindowStart(const IColumn & window_starts)
{
    return assert_cast<const ColumnInt64 &>(window_starts).getData()[0];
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

}

void TumbleAggregationTransform::transform(Chunk & chunk)
{
    const size_t rows = chunk.getNumRows();
    const Int64 window_start = getWindowStart(*chunk.getColumns()[pane_start_position]);
    const Int64 window_end = addTimeUnits(window_start, grid.size);
    const Int64 time_attribute = addTimeUnits(window_end, -1);
    chunk.erase(pane_start_position);

    finalizeChunk(chunk, aggregates_mask, params.finalized_header);
    const auto finalized_columns = chunk.detachColumns();

    auto columns = makeStreamColumns(time_attribute_type, time_attribute, window_start, window_end, rows);
    for (const size_t position : finalized_positions)
        columns.push_back(finalized_columns[position]);

    chunk.setColumns(std::move(columns), rows);
}

String TumbleAggregationTransform::getName() const
{
    return "TumbleAggregationTransform";
}

TumbleAggregationTransform::TumbleAggregationTransform(SharedHeader input_header_, SharedHeader output_header_, const StreamingAggregationParams & params_, const PaneGrid & grid_)
    : ISimpleTransform(input_header_, output_header_, /*skip_empty_chunks_=*/false)
    , params(params_)
    , grid(grid_)
    , time_attribute_type(output_header_->getByName(getStreamColumnName(StreamColumn::TimeAttribute)).type)
    , aggregates_mask(getAggregatesMask(params.intermediate_header, params.aggregates))
    , finalized_positions(findFinalizedPositions(params.finalized_header, *output_header_))
{
    validateInputHeader(*input_header_);
}

Block TumbleAggregationTransform::transformHeader(const StreamingAggregationParams & params, const DataTypePtr & time_attribute_type)
{
    Block header;

    for (const auto column : {StreamColumn::TimeAttribute, StreamColumn::WindowStart, StreamColumn::WindowEnd})
        header.insert({time_attribute_type->createColumn(), time_attribute_type, getStreamColumnName(column)});

    for (const auto & column : params.finalized_header)
        if (!isStreamColumnName(column.name))
            header.insert(column);

    return header;
}

}
