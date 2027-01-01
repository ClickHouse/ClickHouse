#include <Processors/Transforms/Window/WindowTransformParams.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Columns/IColumn.h>

#include <WindowFunctions/IGeneralWindowFunction.h>

#include <Common/Exception.h>

#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

/// Zero for a bound without a column: it is not read.
size_t checkRangeBound(const Block & header, const PositionalWindowDescription & description, std::optional<size_t> bound_position)
{
    if (!bound_position)
        return 0;

    /// A RANGE OFFSET frame has exactly one ORDER BY key.
    const ColumnWithTypeAndName & key = header.getByPosition(description.order_by.columns[0].column_number);
    const ColumnWithTypeAndName & bound = header.getByPosition(*bound_position);
    if (!key.column->structureEquals(*bound.column))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The bound column '{}' of type {} cannot be compared with the ORDER BY column '{}' of type {}",
            bound.name, bound.type->getName(), key.name, key.type->getName());

    return *bound_position;
}

Block materializeHeader(Block header)
{
    const auto materialized_columns = header.getColumns()
        | std::views::transform([](const ColumnPtr & column) { return column->convertToFullColumnIfConst(); })
        | std::ranges::to<Columns>();

    header.setColumns(materialized_columns);
    return header;
}

VectorWithMemoryTracking<size_t> getPositions(const PositionalSortDescription & description)
{
    return description
        | std::views::transform([](const PositionalSortColumnDescription & column) { return column.column_number; })
        | std::ranges::to<VectorWithMemoryTracking<size_t>>();
}

VectorWithMemoryTracking<bool> markColumnsToMaterialize(
    const Block & header, const PositionalWindowDescription & description, const RangeBoundPositions & range_bounds)
{
    VectorWithMemoryTracking<bool> should_materialize(header.columns(), false);

    /// Compared across blocks to find the partition end.
    for (const auto & column : description.partition_by)
        should_materialize[column.column_number] = true;

    /// Compared across blocks for peer groups and with the bounds of a RANGE OFFSET frame.
    for (const auto & column : description.order_by.columns)
        should_materialize[column.column_number] = true;

    /// Compared across blocks with the ORDER BY key.
    for (const auto & position : {range_bounds.begin, range_bounds.end})
        if (position)
            should_materialize[*position] = true;

    /// Fed to aggregate functions, which cannot take wrapped columns.
    for (const auto & function : description.functions)
        for (const size_t argument : function.arguments)
            should_materialize[argument] = true;

    return should_materialize;
}

WindowFunctionRequirements collectRequirements(const PositionalWindowDescription & description)
{
    WindowFunctionRequirements requirements;
    for (const auto & function : description.functions)
    {
        if (function.general_function)
            requirements = unionOf(requirements, function.general_function->getRequirements(description.frame));
        else
            requirements = unionOf(requirements, WindowFunctionRequirements{.frame_start = true, .frame_end = true});
    }

    return requirements;
}

bool needsPeerGroupIndexes(const PositionalWindowDescription & description, const WindowFunctionRequirements & requirements)
{
    const bool functions_read_peer_groups = requirements.peers_start || requirements.peers_end;
    const bool frame_reads_peer_groups = (requirements.frame_start || requirements.frame_end) && description.frame.type != WindowFrame::FrameType::ROWS;
    return functions_read_peer_groups || frame_reads_peer_groups;
}

}

WindowTransformParams WindowTransformParams::create(
    const Block & input_header,
    PositionalWindowDescription window_description,
    const RangeBoundPositions & range_bounds,
    size_t passthrough_columns,
    WindowFunctionSettings settings)
{
    const auto header = materializeHeader(input_header);
    auto partition_by_indices = getPositions(window_description.partition_by);
    auto order_by_indices = getPositions(window_description.order_by.columns);
    auto should_materialize = markColumnsToMaterialize(header, window_description, range_bounds);
    auto requirements = collectRequirements(window_description);
    auto needs_peer_group_indexes = needsPeerGroupIndexes(window_description, requirements);
    auto range_begin_bound_index = checkRangeBound(header, window_description, range_bounds.begin);
    auto range_end_bound_index = checkRangeBound(header, window_description, range_bounds.end);

    return WindowTransformParams{
        .window_description = std::move(window_description),
        .function_settings = std::move(settings),
        .partition_by_indices = std::move(partition_by_indices),
        .order_by_indices = std::move(order_by_indices),
        .passthrough_columns = passthrough_columns,
        .should_materialize = std::move(should_materialize),
        .requirements = requirements,
        .needs_peer_group_indexes = needs_peer_group_indexes,
        .range_begin_bound_index = range_begin_bound_index,
        .range_end_bound_index = range_end_bound_index,
    };
}

}
