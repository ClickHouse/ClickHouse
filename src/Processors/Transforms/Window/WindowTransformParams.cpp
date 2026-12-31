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

/// The position of the bound column of a RANGE OFFSET frame that the functions read, which has exactly one ORDER BY key. Zero for any other bound.
size_t findRangeBound(const Block & header, const WindowDescription & description, const WindowFunctionRequirements & requirements, WindowFrame::BoundaryType bound_type, const String & bound_column_name)
{
    const bool is_frame_read = requirements.frame_start || requirements.frame_end;
    if (!is_frame_read || description.frame.type != WindowFrame::FrameType::RANGE || bound_type != WindowFrame::BoundaryType::Offset)
        return 0;

    const ColumnWithTypeAndName & key = header.getByName(description.order_by[0].column_name);
    const ColumnWithTypeAndName & bound = header.getByName(bound_column_name);
    if (!key.column->structureEquals(*bound.column))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The bound column '{}' of type {} cannot be compared with the ORDER BY column '{}' of type {}",
            bound.name, bound.type->getName(), key.name, key.type->getName());

    return header.getPositionByName(bound_column_name);
}

VectorWithMemoryTracking<size_t> findPassthroughPositions(const Block & input_header, const Block & output_header)
{
    VectorWithMemoryTracking<size_t> positions;
    for (size_t position = 0; position < input_header.columns(); ++position)
        if (output_header.has(input_header.getByPosition(position).name))
            positions.push_back(position);

    return positions;
}

Block materializeHeader(Block header)
{
    const auto materialized_columns = header.getColumns()
        | std::views::transform([](const ColumnPtr & column) { return column->convertToFullColumnIfConst(); })
        | std::ranges::to<Columns>();

    header.setColumns(materialized_columns);
    return header;
}

VectorWithMemoryTracking<size_t> findPositions(const Block & header, const SortDescription & description)
{
    return description
        | std::views::transform([&](const SortColumnDescription & column) { return header.getPositionByName(column.column_name); })
        | std::ranges::to<VectorWithMemoryTracking<size_t>>();
}

VectorWithMemoryTracking<bool> markColumnsToMaterialize(
    const Block & header,
    const SortDescription & partition_by,
    const SortDescription & order_by,
    const VectorWithMemoryTracking<WindowFunctionDescription> & functions,
    const Names & range_bound_columns)
{
    VectorWithMemoryTracking<bool> should_materialize(header.columns(), false);

    /// Compared across blocks to find the partition end.
    for (const auto & column : partition_by)
        should_materialize[header.getPositionByName(column.column_name)] = true;

    /// Compared across blocks for peer groups and with the bounds of a RANGE OFFSET frame.
    for (const auto & column : order_by)
        should_materialize[header.getPositionByName(column.column_name)] = true;

    /// Compared across blocks with the ORDER BY key.
    for (const auto & column_name : range_bound_columns)
        if (header.has(column_name))
            should_materialize[header.getPositionByName(column_name)] = true;

    /// Fed to aggregate functions, which cannot take wrapped columns.
    for (const auto & f : functions)
        for (const auto & argument_name : f.argument_names)
            should_materialize[header.getPositionByName(argument_name)] = true;

    return should_materialize;
}

WindowFunctionRequirements collectRequirements(const WindowDescription & description, const VectorWithMemoryTracking<WindowFunctionDescription> & functions)
{
    WindowFunctionRequirements requirements;
    for (const auto & function : functions)
    {
        if (function.general_function)
            requirements = unionOf(requirements, function.general_function->getRequirements(description));
        else
            requirements = unionOf(requirements, WindowFunctionRequirements{.frame_start = true, .frame_end = true});
    }

    return requirements;
}

bool needsPeerGroupIndexes(const WindowDescription & description, const WindowFunctionRequirements & requirements)
{
    const bool functions_read_peer_groups = requirements.peers_start || requirements.peers_end;
    const bool frame_reads_peer_groups = (requirements.frame_start || requirements.frame_end) && description.frame.type != WindowFrame::FrameType::ROWS;
    return functions_read_peer_groups || frame_reads_peer_groups;
}

}

WindowTransformParams WindowTransformParams::create(
    const Block & input_header,
    const Block & output_header,
    WindowDescription window_description,
    VectorWithMemoryTracking<WindowFunctionDescription> functions,
    WindowFunctionSettings settings)
{
    auto header = materializeHeader(input_header);
    auto partition_by_indices = findPositions(header, window_description.partition_by);
    auto order_by_indices = findPositions(header, window_description.order_by);
    auto passthrough_indices = findPassthroughPositions(header, output_header);
    auto range_begin_bound_column = window_description.getRangeBeginBoundColumnName();
    auto range_end_bound_column = window_description.getRangeEndBoundColumnName();
    auto should_materialize = markColumnsToMaterialize(header, window_description.partition_by, window_description.order_by, functions, {range_begin_bound_column, range_end_bound_column});
    auto requirements = collectRequirements(window_description, functions);
    auto range_begin_bound_index = findRangeBound(header, window_description, requirements, window_description.frame.begin_type, range_begin_bound_column);
    auto range_end_bound_index = findRangeBound(header, window_description, requirements, window_description.frame.end_type, range_end_bound_column);
    auto needs_peer_group_indexes = needsPeerGroupIndexes(window_description, requirements);

    return WindowTransformParams{
        std::move(header),
        std::move(window_description),
        std::move(functions),
        std::move(settings),
        std::move(partition_by_indices),
        std::move(order_by_indices),
        std::move(passthrough_indices),
        std::move(should_materialize),
        std::move(requirements),
        std::move(needs_peer_group_indexes),
        std::move(range_begin_bound_index),
        std::move(range_end_bound_index),
    };
}

}
