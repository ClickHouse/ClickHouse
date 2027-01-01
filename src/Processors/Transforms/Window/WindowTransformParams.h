#pragma once

#include <WindowFunctions/Common/WindowFunctionRequirements.h>
#include <WindowFunctions/Common/WindowFunctionSettings.h>

#include <Interpreters/WindowDescription.h>

#include <Common/VectorWithMemoryTracking.h>

#include <Core/Block.h>

#include <optional>

namespace DB
{

/// The positions of the columns with the bounds of a RANGE OFFSET frame. A bound that is not an offset, or that no function
/// reads, has no column.
struct RangeBoundPositions
{
    std::optional<size_t> begin;
    std::optional<size_t> end;
};

struct WindowTransformParams
{
    /// The positions are in the input header.
    const PositionalWindowDescription window_description;
    const WindowFunctionSettings function_settings;
    const VectorWithMemoryTracking<size_t> partition_by_indices;
    const VectorWithMemoryTracking<size_t> order_by_indices;
    /// The first columns of the input that the output has too. The columns after them are the bounds of a RANGE OFFSET frame.
    const size_t passthrough_columns;
    const VectorWithMemoryTracking<bool> should_materialize;
    const WindowFunctionRequirements requirements;
    const bool needs_peer_group_indexes;
    const size_t range_begin_bound_index;
    const size_t range_end_bound_index;

public:
    static WindowTransformParams create(
        const Block & input_header,
        PositionalWindowDescription window_description,
        const RangeBoundPositions & range_bounds,
        size_t passthrough_columns,
        WindowFunctionSettings settings);
};

}
