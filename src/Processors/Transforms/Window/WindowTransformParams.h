#pragma once

#include <WindowFunctions/Common/WindowFunctionRequirements.h>
#include <WindowFunctions/Common/WindowFunctionSettings.h>

#include <Interpreters/WindowDescription.h>

#include <Common/VectorWithMemoryTracking.h>

#include <Core/Block.h>

namespace DB
{

struct WindowTransformParams
{
    const Block input_header;
    const WindowDescription window_description;
    const VectorWithMemoryTracking<WindowFunctionDescription> functions;
    const WindowFunctionSettings function_settings;
    const VectorWithMemoryTracking<size_t> partition_by_indices;
    const VectorWithMemoryTracking<size_t> order_by_indices;
    const VectorWithMemoryTracking<size_t> passthrough_indices;
    const VectorWithMemoryTracking<bool> should_materialize;
    const WindowFunctionRequirements requirements;
    const bool needs_peer_group_indexes;
    const size_t range_begin_bound_index;
    const size_t range_end_bound_index;

public:
    static WindowTransformParams create(
        const Block & input_header,
        const Block & output_header,
        WindowDescription window_description,
        VectorWithMemoryTracking<WindowFunctionDescription> functions,
        WindowFunctionSettings settings);
};

}
