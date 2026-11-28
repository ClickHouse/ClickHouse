#pragma once

#include <optional>

#include <Processors/QueryPlan/RuntimeFilterGeometry.h>
#include <Processors/QueryPlan/RuntimeFilterTypes.h>
#include <base/types.h>

namespace DB
{

struct RuntimeFilterBuildOptions
{
    RuntimeFilterGeometry geometry;
    RuntimeFilterPolarity polarity;
    bool track_key_range;
    std::optional<UInt64> distinct_keys_hint;
    bool distinct_keys_hint_matches_filter_key;
    /// Keep only the exact set of keys, which is dropped when the keys do not fit into it, and never switch to an
    /// approximate filter. Building that would cost a pass over every key, which a join reading its sides at once
    /// (`full_sorting_merge`) waits for. Not serialized: a deserialized step builds the default filter.
    bool exact_values_only = false;
};

}
