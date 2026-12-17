#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>

#include <memory>
#include <utility>


namespace DB
{

/// A set of tags of a time series: pairs (tag_name, tag_value) sorted by tag name.
using TimeSeriesTagNamesAndValues = VectorWithMemoryTracking<std::pair<String, String>>;
using TimeSeriesTagNamesAndValuesPtr = std::shared_ptr<const TimeSeriesTagNamesAndValues>;

}
