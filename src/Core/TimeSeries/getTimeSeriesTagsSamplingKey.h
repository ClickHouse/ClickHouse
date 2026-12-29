#pragma once

#include <Core/TimeSeries/TimeSeriesTagNamesAndValues.h>


namespace DB
{

/// Returns the sampling key for a sorted set of tags: a stable UInt64 hash derived from the tags.
/// It's intended as a deterministic sort key for sampling operations like `limitk` and `limit_ratio`.
UInt64 getTimeSeriesTagsSamplingKey(const TimeSeriesTagNamesAndValues & tags);

}
