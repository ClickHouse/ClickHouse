#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <string_view>


namespace DB
{

/// The parsed `samples_downsampling_periods` setting, the levels in the order of their offsets.
struct TimeSeriesDownsamplingPeriods
{
    /// A level `offset:interval`.
    struct Level
    {
        UInt64 offset_seconds = 0;
        UInt64 interval_seconds = 0;
    };

    VectorWithMemoryTracking<Level> levels;

    /// Throws `INVALID_SETTING_VALUE` for a wrong value.
    static TimeSeriesDownsamplingPeriods parse(std::string_view text);
};

}
