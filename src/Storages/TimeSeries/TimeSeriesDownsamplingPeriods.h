#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <string_view>


namespace DB
{

/// A level `offset:interval` of the `samples_downsampling_periods` setting.
struct TimeSeriesDownsamplingLevel
{
    UInt64 offset_seconds = 0;
    UInt64 interval_seconds = 0;
};

/// The parsed `samples_downsampling_periods` setting, the levels in the order of their offsets.
struct TimeSeriesDownsamplingPeriods
{
    VectorWithMemoryTracking<TimeSeriesDownsamplingLevel> levels;

    /// Throws `INVALID_SETTING_VALUE` for a wrong value.
    static TimeSeriesDownsamplingPeriods parse(std::string_view text);

    /// Checks the levels against the bucket step of the samples table and the minimum first offset.
    void validateForTable(UInt64 bucket_step_seconds, UInt64 min_offset_seconds) const;
};

}
