#pragma once

#include <Core/Field.h>
#include <Common/VectorWithMemoryTracking.h>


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

        /// The durations as they are written in the setting.
        String offset;
        String interval;
    };

    VectorWithMemoryTracking<Level> levels;

    /// Reads the map `offset -> interval` of the setting, in any order. Throws `INVALID_SETTING_VALUE` for a wrong value.
    static TimeSeriesDownsamplingPeriods fromMap(const Map & map);

    /// The map `offset -> interval` in the order of the offsets, which the table definition stores.
    Map toMap() const;
};

}
