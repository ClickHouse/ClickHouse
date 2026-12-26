#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <chrono>

namespace DB
{

class Field;
class IDataType;

/// The length of one time unit of the time attribute type: a day for Date and Date32, a second for DateTime, a tick for DateTime64.
ALWAYS_INLINE std::chrono::nanoseconds getTimeUnit(const IDataType & time_attribute_type);

/// value + delta.
ALWAYS_INLINE Int64 addTimeUnits(Int64 value, Int64 delta);

/// Convert time attribute into the time unit.
ALWAYS_INLINE Int64 toTimeUnits(const Field & value, const IDataType & time_attribute_type);

/// The reverse of toTimeUnits.
ALWAYS_INLINE Field fromTimeUnits(Int64 units, const IDataType & time_attribute_type);

/// Convert a time point into the time attribute.
ALWAYS_INLINE Field fromTimePoint(std::chrono::system_clock::time_point time_point, const IDataType & time_attribute_type);

}
