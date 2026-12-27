#pragma once

#include <DataTypes/IDataType.h>
#include <base/Decimal.h>

#include <limits>
#include <type_traits>


namespace DB
{

/// The smallest and the largest timestamps representable in a column of time series timestamps with values of `TimestampType`
/// (`DateTime64`, or `UInt32` for `DateTime` and `UInt32`): the unsigned types can't hold timestamps before 1970 or after 2106.
template <typename TimestampType>
constexpr TimestampType timeSeriesMinRepresentableTime()
{
    if constexpr (std::is_unsigned_v<TimestampType>)
        return 0;
    else
        return static_cast<TimestampType>(std::numeric_limits<Int64>::min());
}

template <typename TimestampType>
constexpr TimestampType timeSeriesMaxRepresentableTime()
{
    if constexpr (std::is_unsigned_v<TimestampType>)
        return std::numeric_limits<TimestampType>::max();
    else
        return static_cast<TimestampType>(std::numeric_limits<Int64>::max());
}

/// The same for a data type of timestamps (`DateTime64`, `DateTime` or `UInt32`), as values with the scale of that type.
inline DateTime64 timeSeriesMinRepresentableTime(const DataTypePtr & timestamp_type)
{
    if (isDateTime64(timestamp_type))
        return timeSeriesMinRepresentableTime<DateTime64>();
    chassert(isDateTime(timestamp_type) || isUInt32(timestamp_type));
    return DateTime64{timeSeriesMinRepresentableTime<UInt32>()};
}

inline DateTime64 timeSeriesMaxRepresentableTime(const DataTypePtr & timestamp_type)
{
    if (isDateTime64(timestamp_type))
        return timeSeriesMaxRepresentableTime<DateTime64>();
    chassert(isDateTime(timestamp_type) || isUInt32(timestamp_type));
    return DateTime64{timeSeriesMaxRepresentableTime<UInt32>()};
}

}
