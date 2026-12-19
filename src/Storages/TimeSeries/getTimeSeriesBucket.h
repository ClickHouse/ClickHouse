#pragma once

#include <Common/DateLUTImpl.h>
#include <base/Decimal.h>


namespace DB
{

/// Returns the time bucket containing a timestamp, as it's stored in the column `bucket` of the inner tables of a TimeSeries table.
/// With `end_inclusive_buckets` (see `TimeSeriesSettings::hasEndInclusiveBuckets`) it's the end of the bucket: the timestamp
/// rounded up to a multiple of `bucket_step`. Otherwise it's the start of the bucket: the timestamp rounded down.
/// If such a multiple is out of the range of the timestamp type (see Core/TimeSeries/TimeSeriesTimestampLimits.h),
/// the bucket is the limit of that range: a bucket always contains its timestamps.
/// The timestamp, the step and the result have the scale of the timestamp type.
inline Decimal64 getTimeSeriesBucket(
    Decimal64 timestamp, Decimal64 bucket_step, bool end_inclusive_buckets, DateTime64 min_representable_time, DateTime64 max_representable_time)
{
    if (end_inclusive_buckets)
    {
        /// The rounding saturates near the maximum of Int64, then the result is less than the timestamp.
        const Int64 bucket = DateLUTImpl::roundUpToMultiple(timestamp.value, bucket_step.value);
        if ((bucket < timestamp.value) || (bucket > max_representable_time.value))
            return max_representable_time;
        return Decimal64(bucket);
    }

    /// The rounding saturates near the minimum of Int64, then the result is greater than the timestamp.
    const Int64 bucket = DateLUTImpl::roundDownToMultiple(timestamp.value, bucket_step.value);
    if ((bucket > timestamp.value) || (bucket < min_representable_time.value))
        return min_representable_time;
    return Decimal64(bucket);
}

}
