#include <Core/TimeSeries/TimeSeriesFloatHistogramKahanSum.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/defines.h>


namespace DB
{

TimeSeriesFloatHistogramKahanSum::TimeSeriesFloatHistogramKahanSum(const View & view, size_t row)
{
    value.assign(view, row);
}

void TimeSeriesFloatHistogramKahanSum::add(const View & view, size_t row)
{
    value.kahanAdd(view, row, compensationForAddition());
}

void TimeSeriesFloatHistogramKahanSum::add(const TimeSeriesFloatHistogramKahanSum & other)
{
    chassert(&other != this);
    value.kahanAdd(other.value, other.compensation ? &*other.compensation : nullptr, compensationForAddition());
}

void TimeSeriesFloatHistogramKahanSum::multiply(Float64 factor)
{
    value.multiply(factor);
    if (compensation)
        compensation->multiply(factor);
}

void TimeSeriesFloatHistogramKahanSum::divide(Float64 divisor)
{
    value.divide(divisor);
    if (compensation)
        compensation->divide(divisor);
}

bool TimeSeriesFloatHistogramKahanSum::usesCustomBuckets() const
{
    return value.usesCustomBuckets();
}

bool TimeSeriesFloatHistogramKahanSum::hasOverflow() const
{
    return value.hasOverflow();
}

void TimeSeriesFloatHistogramKahanSum::getResult(TimeSeriesHistogramAccumulator & result) const
{
    result = value;
    if (compensation)
        result.addCompensation(*compensation);
}

void TimeSeriesFloatHistogramKahanSum::serialize(WriteBuffer & buf) const
{
    value.serialize(buf);
    writeBinaryLittleEndian(UInt8{compensation.has_value()}, buf);
    if (compensation)
        compensation->serialize(buf);
}

TimeSeriesFloatHistogramKahanSum TimeSeriesFloatHistogramKahanSum::deserialize(ReadBuffer & buf)
{
    TimeSeriesFloatHistogramKahanSum result;
    result.value.deserialize(buf);
    UInt8 has_compensation = 0;
    readBinaryLittleEndian(has_compensation, buf);
    if (has_compensation != 0)
        result.compensation.emplace().deserialize(buf, result.value);
    return result;
}

TimeSeriesHistogramAccumulator::Compensation & TimeSeriesFloatHistogramKahanSum::compensationForAddition()
{
    if (!compensation)
        compensation.emplace(value);
    return *compensation;
}

}
