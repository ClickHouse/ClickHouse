#pragma once

#include <Common/PODArray_fwd.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <base/defines.h>
#include <base/types.h>

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <type_traits>


namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// A native histogram sample as plain bytes read in place: this header, then the arrays of the histogram in the order that aligns
/// each of them: the counts of the positive buckets and of the negative ones (`Float64`), the custom values, the indexes of the
/// positive buckets and of the negative ones (`Int32`), then zero bytes up to a multiple of 8. The counts are `Float64` whatever
/// the sample was sent with: PromQL computes with float histograms only, so an integer histogram is converted when its record is
/// written.
///
/// A record starts at an address that is a multiple of 8. The fields go from the widest to the narrowest ones and fill the header,
/// so the compiler adds no padding. The same bytes are the serialized form of the record, little-endian.
struct TimeSeriesHistogramRecord
{
    /// The timestamp of the sample, whatever the type of the timestamps of its series is.
    Int64 timestamp;

    Float64 sum;
    Float64 zero_threshold;
    Float64 count;
    Float64 zero_count;

    UInt32 num_positive;
    UInt32 num_negative;
    UInt32 num_custom_values;
    Int8 schema;
    UInt8 counter_reset_hint;

    /// Always zero: the last bytes of the header, which the compiler would otherwise leave unset.
    UInt16 padding;

    /// The record at `bytes`, which must be aligned for it.
    static const TimeSeriesHistogramRecord & at(const char * bytes)
    {
        chassert(reinterpret_cast<uintptr_t>(bytes) % alignof(TimeSeriesHistogramRecord) == 0);
        return *reinterpret_cast<const TimeSeriesHistogramRecord *>(bytes);
    }

    static TimeSeriesHistogramRecord & at(char * bytes)
    {
        chassert(reinterpret_cast<uintptr_t>(bytes) % alignof(TimeSeriesHistogramRecord) == 0);
        return *reinterpret_cast<TimeSeriesHistogramRecord *>(bytes);
    }

    /// The number of bytes of the record of sample `row` of `samples`.
    static size_t sizeInBytes(const TimeSeriesHistogramPayloadColumnsView & samples, size_t row);

    /// Writes the record of sample `row` of `samples` with the timestamp `timestamp_` to `to`, which is aligned for it and has
    /// `sizeInBytes(samples, row)` bytes.
    static TimeSeriesHistogramRecord & write(
        char * to, Int64 timestamp_, const TimeSeriesHistogramPayloadColumnsView & samples, size_t row);

    /// The number of bytes of the record, the zero bytes after its arrays included.
    [[nodiscard]] size_t sizeInBytes() const;

    /// The bytes after the timestamp: the same in two records of one histogram.
    [[nodiscard]] std::string_view payload() const;

    /// Appends the histogram to the columns of `to` as one row, a float histogram.
    void insertInto(const TimeSeriesHistogramPayloadColumnsMutableView & to) const;

    /// Writes the number of the bytes of the record as a VarUInt, then the bytes, little-endian. The first byte written is never
    /// zero: a record has at least its header.
    void serialize(WriteBuffer & out) const;

    /// Reads into `to` what `serialize` wrote. Throws INCORRECT_DATA unless it is a record that is safe to read.
    static void deserialize(PODArray<char> & to, ReadBuffer & in);
};

/// The sum of the sizes of the fields: the header has no padding but its own.
static_assert(sizeof(TimeSeriesHistogramRecord) == 56);
static_assert(alignof(TimeSeriesHistogramRecord) == 8);
static_assert(std::is_trivially_copyable_v<TimeSeriesHistogramRecord>);
static_assert(std::is_standard_layout_v<TimeSeriesHistogramRecord>);

}
