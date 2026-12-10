#pragma once

#include <Common/PODArray_fwd.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>
#include <base/defines.h>
#include <base/types.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <type_traits>


namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// A native histogram as plain bytes read in place: this header, then the arrays of the histogram in the order that aligns each
/// of them: the counts of the positive buckets and of the negative ones (`Float64`), the custom values, the indexes of the
/// positive buckets and of the negative ones (`Int32`), then zero bytes up to a multiple of 8. The counts are `Float64` whatever
/// the sample was sent with: PromQL computes with float histograms only, so an integer histogram is converted when its record is
/// written.
///
/// A record starts at an address that is a multiple of 8. The fields go from the widest to the narrowest ones and fill the header,
/// so the compiler adds no padding. The same bytes are the serialized form of the record, little-endian.
struct TimeSeriesHistogramRecord
{
    /// The timestamp of the sample, whatever the type of the timestamps of its series is. A computed histogram has none.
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

    /// The arrays of a histogram that a record is written from.
    struct Arrays
    {
        std::span<const Int32> positive_indexes;
        std::span<const Float64> positive_counts;
        std::span<const Int32> negative_indexes;
        std::span<const Float64> negative_counts;
        std::span<const Float64> custom_values;
    };

    /// Where the arrays of a record are, in bytes from its beginning. The arrays of 8-byte elements come first, so each array is
    /// aligned for its elements.
    struct ArrayOffsets
    {
        UInt64 positive_counts;
        UInt64 negative_counts;
        UInt64 custom_values;
        UInt64 positive_indexes;
        UInt64 negative_indexes;

        /// The end of the arrays. Zero bytes follow up to `size`.
        UInt64 end;

        /// The number of bytes of the record, a multiple of 8.
        UInt64 size;
    };

    /// The numbers of elements of a record are 32-bit, so the offsets fit 64 bits whatever they are.
    static constexpr ArrayOffsets arrayOffsets(UInt64 num_positive_, UInt64 num_negative_, UInt64 num_custom_values_)
    {
        const UInt64 positive_counts = sizeof(TimeSeriesHistogramRecord);
        const UInt64 negative_counts = positive_counts + sizeof(Float64) * num_positive_;
        const UInt64 custom_values = negative_counts + sizeof(Float64) * num_negative_;
        const UInt64 positive_indexes = custom_values + sizeof(Float64) * num_custom_values_;
        const UInt64 negative_indexes = positive_indexes + sizeof(Int32) * num_positive_;
        const UInt64 end = negative_indexes + sizeof(Int32) * num_negative_;
        return {
            .positive_counts = positive_counts,
            .negative_counts = negative_counts,
            .custom_values = custom_values,
            .positive_indexes = positive_indexes,
            .negative_indexes = negative_indexes,
            .end = end,
            .size = (end + (alignof(Int64) - 1)) & ~(alignof(Int64) - 1)};
    }

    [[nodiscard]] ArrayOffsets arrayOffsets() const { return arrayOffsets(num_positive, num_negative, num_custom_values); }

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

    /// The number of bytes of the record of sample `row` of `samples`, or of a record with the arrays `arrays`.
    static size_t sizeInBytes(const TimeSeriesHistogramPayloadColumnsView & samples, size_t row);
    static size_t sizeInBytes(const Arrays & arrays);

    /// Writes the record of sample `row` of `samples` with the timestamp `timestamp_` to `to`, which is aligned for it and has
    /// `sizeInBytes(samples, row)` bytes.
    static TimeSeriesHistogramRecord & write(
        char * to, Int64 timestamp_, const TimeSeriesHistogramPayloadColumnsView & samples, size_t row);

    /// Writes a record with the fields of `header` other than the numbers of elements, and with the arrays `arrays`, to `to`,
    /// which is aligned for it, has `sizeInBytes(arrays)` bytes and doesn't overlap `header` or `arrays`.
    static TimeSeriesHistogramRecord & write(char * to, const TimeSeriesHistogramRecord & header, const Arrays & arrays);

    /// Writes a record with the fields of `header` other than the numbers of elements, with the custom values `custom_values` and
    /// with `num_positive_` positive and `num_negative_` negative buckets, whose indexes and counts are left unset: the caller sets
    /// them. `to` is aligned for the record, has the bytes of a record with these numbers of elements (see `arrayOffsets`) and
    /// doesn't overlap `header` or `custom_values`.
    static TimeSeriesHistogramRecord & writeWithUnsetBuckets(
        char * to,
        const TimeSeriesHistogramRecord & header,
        size_t num_positive_,
        size_t num_negative_,
        std::span<const Float64> custom_values);

    /// The number of bytes of the record, the zero bytes after its arrays included.
    [[nodiscard]] size_t sizeInBytes() const { return arrayOffsets().size; }

    /// The bytes after the timestamp: the same in two records of one histogram.
    [[nodiscard]] std::string_view payload() const;

    /// Appends the histogram to the columns of `to` as one row, a float histogram.
    void insertInto(const TimeSeriesHistogramPayloadColumnsMutableView & to) const;

    [[nodiscard]] TimeSeriesHistogramCounterResetHint counterResetHint() const
    {
        return TimeSeriesHistogramCounterResetHint{static_cast<Int8>(counter_reset_hint)};
    }

    /// The arrays of the histogram, read in place.
    [[nodiscard]] std::span<const Float64> positiveCounts() const { return {arrayAt<Float64>(arrayOffsets().positive_counts), num_positive}; }
    [[nodiscard]] std::span<const Float64> negativeCounts() const { return {arrayAt<Float64>(arrayOffsets().negative_counts), num_negative}; }
    [[nodiscard]] std::span<const Float64> customValues() const { return {arrayAt<Float64>(arrayOffsets().custom_values), num_custom_values}; }
    [[nodiscard]] std::span<const Int32> positiveIndexes() const { return {arrayAt<Int32>(arrayOffsets().positive_indexes), num_positive}; }
    [[nodiscard]] std::span<const Int32> negativeIndexes() const { return {arrayAt<Int32>(arrayOffsets().negative_indexes), num_negative}; }

    /// The arrays of the buckets of a histogram that is changed in place.
    [[nodiscard]] std::span<Float64> positiveCounts() { return {arrayAt<Float64>(arrayOffsets().positive_counts), num_positive}; }
    [[nodiscard]] std::span<Float64> negativeCounts() { return {arrayAt<Float64>(arrayOffsets().negative_counts), num_negative}; }
    [[nodiscard]] std::span<Int32> positiveIndexes() { return {arrayAt<Int32>(arrayOffsets().positive_indexes), num_positive}; }
    [[nodiscard]] std::span<Int32> negativeIndexes() { return {arrayAt<Int32>(arrayOffsets().negative_indexes), num_negative}; }

    /// Keeps the first `new_num_positive` positive buckets and the first `new_num_negative` negative ones, neither more than the
    /// record has, and closes the gaps between the arrays, in place. The record gets smaller or keeps its size.
    void shrinkBuckets(size_t new_num_positive, size_t new_num_negative);

    /// Writes the number of the bytes of the record as a VarUInt, then the bytes, little-endian. The first byte written is never
    /// zero: a record has at least its header.
    void serialize(WriteBuffer & out) const;

    /// Reads into `to` what `serialize` wrote. Throws INCORRECT_DATA unless it is a record that is safe to read.
    static void deserialize(PODArray<char> & to, ReadBuffer & in);

    /// The same, but the record is appended to `to`, which holds records one after another.
    static void deserializeAndAppend(PODArray<char> & to, ReadBuffer & in);

private:
    template <typename Element>
    [[nodiscard]] const Element * arrayAt(UInt64 offset) const
    {
        return reinterpret_cast<const Element *>(reinterpret_cast<const char *>(this) + offset);
    }

    template <typename Element>
    [[nodiscard]] Element * arrayAt(UInt64 offset)
    {
        return reinterpret_cast<Element *>(reinterpret_cast<char *>(this) + offset);
    }
};

/// The sum of the sizes of the fields: the header has no padding but its own.
static_assert(sizeof(TimeSeriesHistogramRecord) == 56);
static_assert(alignof(TimeSeriesHistogramRecord) == 8);
static_assert(std::is_trivially_copyable_v<TimeSeriesHistogramRecord>);
static_assert(std::is_standard_layout_v<TimeSeriesHistogramRecord>);

}
