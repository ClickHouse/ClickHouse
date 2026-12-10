#pragma once

#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumnsView.h>

#include <span>


namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// A native histogram that PromQL computes: a record (TimeSeriesHistogramRecord) in its own memory, which the operations change in
/// place. The operands are samples read in place from their records or from payload columns. The operations are Prometheus's, with
/// the floating point operations in the same order, so that the results are bit-identical. A histogram with custom buckets has
/// neither a zero bucket nor negative buckets.
///
/// An operation that changes the number of buckets moves the arrays of the record, so the spans of `get` are valid only until the
/// next operation.
class TimeSeriesHistogramAccumulator
{
public:
    using Record = TimeSeriesHistogramRecord;
    using View = TimeSeriesHistogramPayloadColumnsView;

    /// The compensation terms of a sum of histograms computed by `kahanAdd` (see `timeSeriesKahanAdd`): those of the scalars, and
    /// those of the buckets of the sum position by position, `positive[i]` for bucket `i` of the positive buckets of the sum.
    /// Prometheus's compensation histogram also has a counter reset hint, left out: it is the hint of some of the summed histograms,
    /// which can't change the hint of the sum.
    struct Compensation
    {
        using BucketCompensation = VectorWithMemoryTracking<Float64>;

        Float64 zero_count = 0;
        Float64 count = 0;
        Float64 sum = 0;
        BucketCompensation positive;
        BucketCompensation negative;

        Compensation() = default;

        /// The zero terms of the buckets of `histogram`: those of a sum before its first `kahanAdd`.
        explicit Compensation(const TimeSeriesHistogramAccumulator & histogram);

        void multiply(Float64 factor);
        void divide(Float64 divisor);

        void serialize(WriteBuffer & buf) const;

        /// Throws INCORRECT_DATA unless it has as many buckets as the sum `histogram`.
        void deserialize(ReadBuffer & buf, const TimeSeriesHistogramAccumulator & histogram);
    };

    TimeSeriesHistogramAccumulator() = default;

    /// Copies the histogram only: the memory kept for the next operations is not a part of it.
    TimeSeriesHistogramAccumulator(const TimeSeriesHistogramAccumulator & other);
    TimeSeriesHistogramAccumulator & operator=(const TimeSeriesHistogramAccumulator & other);

    TimeSeriesHistogramAccumulator(TimeSeriesHistogramAccumulator && other) noexcept = default;
    TimeSeriesHistogramAccumulator & operator=(TimeSeriesHistogramAccumulator && other) noexcept = default;

    /// The histogram. There must be one: `assign` or `deserialize` was called.
    [[nodiscard]] const Record & get() const
    {
        chassert(!bytes.empty());
        return Record::at(bytes.data());
    }

    [[nodiscard]] Record & get()
    {
        chassert(!bytes.empty());
        return Record::at(bytes.data());
    }

    /// Replaces the histogram with the one of `record`, or with sample `row` of `view`, which must be a float histogram: throws
    /// BAD_ARGUMENTS for an integer one. Throws INCORRECT_DATA for a schema that is neither exponential nor custom, as the
    /// operations below do for such an operand.
    void assign(const Record & record);
    void assign(const View & view, size_t row);

    void setCounterResetHint(TimeSeriesHistogramCounterResetHint hint);

    [[nodiscard]] bool usesCustomBuckets() const;

    /// Merges the buckets into the buckets of the exponential `target_schema`, which must not be greater than the schema.
    /// Throws INCORRECT_DATA for a `target_schema` that is not exponential.
    void reduceResolution(Int8 target_schema);

    /// `*this += record` and `*this -= record`: both must have custom buckets or both exponential buckets.
    void add(const Record & record);
    void subtract(const Record & record);

    /// `subtract` of an empty histogram with the schema and the custom bounds of `record`.
    void subtractEmptyLike(const Record & record);

    /// `*this += sample` with Kahan-Babuska-Neumaier summation, for sample `row` of `view`, a float histogram as for `assign`, or
    /// for the sum `other` with the compensation terms of its own, null if it has none. `compensation` holds the terms of `*this`,
    /// which TimeSeriesFloatHistogramKahanSum manages for a sum. Throws LOGICAL_ERROR unless the terms have one entry per bucket of
    /// their histogram. Both must have custom buckets or both exponential buckets.
    void kahanAdd(const View & view, size_t row, Compensation & compensation);
    void kahanAdd(const TimeSeriesHistogramAccumulator & other, const Compensation * other_compensation, Compensation & compensation);

    /// Adds the compensation terms of `kahanAdd`, giving the compensated sum. Throws LOGICAL_ERROR unless they have one entry per
    /// bucket.
    void addCompensation(const Compensation & compensation);

    /// Scale the sum and every count.
    void multiply(Float64 factor);
    void divide(Float64 divisor);

    /// Removes the empty buckets.
    void compact();

    /// Whether a count, the sum or a custom bound is infinite.
    [[nodiscard]] bool hasOverflow() const;

    /// Whether `current` is a counter reset after `previous`, judged by the counts only, whatever the counter reset hints of the
    /// samples are. It differs from `TimeSeriesHistogramCounterResetRule::detectResetForStorage`, which decides the hint stored with
    /// a sample, e.g. on mismatched custom bounds: a reset there, compared up to the common bounds here.
    [[nodiscard]] static bool detectResetForQuery(const Record & previous, const Record & current);

    /// Writes the record of the histogram (see `TimeSeriesHistogramRecord::serialize`).
    void serialize(WriteBuffer & buf) const;

    /// Throws INCORRECT_DATA unless it reads a record that is safe to read, with an exponential or custom schema.
    void deserialize(ReadBuffer & buf);

private:
    /// `*this += other`, or `*this -= other` if `subtract`, where `other` is the histogram with the fields of `header` other than
    /// the numbers of elements and with the arrays `arrays`. `compensation` holds the compensation terms of `*this`, null for a
    /// plain sum; with them the sum is by Kahan-Babuska-Neumaier, and `other_compensation` holds the terms of `other`, null for an
    /// operand without them.
    void addOrSubtract(
        const Record & header,
        const Record::Arrays & arrays,
        bool subtract,
        Compensation * compensation,
        const Compensation * other_compensation);

    /// `reduceResolution` and `compact` that keep the compensation terms `compensation` of a sum, null for a histogram without
    /// them, in line with the buckets.
    void reduceResolution(Int8 target_schema, Compensation * compensation);
    void compact(Compensation * compensation);

    /// Empties the buckets within the zero bucket, whose counts the zero count includes, with their terms of `compensation`.
    void trimBucketsInZeroBucket(Compensation * compensation);

    /// Removes the zero bucket and the negative buckets of a histogram with custom buckets.
    void removeUnusedPartsOfCustomBuckets();

    /// Keeps the first buckets of each side (see `Record::shrinkBuckets`).
    void shrinkBuckets(size_t num_positive, size_t num_negative);

    /// Starts the next record of the histogram in `spare`: it has the fields of the current one, the custom values `custom_values`,
    /// which can be those of the current one, and `num_positive` and `num_negative` buckets, which the caller sets. Swapping
    /// `bytes` and `spare` makes it the histogram.
    Record & startNextRecord(size_t num_positive, size_t num_negative, std::span<const Float64> custom_values);

    /// The record.
    PODArray<char> bytes;

    /// The memory of the next record (see `startNextRecord`), then the memory of the previous one. It is kept between the
    /// operations to be reused.
    PODArray<char> spare;
};

}
