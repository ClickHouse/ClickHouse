#pragma once

#include <Common/PODArray.h>
#include <Core/TimeSeries/TimeSeriesHistogramRecord.h>
#include <Core/TimeSeries/TimeSeriesHistogramsColumns.h>

#include <span>


namespace DB
{

/// A native histogram that PromQL computes: a record (TimeSeriesHistogramRecord) in its own memory, which the operations change in
/// place. The operands are samples read in place from their records. The operations are Prometheus's, with the floating point
/// operations in the same order, so that the results are bit-identical. A histogram with custom buckets has neither a zero bucket
/// nor negative buckets.
///
/// An operation that changes the number of buckets moves the arrays of the record, so the spans of `get` are valid only until the
/// next operation.
class TimeSeriesHistogramAccumulator
{
public:
    using Record = TimeSeriesHistogramRecord;

    /// The histogram. There must be one: `assign` was called.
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

    /// Replaces the histogram with the one of `record`. Throws INCORRECT_DATA for a schema that is neither exponential nor custom,
    /// as the operations below do for such a `record`.
    void assign(const Record & record);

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

    /// Scale the sum and every count.
    void multiply(Float64 factor);
    void divide(Float64 divisor);

    /// Removes the empty buckets.
    void compact();

    /// Whether `current` is a counter reset after `previous`, judged by the counts only, whatever the counter reset hints of the
    /// samples are. It differs from `TimeSeriesHistogramCounterResetRule::detectResetForStorage`, which decides the hint stored with
    /// a sample, e.g. on mismatched custom bounds: a reset there, compared up to the common bounds here.
    [[nodiscard]] static bool detectResetForQuery(const Record & previous, const Record & current);

private:
    /// `*this += other`, or `*this -= other` if `subtract`. With `other_is_empty` the operand is an empty histogram with the schema
    /// and the custom bounds of `other`.
    void addOrSubtract(const Record & other, bool subtract, bool other_is_empty);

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
