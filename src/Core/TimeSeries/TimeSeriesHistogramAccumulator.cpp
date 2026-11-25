#include <Core/TimeSeries/TimeSeriesHistogramAccumulator.h>

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/TimeSeries/TimeSeriesFloatHistogramCustomBuckets.h>
#include <Core/TimeSeries/TimeSeriesHistogramBuckets.h>
#include <base/defines.h>

#include <algorithm>
#include <cmath>
#include <numeric>
#include <span>
#include <tuple>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{
    namespace Bounds = TimeSeriesHistogramBuckets;
    namespace CustomBuckets = TimeSeriesFloatHistogramCustomBuckets;
    using BucketsRef = CustomBuckets::BucketsRef;
    using Hint = TimeSeriesHistogramCounterResetHint;
    using Record = TimeSeriesHistogramRecord;

    /// A histogram the operations read in place: a sample or the histogram being computed. With custom buckets it has neither a
    /// zero bucket nor negative buckets.
    struct HistogramRef
    {
        Hint counter_reset_hint = Hint::Unknown;
        Int8 schema = 0;
        Float64 zero_threshold = 0;
        Float64 zero_count = 0;
        Float64 count = 0;
        Float64 sum = 0;
        BucketsRef positive;
        BucketsRef negative;
        std::span<const Float64> custom_values;
    };

    /// The bounds and the shifts of the arithmetic are defined for these schemas only.
    Int8 checkedSchema(Int8 schema)
    {
        if (!Bounds::isExponential(schema) && !Bounds::isCustomBuckets(schema))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "A native histogram has the invalid bucket schema {}: expected {}..{} for exponential buckets or {} for custom buckets",
                schema, Bounds::MIN_EXPONENTIAL_SCHEMA, Bounds::MAX_EXPONENTIAL_SCHEMA, Bounds::CUSTOM_BUCKETS_SCHEMA);
        return schema;
    }

    HistogramRef recordRef(const Record & record)
    {
        HistogramRef sample;
        sample.counter_reset_hint = record.counterResetHint();
        sample.schema = checkedSchema(record.schema);
        sample.count = record.count;
        sample.sum = record.sum;
        sample.positive = BucketsRef{.indexes = record.positiveIndexes(), .counts = record.positiveCounts()};
        /// Prometheus never reads the zero bucket and the negative buckets of a histogram with custom buckets.
        if (Bounds::isCustomBuckets(sample.schema))
        {
            sample.custom_values = record.customValues();
        }
        else
        {
            sample.zero_threshold = record.zero_threshold;
            sample.zero_count = record.zero_count;
            sample.negative = BucketsRef{.indexes = record.negativeIndexes(), .counts = record.negativeCounts()};
        }
        return sample;
    }

    /// An empty histogram with the schema and the custom bounds of `record`.
    HistogramRef emptyRefLike(const Record & record)
    {
        HistogramRef empty;
        empty.schema = checkedSchema(record.schema);
        if (Bounds::isCustomBuckets(empty.schema))
            empty.custom_values = record.customValues();
        return empty;
    }

    /// The index in `target_schema` of the bucket `index` of `origin_schema`. Widened to Int64 because `index - 1` of the lowest
    /// index overflows Int32; the result fits.
    Int32 targetIndex(Int32 index, Int8 origin_schema, Int8 target_schema)
    {
        return static_cast<Int32>(((static_cast<Int64>(index) - 1) >> (origin_schema - target_schema)) + 1);
    }

    /// The upper bound of bucket `index` of a positive side; the lower bound is the upper bound of `index - 1`, which is why the index
    /// is Int64.
    Float64 upperBound(Int64 index, Int8 schema, std::span<const Float64> custom_values)
    {
        return Bounds::isCustomBuckets(schema) ? Bounds::getCustomBound(index, custom_values) : Bounds::getExponentialBound(index, schema);
    }

    /// Reduces the buckets of `origin_schema` to `target_schema` in place: the buckets falling into one bucket of `target_schema` are
    /// summed in the order of their indexes. Returns the number of the buckets left, the first ones of the arrays.
    size_t reduceBuckets(std::span<Int32> indexes, std::span<Float64> counts, Int8 origin_schema, Int8 target_schema)
    {
        size_t size = 0;
        for (size_t i = 0; i != indexes.size(); ++i)
        {
            const Int32 index = targetIndex(indexes[i], origin_schema, target_schema);
            const Float64 count = counts[i];
            if ((size != 0) && (indexes[size - 1] == index))
            {
                counts[size - 1] += count;
            }
            else
            {
                indexes[size] = index;
                counts[size] = count;
                ++size;
            }
        }
        return size;
    }

    /// The buckets of one side of `schema` reduced on the fly to `target_schema`, not greater than `schema`: the counts falling into
    /// one target bucket are summed in the order of their indexes. It stands on a target bucket while `valid`: on the first one
    /// after the construction, on the next one after `advance`.
    class ReducingBucketIterator
    {
    public:
        ReducingBucketIterator(const BucketsRef & buckets_, Int8 schema_, Int8 target_schema_)
            : buckets(buckets_)
            , schema(schema_)
            , target_schema(target_schema_)
        {
            advance();
        }

        [[nodiscard]] bool valid() const { return begin != buckets.size(); }
        [[nodiscard]] Int32 index() const { return current_index; }
        [[nodiscard]] Float64 count() const { return current_count; }

        void advance()
        {
            begin = end;
            if (begin == buckets.size())
                return;
            current_index = targetIndex(buckets.indexes[begin], schema, target_schema);
            current_count = buckets.counts[begin];
            end = begin + 1;
            for (; (end != buckets.size()) && (targetIndex(buckets.indexes[end], schema, target_schema) == current_index); ++end)
                current_count += buckets.counts[end];
        }

    private:
        const BucketsRef buckets;
        const Int8 schema;
        const Int8 target_schema;
        /// The positions of the buckets falling into the current target bucket.
        size_t begin = 0;
        size_t end = 0;
        Int32 current_index = 0;
        Float64 current_count = 0;
    };

    /// Moves `buckets` of `schema` past its leading buckets within a zero bucket with the threshold `zero_threshold`.
    void skipBucketsInZeroBucket(ReducingBucketIterator & buckets, Int8 schema, Float64 zero_threshold)
    {
        /// A histogram with custom buckets has no zero bucket.
        if (!Bounds::isExponential(schema))
            return;
        while (buckets.valid() && (Bounds::getExponentialBound(buckets.index(), schema) <= zero_threshold))
            buckets.advance();
    }

    /// What is left of adding the buckets of an operand to the buckets of one side in place: the addition stops at the first
    /// bucket of the operand that the side lacks.
    struct PendingBuckets
    {
        /// The position of the first bucket of the side that is not passed yet.
        size_t pos;

        /// Stands on the first bucket of the operand that is not added yet. It is not valid if all of them are added.
        ReducingBucketIterator added_buckets;

        /// The buckets of the operand are subtracted.
        bool subtract;

        [[nodiscard]] bool empty() const { return !added_buckets.valid(); }
    };

    /// Adds the buckets `added` of `added_schema`, reduced to `schema`, to the buckets `indexes` and `counts` of `schema`, or
    /// subtracts them if `subtract`, in place. Returns what is left to add.
    PendingBuckets addBucketsInPlace(
        Int8 schema,
        Float64 zero_threshold,
        bool subtract,
        std::span<const Int32> indexes,
        std::span<Float64> counts,
        const BucketsRef & added,
        Int8 added_schema)
    {
        ReducingBucketIterator added_buckets{added, added_schema, schema};
        /// The counts of the buckets within the zero bucket are in the zero count already (see `reconcileZeroBuckets`).
        skipBucketsInZeroBucket(added_buckets, schema, zero_threshold);

        /// Until `added` has a bucket that the buckets lack, the result has their indexes.
        size_t pos = 0;
        for (; added_buckets.valid(); added_buckets.advance())
        {
            while ((pos != indexes.size()) && (indexes[pos] < added_buckets.index()))
                ++pos;
            if ((pos == indexes.size()) || (indexes[pos] != added_buckets.index()))
                break;
            counts[pos] += subtract ? -added_buckets.count() : added_buckets.count();
            ++pos;
        }
        return {.pos = pos, .added_buckets = added_buckets, .subtract = subtract};
    }

    /// Merges the buckets `buckets` of one side from the position `pending.pos` on with the buckets of the operand left to add, in
    /// the order of their indexes, and calls `append(index, count)` for every bucket of the result.
    template <typename Append>
    void mergePendingBuckets(const BucketsRef & buckets, PendingBuckets pending, Append && append)
    {
        ReducingBucketIterator & added_buckets = pending.added_buckets;
        const auto added_value = [&] { return pending.subtract ? -added_buckets.count() : added_buckets.count(); };

        size_t pos = pending.pos;
        for (; added_buckets.valid(); added_buckets.advance())
        {
            const Int32 index = added_buckets.index();
            for (; (pos != buckets.size()) && (buckets.indexes[pos] < index); ++pos)
                append(buckets.indexes[pos], buckets.counts[pos]);
            if ((pos != buckets.size()) && (buckets.indexes[pos] == index))
            {
                append(index, buckets.counts[pos] + added_value());
                ++pos;
            }
            else
            {
                append(index, added_value());
            }
        }
        for (; pos != buckets.size(); ++pos)
            append(buckets.indexes[pos], buckets.counts[pos]);
    }

    /// The number of the buckets of one side after its buckets `buckets` are merged with the buckets left to add.
    size_t numBucketsAfterMerge(const BucketsRef & buckets, const PendingBuckets & pending)
    {
        size_t size = pending.pos;
        mergePendingBuckets(buckets, pending, [&](Int32, Float64) { ++size; });
        return size;
    }

    /// Writes the buckets of one side after its buckets `buckets` are merged with the buckets left to add to `merged_indexes` and
    /// `merged_counts`, which have `numBucketsAfterMerge` elements and don't overlap `buckets`.
    void writeBucketsAfterMerge(
        const BucketsRef & buckets, const PendingBuckets & pending, std::span<Int32> merged_indexes, std::span<Float64> merged_counts)
    {
        /// The buckets before `pending.pos` have their sums already.
        std::copy_n(buckets.indexes.begin(), pending.pos, merged_indexes.begin());
        std::copy_n(buckets.counts.begin(), pending.pos, merged_counts.begin());
        size_t size = pending.pos;
        mergePendingBuckets(buckets, pending, [&](Int32 index, Float64 count)
        {
            merged_indexes[size] = index;
            merged_counts[size] = count;
            ++size;
        });
        chassert(size == merged_indexes.size());
    }

    /// Adds the counts of the leading buckets of `buckets`, of either side of `histogram`, below `threshold` to `zero_count`; returns
    /// `threshold` raised to the upper bound of a populated bucket it falls into. The negative buckets are taken by absolute value,
    /// which mirrors them onto the positive ones.
    Float64 addBucketsBelowThreshold(const HistogramRef & histogram, const BucketsRef & buckets, Float64 threshold, Float64 & zero_count)
    {
        for (size_t i = 0; i != buckets.size(); ++i)
        {
            const Int32 index = buckets.indexes[i];
            if (upperBound(static_cast<Int64>(index) - 1, histogram.schema, histogram.custom_values) >= threshold)
                break;
            const Float64 count = buckets.counts[i];
            zero_count += count;
            const Float64 upper = upperBound(index, histogram.schema, histogram.custom_values);
            if (upper > threshold)
                return (count != 0) ? upper : threshold;
        }
        return threshold;
    }

    /// The zero count `histogram` would have with its zero bucket widened to `larger_threshold`, and the threshold itself, raised to
    /// the upper bound of a populated bucket the requested one falls into.
    std::pair<Float64, Float64> zeroCountForLargerThreshold(const HistogramRef & histogram, Float64 larger_threshold)
    {
        if (larger_threshold == histogram.zero_threshold)
            return {histogram.zero_count, larger_threshold};
        chassert(!(larger_threshold < histogram.zero_threshold));

        /// The sums repeat until the threshold holds: a raised threshold may take in more buckets of a side summed with the lower one.
        while (true)
        {
            Float64 zero_count = histogram.zero_count;
            const Float64 positive_threshold = addBucketsBelowThreshold(histogram, histogram.positive, larger_threshold, zero_count);
            const Float64 next_threshold = addBucketsBelowThreshold(histogram, histogram.negative, positive_threshold, zero_count);
            /// A NaN threshold, which nothing raises, is unequal to itself.
            if ((next_threshold == larger_threshold) || std::isnan(larger_threshold))
                return {zero_count, larger_threshold};
            larger_threshold = next_threshold;
        }
    }

    /// Empties the leading buckets `indexes` and `counts`, of either side of a histogram of `schema` with the bounds
    /// `custom_values`, below `threshold`. The negative buckets are taken by absolute value, as in `addBucketsBelowThreshold`.
    void emptyBucketsBelowThreshold(
        std::span<const Int32> indexes, std::span<Float64> counts, Int8 schema, std::span<const Float64> custom_values, Float64 threshold)
    {
        for (size_t i = 0; i != indexes.size(); ++i)
        {
            if (upperBound(static_cast<Int64>(indexes[i]) - 1, schema, custom_values) >= threshold)
                break;
            counts[i] = 0;
        }
    }

    /// Empties the buckets within the zero bucket, whose counts the zero count includes.
    void trimBucketsInZeroBucket(TimeSeriesHistogramAccumulator & histogram)
    {
        Record & record = histogram.get();
        emptyBucketsBelowThreshold(
            record.positiveIndexes(), record.positiveCounts(), record.schema, record.customValues(), record.zero_threshold);
        emptyBucketsBelowThreshold(
            record.negativeIndexes(), record.negativeCounts(), record.schema, record.customValues(), record.zero_threshold);
        /// As Prometheus, which compacts here: every empty bucket goes, not only the trimmed ones.
        histogram.compact();
    }

    /// Widens the zero bucket of `histogram` to cover the zero bucket of `other` without a threshold within a populated bucket of
    /// either, and returns the zero count `other` would have with that zero bucket.
    Float64 reconcileZeroBuckets(TimeSeriesHistogramAccumulator & histogram, const HistogramRef & other)
    {
        /// No threshold equals NaN, so the loop below would never end.
        if (std::isnan(histogram.get().zero_threshold) || std::isnan(other.zero_threshold))
            throw Exception(ErrorCodes::INCORRECT_DATA, "A native histogram has the zero threshold NaN");

        Float64 other_zero_count = other.zero_count;
        Float64 other_zero_threshold = other.zero_threshold;
        while (other_zero_threshold != histogram.get().zero_threshold)
        {
            if (histogram.get().zero_threshold > other_zero_threshold)
                std::tie(other_zero_count, other_zero_threshold) = zeroCountForLargerThreshold(other, histogram.get().zero_threshold);
            if (other_zero_threshold > histogram.get().zero_threshold)
            {
                const auto [zero_count, zero_threshold] = zeroCountForLargerThreshold(recordRef(histogram.get()), other_zero_threshold);
                histogram.get().zero_count = zero_count;
                histogram.get().zero_threshold = zero_threshold;
                /// It moves the arrays of the histogram, so nothing read from it above is used after.
                trimBucketsInZeroBucket(histogram);
            }
        }
        return other_zero_count;
    }

    /// The hint of the sum or the difference of two histograms. A collision of a reset and no reset gives an unknown hint, as in
    /// Prometheus, which reports it too.
    Hint adjustedCounterResetHint(Hint hint, Hint other_hint)
    {
        if ((other_hint == hint) || (hint == Hint::Gauge))
            return hint;
        if (other_hint == Hint::Gauge)
            return Hint::Gauge;
        return Hint::Unknown;
    }

    /// The buckets `buckets` of `schema` in `target_schema` (see ReducingBucketIterator), from the first one above a zero bucket with
    /// the threshold `absolute_start_value` on.
    ReducingBucketIterator bucketIterator(const BucketsRef & buckets, Int8 schema, Int8 target_schema, Float64 absolute_start_value)
    {
        ReducingBucketIterator iterator{buckets, schema, target_schema};
        /// Prometheus's bucket iteration skips nothing for the start value 0, while its addition of buckets, which
        /// `skipBucketsInZeroBucket` follows, skips the buckets whose upper bound underflows to 0.
        if (absolute_start_value != 0)
            skipBucketsInZeroBucket(iterator, target_schema, absolute_start_value);
        return iterator;
    }

    /// Whether the buckets of one side reset: a populated bucket of `previous` is missing in `current` or has a smaller count there.
    bool detectBucketsReset(ReducingBucketIterator & current, ReducingBucketIterator & previous)
    {
        for (; previous.valid(); previous.advance())
        {
            while (current.valid() && (current.index() < previous.index()))
                current.advance();
            if (!current.valid() || (current.index() > previous.index()))
            {
                if (previous.count() != 0)
                    return true;
            }
            else if (current.count() < previous.count())
            {
                return true;
            }
        }
        return false;
    }

    /// Whether `current` is a counter reset after `previous`, judged by the counts only, whatever their counter reset hints are.
    bool detectResetOfSamples(const HistogramRef & current, const HistogramRef & previous)
    {
        if (current.count < previous.count)
            return true;

        if (Bounds::isCustomBuckets(current.schema))
        {
            if (!Bounds::isCustomBuckets(previous.schema))
                return true;
            if (!CustomBuckets::boundsMatch(current.custom_values, previous.custom_values))
                return CustomBuckets::detectResetWithMismatchedBounds(
                    current.positive, current.custom_values, previous.positive, previous.custom_values);
        }

        /// A higher resolution or a narrower zero bucket can only come with a reset.
        if ((current.schema > previous.schema) || (current.zero_threshold < previous.zero_threshold))
            return true;

        const auto [previous_zero_count, threshold] = zeroCountForLargerThreshold(previous, current.zero_threshold);
        /// The zero threshold is within a populated bucket of `previous`.
        if (threshold != current.zero_threshold)
            return true;
        if (current.zero_count < previous_zero_count)
            return true;

        auto current_positive = bucketIterator(current.positive, current.schema, current.schema, current.zero_threshold);
        auto previous_positive = bucketIterator(previous.positive, previous.schema, current.schema, current.zero_threshold);
        if (detectBucketsReset(current_positive, previous_positive))
            return true;

        auto current_negative = bucketIterator(current.negative, current.schema, current.schema, current.zero_threshold);
        auto previous_negative = bucketIterator(previous.negative, previous.schema, current.schema, current.zero_threshold);
        return detectBucketsReset(current_negative, previous_negative);
    }

    /// The number of the leading buckets `bucketIterator` skips at their own schema with the start value `absolute_start_value`.
    size_t bucketsUpToStartValue(std::span<const Int32> indexes, Int8 schema, Float64 absolute_start_value)
    {
        if ((absolute_start_value == 0) || !Bounds::isExponential(schema))
            return 0;
        size_t skipped = 0;
        while ((skipped != indexes.size()) && (Bounds::getExponentialBound(indexes[skipped], schema) <= absolute_start_value))
            ++skipped;
        return skipped;
    }

    /// Whether a count of `current` is below the count of `previous` at the same position, from position `begin` on.
    bool anyCountDecreased(std::span<const Float64> current, std::span<const Float64> previous, size_t begin)
    {
        chassert(current.size() == previous.size());
        /// Counted without an early exit, so that the loop vectorizes: resets are rare.
        size_t decreases = 0;
        for (size_t i = begin; i < current.size(); ++i)
            decreases += static_cast<size_t>(current[i] < previous[i]);
        return decreases != 0;
    }

    /// `detectResetOfSamples` of samples with the same layout (see `haveSameLayout`).
    bool detectResetOfSamplesWithSameLayout(const HistogramRef & current, const HistogramRef & previous)
    {
        /// With one zero threshold the zero count of `previous` needs no widening; with the same indexes no bucket goes missing and the
        /// iterators of `detectResetOfSamples` skip the same leading buckets of both.
        if ((current.count < previous.count) || (current.zero_count < previous.zero_count))
            return true;
        const size_t positive_begin = bucketsUpToStartValue(current.positive.indexes, current.schema, current.zero_threshold);
        const size_t negative_begin = bucketsUpToStartValue(current.negative.indexes, current.schema, current.zero_threshold);
        return anyCountDecreased(current.positive.counts, previous.positive.counts, positive_begin)
            || anyCountDecreased(current.negative.counts, previous.negative.counts, negative_begin);
    }

    /// Moves the populated buckets to the beginning of `indexes` and `counts`, in their order, and returns their number.
    size_t compactBuckets(std::span<Int32> indexes, std::span<Float64> counts)
    {
        size_t size = 0;
        for (size_t i = 0; i != indexes.size(); ++i)
        {
            if (counts[i] == 0)
                continue;
            indexes[size] = indexes[i];
            counts[size] = counts[i];
            ++size;
        }
        return size;
    }

    /// Whether `lhs` and `rhs` have the same buckets: the schema, the zero threshold or the custom bounds and the indexes of the
    /// buckets.
    bool haveSameLayout(const HistogramRef & lhs, const HistogramRef & rhs)
    {
        if (lhs.schema != rhs.schema)
            return false;

        if (Bounds::isCustomBuckets(lhs.schema))
            return CustomBuckets::boundsMatch(lhs.custom_values, rhs.custom_values)
                && std::ranges::equal(lhs.positive.indexes, rhs.positive.indexes);

        /// A NaN threshold equals no threshold, so such samples take `detectResetOfSamples`: a zero bucket can't be widened to NaN, which
        /// is a reset.
        return (lhs.zero_threshold == rhs.zero_threshold) && std::ranges::equal(lhs.positive.indexes, rhs.positive.indexes)
            && std::ranges::equal(lhs.negative.indexes, rhs.negative.indexes);
    }
}


void TimeSeriesHistogramAccumulator::assign(const Record & record)
{
    checkedSchema(record.schema);

    const char * const record_bytes = reinterpret_cast<const char *>(&record);
    bytes.assign(record_bytes, record_bytes + record.sizeInBytes());

    /// Prometheus never reads the zero bucket and the negative buckets of a histogram with custom buckets.
    if (usesCustomBuckets())
    {
        Record & own = get();
        own.zero_threshold = 0;
        own.zero_count = 0;
        shrinkBuckets(own.num_positive, 0);
    }
}

void TimeSeriesHistogramAccumulator::setCounterResetHint(TimeSeriesHistogramCounterResetHint hint)
{
    get().counter_reset_hint = static_cast<UInt8>(hint);
}

bool TimeSeriesHistogramAccumulator::usesCustomBuckets() const
{
    return Bounds::isCustomBuckets(get().schema);
}

void TimeSeriesHistogramAccumulator::reduceResolution(Int8 target_schema)
{
    Record & record = get();
    if (target_schema == record.schema)
        return;
    /// The minimum schema of a window of samples comes from samples that weren't read by `assign`.
    if (!Bounds::isExponential(target_schema))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot reduce the resolution of a native histogram to the bucket schema {}: expected {}..{}",
            target_schema, Bounds::MIN_EXPONENTIAL_SCHEMA, Bounds::MAX_EXPONENTIAL_SCHEMA);
    chassert(!usesCustomBuckets() && (target_schema < record.schema));

    /// Both sides are reduced where they are before the arrays move.
    const size_t num_positive = reduceBuckets(record.positiveIndexes(), record.positiveCounts(), record.schema, target_schema);
    const size_t num_negative = reduceBuckets(record.negativeIndexes(), record.negativeCounts(), record.schema, target_schema);
    record.schema = target_schema;
    shrinkBuckets(num_positive, num_negative);
}

void TimeSeriesHistogramAccumulator::add(const Record & record)
{
    addOrSubtract(record, /* subtract = */ false, /* other_is_empty = */ false);
}

void TimeSeriesHistogramAccumulator::subtract(const Record & record)
{
    addOrSubtract(record, /* subtract = */ true, /* other_is_empty = */ false);
}

void TimeSeriesHistogramAccumulator::subtractEmptyLike(const Record & record)
{
    addOrSubtract(record, /* subtract = */ true, /* other_is_empty = */ true);
}

void TimeSeriesHistogramAccumulator::multiply(Float64 factor)
{
    Record & record = get();
    record.zero_count *= factor;
    record.count *= factor;
    record.sum *= factor;
    for (Float64 & bucket_count : record.positiveCounts())
        bucket_count *= factor;
    for (Float64 & bucket_count : record.negativeCounts())
        bucket_count *= factor;
    if (factor < 0)
        record.counter_reset_hint = static_cast<UInt8>(Hint::Gauge);
}

void TimeSeriesHistogramAccumulator::divide(Float64 divisor)
{
    Record & record = get();
    record.zero_count /= divisor;
    record.count /= divisor;
    record.sum /= divisor;
    if (divisor == 0)
    {
        shrinkBuckets(0, 0);
        return;
    }
    for (Float64 & bucket_count : record.positiveCounts())
        bucket_count /= divisor;
    for (Float64 & bucket_count : record.negativeCounts())
        bucket_count /= divisor;
    if (divisor < 0)
        record.counter_reset_hint = static_cast<UInt8>(Hint::Gauge);
}

void TimeSeriesHistogramAccumulator::compact()
{
    Record & record = get();
    /// Both sides are compacted where they are before the arrays move.
    const size_t num_positive = compactBuckets(record.positiveIndexes(), record.positiveCounts());
    const size_t num_negative = compactBuckets(record.negativeIndexes(), record.negativeCounts());
    shrinkBuckets(num_positive, num_negative);
}

bool TimeSeriesHistogramAccumulator::detectResetForQuery(const Record & previous, const Record & current)
{
    const HistogramRef current_ref = recordRef(current);
    const HistogramRef previous_ref = recordRef(previous);
    return haveSameLayout(current_ref, previous_ref) ? detectResetOfSamplesWithSameLayout(current_ref, previous_ref)
                                                     : detectResetOfSamples(current_ref, previous_ref);
}

void TimeSeriesHistogramAccumulator::addOrSubtract(const Record & other_record, bool subtract, bool other_is_empty)
{
    const HistogramRef other = other_is_empty ? emptyRefLike(other_record) : recordRef(other_record);
    chassert(usesCustomBuckets() == Bounds::isCustomBuckets(other.schema));

    get().counter_reset_hint = static_cast<UInt8>(adjustedCounterResetHint(get().counterResetHint(), other.counter_reset_hint));
    if (!usesCustomBuckets())
    {
        const Float64 other_zero_count = reconcileZeroBuckets(*this, other);
        Record & record = get();
        record.zero_count = subtract ? (record.zero_count - other_zero_count) : (record.zero_count + other_zero_count);
    }

    Record & record = get();
    record.count = subtract ? (record.count - other.count) : (record.count + other.count);
    record.sum = subtract ? (record.sum - other.sum) : (record.sum + other.sum);

    const Record & current = record;
    if (usesCustomBuckets() && !CustomBuckets::boundsMatch(current.customValues(), other.custom_values))
    {
        const VectorWithMemoryTracking<Float64> intersected_bounds
            = CustomBuckets::intersectBounds(current.customValues(), other.custom_values);

        /// The next record gets every bucket of the common bounds, and `compact` removes the empty ones after. A histogram with
        /// custom buckets has no negative buckets.
        Record & next = startNextRecord(intersected_bounds.size() + 1, 0, intersected_bounds);
        const std::span<Int32> next_indexes = next.positiveIndexes();
        std::iota(next_indexes.begin(), next_indexes.end(), 0);
        CustomBuckets::addWithMismatchedBounds(
            subtract, BucketsRef{.indexes = current.positiveIndexes(), .counts = current.positiveCounts()}, current.customValues(),
            other.positive, other.custom_values, intersected_bounds, next.positiveCounts());
        bytes.swap(spare);
        compact();
        return;
    }

    /// The operand of the higher resolution is reduced to the lower one: the histogram in place, `other` on the fly.
    if (other.schema < record.schema)
        reduceResolution(other.schema);

    /// Both sides are summed where they are, up to the first bucket of `other` that a side lacks.
    const PendingBuckets pending_positive = addBucketsInPlace(
        record.schema, record.zero_threshold, subtract, record.positiveIndexes(), record.positiveCounts(), other.positive, other.schema);
    const PendingBuckets pending_negative = addBucketsInPlace(
        record.schema, record.zero_threshold, subtract, record.negativeIndexes(), record.negativeCounts(), other.negative, other.schema);
    if (pending_positive.empty() && pending_negative.empty())
        return;

    /// A side that gets new buckets doesn't fit where it is, so both sides are merged with what is left to add straight into the
    /// next record.
    const BucketsRef positive{.indexes = current.positiveIndexes(), .counts = current.positiveCounts()};
    const BucketsRef negative{.indexes = current.negativeIndexes(), .counts = current.negativeCounts()};
    Record & next = startNextRecord(
        numBucketsAfterMerge(positive, pending_positive), numBucketsAfterMerge(negative, pending_negative), current.customValues());
    writeBucketsAfterMerge(positive, pending_positive, next.positiveIndexes(), next.positiveCounts());
    writeBucketsAfterMerge(negative, pending_negative, next.negativeIndexes(), next.negativeCounts());
    bytes.swap(spare);
}

void TimeSeriesHistogramAccumulator::shrinkBuckets(size_t num_positive, size_t num_negative)
{
    Record & record = get();
    record.shrinkBuckets(num_positive, num_negative);
    /// The memory stays: a smaller size doesn't reallocate.
    bytes.resize(record.sizeInBytes());
}

TimeSeriesHistogramAccumulator::Record & TimeSeriesHistogramAccumulator::startNextRecord(
    size_t num_positive, size_t num_negative, std::span<const Float64> custom_values)
{
    spare.resize(Record::arrayOffsets(num_positive, num_negative, custom_values.size()).size);
    return Record::writeWithUnsetBuckets(spare.data(), get(), num_positive, num_negative, custom_values);
}

}
