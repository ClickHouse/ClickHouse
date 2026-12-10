#include <Core/TimeSeries/TimeSeriesHistogramAccumulator.h>

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/TimeSeries/KahanBabuskaNeumaierSum.h>
#include <Core/TimeSeries/TimeSeriesFloatHistogramCustomBuckets.h>
#include <Core/TimeSeries/TimeSeriesHistogramBuckets.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/defines.h>

#include <algorithm>
#include <cmath>
#include <numeric>
#include <span>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace
{
    namespace Bounds = TimeSeriesHistogramBuckets;
    namespace CustomBuckets = TimeSeriesFloatHistogramCustomBuckets;
    using BucketsRef = CustomBuckets::BucketsRef;
    using Hint = TimeSeriesHistogramCounterResetHint;
    using Record = TimeSeriesHistogramRecord;
    using View = TimeSeriesHistogramPayloadColumnsView;
    using Compensation = TimeSeriesHistogramAccumulator::Compensation;
    using BucketCompensation = Compensation::BucketCompensation;

    /// `timeSeriesKahanAdd` for a sum with the compensation term `compensation`, a plain `sum + value` for a sum without one (null).
    [[nodiscard]] Float64 addWithOptionalCompensation(Float64 value, Float64 sum, Float64 * compensation)
    {
        return compensation ? timeSeriesKahanAdd(value, sum, *compensation) : sum + value;
    }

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

    /// The histogram with the fields of `header` other than the numbers of elements and with the arrays `arrays`.
    HistogramRef histogramRef(const Record & header, const Record::Arrays & arrays)
    {
        HistogramRef histogram;
        histogram.counter_reset_hint = header.counterResetHint();
        histogram.schema = checkedSchema(header.schema);
        histogram.count = header.count;
        histogram.sum = header.sum;
        histogram.positive = BucketsRef{.indexes = arrays.positive_indexes, .counts = arrays.positive_counts};
        /// Prometheus never reads the zero bucket and the negative buckets of a histogram with custom buckets.
        if (Bounds::isCustomBuckets(histogram.schema))
        {
            histogram.custom_values = arrays.custom_values;
        }
        else
        {
            histogram.zero_threshold = header.zero_threshold;
            histogram.zero_count = header.zero_count;
            histogram.negative = BucketsRef{.indexes = arrays.negative_indexes, .counts = arrays.negative_counts};
        }
        return histogram;
    }

    Record::Arrays arraysOf(const Record & record)
    {
        return {
            .positive_indexes = record.positiveIndexes(),
            .positive_counts = record.positiveCounts(),
            .negative_indexes = record.negativeIndexes(),
            .negative_counts = record.negativeCounts(),
            .custom_values = record.customValues()};
    }

    HistogramRef recordRef(const Record & record)
    {
        return histogramRef(record, arraysOf(record));
    }

    /// A sample of payload columns read in place: what a record is written from.
    struct ViewSample
    {
        Record header;
        Record::Arrays arrays;
    };

    ViewSample viewSample(const View & view, size_t row)
    {
        /// A record has `Float64` counts only, and so do the histograms the grid functions return.
        if (!view.isFloatAt(row))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "A native histogram of a grid must be a float histogram, got an integer one (`is_float` is false)");

        const auto positive = View::floatPairsAt(view.positive_float, row);
        const auto negative = View::floatPairsAt(view.negative_float, row);

        ViewSample sample{};
        sample.header.sum = view.sum.getData()[row];
        sample.header.zero_threshold = view.zero_threshold.getData()[row];
        sample.header.count = view.count_float.getData()[row];
        sample.header.zero_count = view.zero_count_float.getData()[row];
        sample.header.schema = view.schema.getData()[row];
        sample.header.counter_reset_hint = static_cast<UInt8>(view.counter_reset_hint.getData()[row]);
        sample.arrays.positive_indexes = positive.indexes;
        sample.arrays.positive_counts = positive.counts;
        sample.arrays.negative_indexes = negative.indexes;
        sample.arrays.negative_counts = negative.counts;
        sample.arrays.custom_values = View::floatsAt(view.custom_values, row);
        return sample;
    }

    /// Throws `error_code` unless `compensation` has a term per bucket of `record`, where the Kahan operations read and write them.
    void checkCompensationFits(const Compensation & compensation, const Record & record, int error_code)
    {
        if ((compensation.positive.size() != record.num_positive) || (compensation.negative.size() != record.num_negative))
            throw Exception(error_code,
                "A native histogram sum has {} positive and {} negative buckets, but compensation terms for {} and {}",
                record.num_positive, record.num_negative, compensation.positive.size(), compensation.negative.size());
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
    /// summed in the order of their indexes. Returns the number of the buckets left, the first ones of the arrays. `compensations`
    /// are the compensation terms of the buckets of a sum, null for a histogram without them.
    size_t reduceBuckets(
        std::span<Int32> indexes, std::span<Float64> counts, BucketCompensation * compensations, Int8 origin_schema, Int8 target_schema)
    {
        chassert(!compensations || (compensations->size() == indexes.size()));
        size_t size = 0;
        for (size_t i = 0; i != indexes.size(); ++i)
        {
            const Int32 index = targetIndex(indexes[i], origin_schema, target_schema);
            if ((size != 0) && (indexes[size - 1] == index))
            {
                if (compensations)
                {
                    counts[size - 1] = timeSeriesKahanAdd(counts[i], counts[size - 1], (*compensations)[size - 1]);
                    counts[size - 1] = timeSeriesKahanAdd((*compensations)[i], counts[size - 1], (*compensations)[size - 1]);
                }
                else
                {
                    counts[size - 1] += counts[i];
                }
            }
            else
            {
                indexes[size] = index;
                counts[size] = counts[i];
                if (compensations)
                    (*compensations)[size] = (*compensations)[i];
                ++size;
            }
        }
        if (compensations)
            compensations->resize(size);
        return size;
    }

    /// The two ways of summing the counts of buckets, the `Sum` parameter of ReducingBucketIterator and `addBucketsOfBothSides`. A way
    /// defines `Term`, what a sum keeps for a bucket besides its count; `Terms`, the list of the terms of the buckets of one side,
    /// parallel to them; `OperandTerms`, such a list of an operand, read in place by `operandTermAt`; `add`, which returns the count
    /// of a bucket with a count added to it; `addTerm`, which returns it with a term of an operand added; and `addTermUnlessZero`,
    /// `addTerm` that skips a zero term. These three also update the term of the bucket.

    /// A plain sum: the counts are added as they are, and nothing is kept for a bucket besides its count.
    struct PlainSum
    {
        struct Term {};

        /// A list of no terms: it has what the summing code uses of `CompensatedSum::Terms` and ignores what is written to it.
        struct Terms
        {
            Term operator[](size_t) const { return {}; }
            void reserve(size_t) const {}
            void push_back(Term) const {}
        };

        using OperandTerms = Terms;

        static Term operandTermAt(OperandTerms, size_t) { return {}; }
        [[nodiscard]] static Float64 add(Float64 value, Float64 count, Term) { return count + value; }
        [[nodiscard]] static Float64 addTerm(Term, Float64 count, Term) { return count; }
        [[nodiscard]] static Float64 addTermUnlessZero(Term, Float64 count, Term) { return count; }
    };

    /// A sum by Kahan-Babuska-Neumaier: every bucket has a compensation term.
    struct CompensatedSum
    {
        using Term = Float64;
        using Terms = BucketCompensation;
        using OperandTerms = std::span<const Float64>;

        /// The list of an operand without compensation terms is empty.
        static Term operandTermAt(OperandTerms terms, size_t pos) { return terms.empty() ? 0 : terms[pos]; }
        [[nodiscard]] static Float64 add(Float64 value, Float64 count, Term & term) { return timeSeriesKahanAdd(value, count, term); }
        [[nodiscard]] static Float64 addTerm(Term value, Float64 count, Term & term) { return timeSeriesKahanAdd(value, count, term); }

        /// `addTerm` that skips a zero term: adding it changes no result, and the terms of most operands are zero.
        [[nodiscard]] static Float64 addTermUnlessZero(Term value, Float64 count, Term & term)
        {
            return (value != 0) ? timeSeriesKahanAdd(value, count, term) : count;
        }
    };

    /// The buckets of one side of `schema` in `target_schema`, not greater than `schema`: the counts falling into one target bucket are
    /// summed in the order of their indexes, the way `Sum` sums them. With CompensatedSum they are summed together with the
    /// compensation terms `terms` of the buckets, and the target bucket gets a compensation term too. It stands on a target bucket
    /// while `valid`: on the first one after the construction, on the next one after `advance`.
    template <typename Sum>
    class ReducingBucketIterator
    {
    public:
        using Term = typename Sum::Term;
        using OperandTerms = typename Sum::OperandTerms;

        ReducingBucketIterator(const BucketsRef & buckets_, OperandTerms terms_, Int8 schema_, Int8 target_schema_)
            : buckets(buckets_)
            , terms(terms_)
            , schema(schema_)
            , target_schema(target_schema_)
        {
            advance();
        }

        [[nodiscard]] bool valid() const { return begin != buckets.size(); }
        [[nodiscard]] Int32 index() const { return current_index; }
        [[nodiscard]] Float64 count() const { return current_count; }
        [[nodiscard]] Term term() const { return current_term; }

        /// Always inlined: a call of it needs the iterator on the stack instead of in registers, and a loop over the buckets then
        /// stores and loads the state of the iterator for every bucket.
        ALWAYS_INLINE void advance()
        {
            begin = end;
            if (begin == buckets.size())
                return;
            current_index = targetIndex(buckets.indexes[begin], schema, target_schema);
            current_count = buckets.counts[begin];
            current_term = Sum::operandTermAt(terms, begin);
            end = begin + 1;
            for (; (end != buckets.size()) && (targetIndex(buckets.indexes[end], schema, target_schema) == current_index); ++end)
            {
                current_count = Sum::add(buckets.counts[end], current_count, current_term);
                current_count = Sum::addTerm(Sum::operandTermAt(terms, end), current_count, current_term);
            }
        }

    private:
        const BucketsRef buckets;
        const OperandTerms terms;
        const Int8 schema;
        const Int8 target_schema;
        /// The positions of the buckets falling into the current target bucket.
        size_t begin = 0;
        size_t end = 0;
        Int32 current_index = 0;
        Float64 current_count = 0;
        Term current_term{};
    };

    /// Moves `buckets` of `schema` past its leading buckets within a zero bucket with the threshold `zero_threshold`.
    template <typename Sum>
    void skipBucketsInZeroBucket(ReducingBucketIterator<Sum> & buckets, Int8 schema, Float64 zero_threshold)
    {
        /// A histogram with custom buckets has no zero bucket.
        if (!Bounds::isExponential(schema))
            return;
        while (buckets.valid() && (Bounds::getExponentialBound(buckets.index(), schema) <= zero_threshold))
            buckets.advance();
    }

    /// What is left of adding the buckets of an operand to the buckets of one side in place: the addition stops at the first
    /// bucket of the operand that the side lacks.
    template <typename Sum>
    struct PendingBuckets
    {
        /// The position of the first bucket of the side that is not passed yet.
        size_t pos;

        /// Stands on the first bucket of the operand that is not added yet. It is not valid if all of them are added.
        ReducingBucketIterator<Sum> added_buckets;

        /// The buckets of the operand are subtracted.
        bool subtract;

        [[nodiscard]] bool empty() const { return !added_buckets.valid(); }
    };

    /// Adds the buckets `added` of `added_schema`, reduced to `schema`, to the buckets `indexes` and `counts` of `schema`, or
    /// subtracts them if `subtract`, in place. The counts are summed the way `Sum` sums them: `terms` are the terms of the buckets,
    /// `added_terms` are the terms of `added`. Returns what is left to add.
    template <typename Sum>
    PendingBuckets<Sum> addBucketsInPlace(
        Int8 schema,
        Float64 zero_threshold,
        bool subtract,
        std::span<const Int32> indexes,
        std::span<Float64> counts,
        typename Sum::Terms & terms,
        const BucketsRef & added,
        typename Sum::OperandTerms added_terms,
        Int8 added_schema)
    {
        ReducingBucketIterator<Sum> added_buckets{added, added_terms, added_schema, schema};
        /// The counts of the buckets within the zero bucket are in the zero count already.
        skipBucketsInZeroBucket(added_buckets, schema, zero_threshold);

        /// Until `added` has a bucket that the buckets lack, the result has their indexes.
        size_t pos = 0;
        for (; added_buckets.valid(); added_buckets.advance())
        {
            while ((pos != indexes.size()) && (indexes[pos] < added_buckets.index()))
                ++pos;
            if ((pos == indexes.size()) || (indexes[pos] != added_buckets.index()))
                break;
            counts[pos] = Sum::add(subtract ? -added_buckets.count() : added_buckets.count(), counts[pos], terms[pos]);
            counts[pos] = Sum::addTermUnlessZero(added_buckets.term(), counts[pos], terms[pos]);
            ++pos;
        }
        return {.pos = pos, .added_buckets = added_buckets, .subtract = subtract};
    }

    /// Merges the buckets `buckets` of one side, which have the terms `terms`, from the position `pending.pos` on with the buckets
    /// of the operand left to add, in the order of their indexes, and calls `append(index, count, term)` for every bucket of the
    /// result.
    template <typename Sum, typename Append>
    void mergePendingBuckets(const BucketsRef & buckets, const typename Sum::Terms & terms, PendingBuckets<Sum> pending, Append && append)
    {
        ReducingBucketIterator<Sum> & added_buckets = pending.added_buckets;
        const auto added_count = [&] { return pending.subtract ? -added_buckets.count() : added_buckets.count(); };

        size_t pos = pending.pos;
        for (; added_buckets.valid(); added_buckets.advance())
        {
            const Int32 index = added_buckets.index();
            for (; (pos != buckets.size()) && (buckets.indexes[pos] < index); ++pos)
                append(buckets.indexes[pos], buckets.counts[pos], terms[pos]);
            if ((pos != buckets.size()) && (buckets.indexes[pos] == index))
            {
                typename Sum::Term term = terms[pos];
                Float64 count = Sum::add(added_count(), buckets.counts[pos], term);
                count = Sum::addTermUnlessZero(added_buckets.term(), count, term);
                append(index, count, term);
                ++pos;
            }
            else
            {
                /// Nothing to sum with: the new bucket takes the count and its compensation term as they are.
                append(index, added_count(), added_buckets.term());
            }
        }
        for (; pos != buckets.size(); ++pos)
            append(buckets.indexes[pos], buckets.counts[pos], terms[pos]);
    }

    /// The number of the buckets of one side after its buckets `buckets` are merged with the buckets left to add.
    template <typename Sum>
    size_t numBucketsAfterMerge(const BucketsRef & buckets, const typename Sum::Terms & terms, const PendingBuckets<Sum> & pending)
    {
        size_t size = pending.pos;
        mergePendingBuckets(buckets, terms, pending, [&](Int32, Float64, typename Sum::Term) { ++size; });
        return size;
    }

    /// Writes the buckets of one side after its buckets `buckets` are merged with the buckets left to add to `merged_indexes` and
    /// `merged_counts`, which have `numBucketsAfterMerge` elements and don't overlap `buckets`. `terms`, the terms of `buckets`,
    /// get the terms of the result.
    template <typename Sum>
    void writeBucketsAfterMerge(
        const BucketsRef & buckets,
        typename Sum::Terms & terms,
        const PendingBuckets<Sum> & pending,
        std::span<Int32> merged_indexes,
        std::span<Float64> merged_counts)
    {
        typename Sum::Terms merged_terms;
        merged_terms.reserve(merged_indexes.size());

        /// The buckets before `pending.pos` have their sums already.
        std::copy_n(buckets.indexes.begin(), pending.pos, merged_indexes.begin());
        std::copy_n(buckets.counts.begin(), pending.pos, merged_counts.begin());
        for (size_t i = 0; i != pending.pos; ++i)
            merged_terms.push_back(terms[i]);

        size_t size = pending.pos;
        mergePendingBuckets(buckets, terms, pending, [&](Int32 index, Float64 count, typename Sum::Term term)
        {
            merged_indexes[size] = index;
            merged_counts[size] = count;
            merged_terms.push_back(term);
            ++size;
        });
        chassert(size == merged_indexes.size());
        terms = std::move(merged_terms);
    }

    /// Adds the buckets of both sides of `other` to the buckets of `record`, or subtracts them if `subtract`. The counts are summed
    /// the way `Sum` sums them: `positive_terms` and `negative_terms` are the terms of the buckets of `record` and get the terms of
    /// the result, `other_positive_terms` and `other_negative_terms` are the terms of the buckets of `other`. Returns false if the
    /// result is in place. If `other` has a bucket that `record` lacks, the result is written to the record with `num_positive` and
    /// `num_negative` buckets that `start_next_record(num_positive, num_negative)` returns, and the function returns true.
    template <typename Sum, typename StartNextRecord>
    bool addBucketsOfBothSides(
        Record & record,
        typename Sum::Terms & positive_terms,
        typename Sum::Terms & negative_terms,
        const HistogramRef & other,
        typename Sum::OperandTerms other_positive_terms,
        typename Sum::OperandTerms other_negative_terms,
        bool subtract,
        StartNextRecord && start_next_record)
    {
        /// Both sides are summed where they are, up to the first bucket of `other` that a side lacks.
        const PendingBuckets<Sum> pending_positive = addBucketsInPlace<Sum>(
            record.schema, record.zero_threshold, subtract, record.positiveIndexes(), record.positiveCounts(), positive_terms,
            other.positive, other_positive_terms, other.schema);
        const PendingBuckets<Sum> pending_negative = addBucketsInPlace<Sum>(
            record.schema, record.zero_threshold, subtract, record.negativeIndexes(), record.negativeCounts(), negative_terms,
            other.negative, other_negative_terms, other.schema);
        if (pending_positive.empty() && pending_negative.empty())
            return false;

        /// A side that gets new buckets doesn't fit where it is, so both sides are merged with what is left to add straight into
        /// the next record.
        const Record & current = record;
        const BucketsRef positive{.indexes = current.positiveIndexes(), .counts = current.positiveCounts()};
        const BucketsRef negative{.indexes = current.negativeIndexes(), .counts = current.negativeCounts()};
        Record & next = start_next_record(
            numBucketsAfterMerge(positive, positive_terms, pending_positive),
            numBucketsAfterMerge(negative, negative_terms, pending_negative));
        writeBucketsAfterMerge(positive, positive_terms, pending_positive, next.positiveIndexes(), next.positiveCounts());
        writeBucketsAfterMerge(negative, negative_terms, pending_negative, next.negativeIndexes(), next.negativeCounts());
        return true;
    }

    /// The zero count of a histogram with its zero bucket widened, see `zeroCountForLargerThreshold`.
    struct WidenedZeroBucket
    {
        Float64 zero_count = 0;
        Float64 threshold = 0;
        Float64 zero_count_compensation = 0;
    };

    /// The zero count `histogram` would have with its zero bucket widened to `larger_threshold`, the threshold itself, raised to the
    /// upper bound of a populated bucket the requested one falls into, and the compensation term of that zero count. The counts are
    /// summed by Kahan-Babuska-Neumaier, from the compensation terms `compensation` of `histogram` if it has them, whose terms of the
    /// buckets are summed too. The negative buckets are taken by absolute value, which mirrors them onto the positive ones.
    WidenedZeroBucket zeroCountForLargerThreshold(
        const HistogramRef & histogram, Float64 larger_threshold, const Compensation * compensation)
    {
        WidenedZeroBucket result{histogram.zero_count, larger_threshold, compensation ? compensation->zero_count : 0};
        if (larger_threshold == histogram.zero_threshold)
            return result;
        chassert(!(larger_threshold < histogram.zero_threshold));

        /// Adds the leading buckets of `buckets` below the threshold to the zero count. Returns whether a populated bucket takes the
        /// threshold in, which then rises to the upper bound of that bucket.
        const auto add_buckets_below_threshold = [&](const BucketsRef & buckets, std::span<const Float64> compensations)
        {
            for (size_t i = 0; i != buckets.size(); ++i)
            {
                const Int32 index = buckets.indexes[i];
                if (upperBound(static_cast<Int64>(index) - 1, histogram.schema, histogram.custom_values) >= result.threshold)
                    return false;
                const Float64 count = buckets.counts[i];
                result.zero_count = timeSeriesKahanAdd(count, result.zero_count, result.zero_count_compensation);
                if (compensation)
                    result.zero_count = timeSeriesKahanAdd(compensations[i], result.zero_count, result.zero_count_compensation);
                const Float64 upper = upperBound(index, histogram.schema, histogram.custom_values);
                if (upper > result.threshold)
                {
                    if (count == 0)
                        return false;
                    result.threshold = upper;
                    return true;
                }
            }
            return false;
        };

        const std::span<const Float64> positive_compensations
            = compensation ? std::span<const Float64>{compensation->positive} : std::span<const Float64>{};
        const std::span<const Float64> negative_compensations
            = compensation ? std::span<const Float64>{compensation->negative} : std::span<const Float64>{};

        /// A threshold raised by a negative bucket restarts the sum, a raised threshold may take in more positive buckets. As Prometheus,
        /// the restart keeps the compensation term summed so far.
        while (true)
        {
            result.zero_count = histogram.zero_count;
            add_buckets_below_threshold(histogram.positive, positive_compensations);
            if (!add_buckets_below_threshold(histogram.negative, negative_compensations))
                return result;
        }
    }

    /// Empties the leading buckets `indexes` and `counts`, of either side of a histogram of `schema` with the bounds
    /// `custom_values`, below `threshold`, and their compensation terms `compensations` of a sum. The negative buckets are taken by
    /// absolute value, as in `zeroCountForLargerThreshold`.
    void emptyBucketsBelowThreshold(
        std::span<const Int32> indexes,
        std::span<Float64> counts,
        BucketCompensation * compensations,
        Int8 schema,
        std::span<const Float64> custom_values,
        Float64 threshold)
    {
        for (size_t i = 0; i != indexes.size(); ++i)
        {
            if (upperBound(static_cast<Int64>(indexes[i]) - 1, schema, custom_values) >= threshold)
                break;
            counts[i] = 0;
            if (compensations)
                (*compensations)[i] = 0;
        }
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
    ReducingBucketIterator<PlainSum> bucketIterator(
        const BucketsRef & buckets, Int8 schema, Int8 target_schema, Float64 absolute_start_value)
    {
        ReducingBucketIterator<PlainSum> iterator{buckets, PlainSum::Terms{}, schema, target_schema};
        /// Prometheus's bucket iteration skips nothing for the start value 0, while its addition of buckets, which
        /// `skipBucketsInZeroBucket` follows, skips the buckets whose upper bound underflows to 0.
        if (absolute_start_value != 0)
            skipBucketsInZeroBucket(iterator, target_schema, absolute_start_value);
        return iterator;
    }

    /// Whether the buckets of one side reset: a populated bucket of `previous` is missing in `current` or has a smaller count there.
    bool detectBucketsReset(ReducingBucketIterator<PlainSum> & current, ReducingBucketIterator<PlainSum> & previous)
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

        const WidenedZeroBucket previous_zero_bucket = zeroCountForLargerThreshold(previous, current.zero_threshold, nullptr);
        /// The zero threshold is within a populated bucket of `previous`.
        if (previous_zero_bucket.threshold != current.zero_threshold)
            return true;
        if (current.zero_count < previous_zero_bucket.zero_count)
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

    /// Moves the populated buckets to the beginning of `indexes` and `counts`, in their order, and returns their number. With the
    /// compensation terms `compensations` of a sum, an empty bucket with a term is kept as a populated one, and the terms are moved
    /// with their buckets.
    size_t compactBuckets(std::span<Int32> indexes, std::span<Float64> counts, BucketCompensation * compensations)
    {
        size_t size = 0;
        for (size_t i = 0; i != indexes.size(); ++i)
        {
            if ((counts[i] == 0) && (!compensations || ((*compensations)[i] == 0)))
                continue;
            indexes[size] = indexes[i];
            counts[size] = counts[i];
            if (compensations)
                (*compensations)[size] = (*compensations)[i];
            ++size;
        }
        if (compensations)
            compensations->resize(size);
        return size;
    }

    void writeFloats(std::span<const Float64> values, WriteBuffer & buf)
    {
        writeVarUInt(values.size(), buf);
        for (const Float64 value : values)
            writeBinaryLittleEndian(value, buf);
    }

    /// The size is untrusted, so the values are read one by one: corrupted data ends with an end-of-buffer error instead of a huge
    /// allocation.
    void readFloats(VectorWithMemoryTracking<Float64> & values, ReadBuffer & buf)
    {
        size_t size = 0;
        readVarUInt(size, buf);
        values.clear();
        for (size_t i = 0; i != size; ++i)
        {
            Float64 value = 0;
            readBinaryLittleEndian(value, buf);
            values.push_back(value);
        }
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


TimeSeriesHistogramAccumulator::TimeSeriesHistogramAccumulator(const TimeSeriesHistogramAccumulator & other)
    : bytes(other.bytes.begin(), other.bytes.end())
{
}

TimeSeriesHistogramAccumulator & TimeSeriesHistogramAccumulator::operator=(const TimeSeriesHistogramAccumulator & other)
{
    if (this != &other)
        bytes.assign(other.bytes.begin(), other.bytes.end());
    return *this;
}

void TimeSeriesHistogramAccumulator::assign(const Record & record)
{
    checkedSchema(record.schema);

    const char * const record_bytes = reinterpret_cast<const char *>(&record);
    bytes.assign(record_bytes, record_bytes + record.sizeInBytes());
    removeUnusedPartsOfCustomBuckets();
}

void TimeSeriesHistogramAccumulator::assign(const View & view, size_t row)
{
    const ViewSample sample = viewSample(view, row);
    checkedSchema(sample.header.schema);

    bytes.resize(Record::sizeInBytes(sample.arrays));
    Record::write(bytes.data(), sample.header, sample.arrays);
    removeUnusedPartsOfCustomBuckets();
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
    reduceResolution(target_schema, nullptr);
}

void TimeSeriesHistogramAccumulator::reduceResolution(Int8 target_schema, Compensation * compensation)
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
    const size_t num_positive = reduceBuckets(
        record.positiveIndexes(), record.positiveCounts(), compensation ? &compensation->positive : nullptr, record.schema,
        target_schema);
    const size_t num_negative = reduceBuckets(
        record.negativeIndexes(), record.negativeCounts(), compensation ? &compensation->negative : nullptr, record.schema,
        target_schema);
    record.schema = target_schema;
    shrinkBuckets(num_positive, num_negative);
}

void TimeSeriesHistogramAccumulator::add(const Record & record)
{
    addOrSubtract(record, arraysOf(record), /* subtract = */ false, nullptr, nullptr);
}

void TimeSeriesHistogramAccumulator::subtract(const Record & record)
{
    addOrSubtract(record, arraysOf(record), /* subtract = */ true, nullptr, nullptr);
}

void TimeSeriesHistogramAccumulator::subtractEmptyLike(const Record & record)
{
    Record empty{};
    empty.schema = record.schema;
    Record::Arrays arrays{};
    arrays.custom_values = record.customValues();
    addOrSubtract(empty, arrays, /* subtract = */ true, nullptr, nullptr);
}

void TimeSeriesHistogramAccumulator::kahanAdd(const View & view, size_t row, Compensation & compensation)
{
    const ViewSample sample = viewSample(view, row);
    checkCompensationFits(compensation, get(), ErrorCodes::LOGICAL_ERROR);
    addOrSubtract(sample.header, sample.arrays, /* subtract = */ false, &compensation, nullptr);
}

void TimeSeriesHistogramAccumulator::kahanAdd(
    const TimeSeriesHistogramAccumulator & other, const Compensation * other_compensation, Compensation & compensation)
{
    chassert((&other != this) && (other_compensation != &compensation));
    const Record & other_record = other.get();
    checkCompensationFits(compensation, get(), ErrorCodes::LOGICAL_ERROR);
    if (other_compensation)
        checkCompensationFits(*other_compensation, other_record, ErrorCodes::LOGICAL_ERROR);
    addOrSubtract(other_record, arraysOf(other_record), /* subtract = */ false, &compensation, other_compensation);
}

void TimeSeriesHistogramAccumulator::addCompensation(const Compensation & compensation)
{
    const Record & record = get();
    checkCompensationFits(compensation, record, ErrorCodes::LOGICAL_ERROR);

    /// The terms have the layout of the sum, so `addOrSubtract` adds them bucket by bucket in place, and the arrays of the histogram
    /// read here stay where they are. The hint of the sum is passed, it is the hint of the sum after the addition anyway (see
    /// Compensation).
    Record terms = record;
    terms.zero_count = compensation.zero_count;
    terms.count = compensation.count;
    terms.sum = compensation.sum;
    addOrSubtract(
        terms,
        {.positive_indexes = record.positiveIndexes(),
         .positive_counts = compensation.positive,
         .negative_indexes = record.negativeIndexes(),
         .negative_counts = compensation.negative,
         .custom_values = record.customValues()},
        /* subtract = */ false,
        nullptr,
        nullptr);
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
    compact(nullptr);
}

void TimeSeriesHistogramAccumulator::compact(Compensation * compensation)
{
    Record & record = get();
    /// Both sides are compacted where they are before the arrays move.
    const size_t num_positive
        = compactBuckets(record.positiveIndexes(), record.positiveCounts(), compensation ? &compensation->positive : nullptr);
    const size_t num_negative
        = compactBuckets(record.negativeIndexes(), record.negativeCounts(), compensation ? &compensation->negative : nullptr);
    shrinkBuckets(num_positive, num_negative);
}

bool TimeSeriesHistogramAccumulator::hasOverflow() const
{
    const Record & record = get();
    const auto is_infinite = [](Float64 value) { return std::isinf(value); };
    return std::isinf(record.zero_count) || std::isinf(record.count) || std::isinf(record.sum)
        || std::ranges::any_of(record.positiveCounts(), is_infinite) || std::ranges::any_of(record.negativeCounts(), is_infinite)
        || std::ranges::any_of(record.customValues(), is_infinite);
}

bool TimeSeriesHistogramAccumulator::detectResetForQuery(const Record & previous, const Record & current)
{
    const HistogramRef current_ref = recordRef(current);
    const HistogramRef previous_ref = recordRef(previous);
    return haveSameLayout(current_ref, previous_ref) ? detectResetOfSamplesWithSameLayout(current_ref, previous_ref)
                                                     : detectResetOfSamples(current_ref, previous_ref);
}

void TimeSeriesHistogramAccumulator::serialize(WriteBuffer & buf) const
{
    get().serialize(buf);
}

void TimeSeriesHistogramAccumulator::deserialize(ReadBuffer & buf)
{
    /// The record is read aside: `assign` checks its schema and removes what a histogram with custom buckets doesn't have.
    Record::deserialize(spare, buf);
    assign(Record::at(spare.data()));
}

void TimeSeriesHistogramAccumulator::addOrSubtract(
    const Record & header,
    const Record::Arrays & arrays,
    bool subtract,
    Compensation * compensation,
    const Compensation * other_compensation)
{
    const HistogramRef other = histogramRef(header, arrays);
    chassert(usesCustomBuckets() == Bounds::isCustomBuckets(other.schema));
    /// Only a plain sum is subtracted from, and only a sum with compensation terms takes the terms of its operand.
    chassert(compensation ? !subtract : !other_compensation);

    const auto signed_value = [subtract](Float64 value) { return subtract ? -value : value; };

    get().counter_reset_hint = static_cast<UInt8>(adjustedCounterResetHint(get().counterResetHint(), other.counter_reset_hint));
    if (!usesCustomBuckets())
    {
        /// No threshold equals NaN, so the loop below would never end.
        if (std::isnan(get().zero_threshold) || std::isnan(other.zero_threshold))
            throw Exception(ErrorCodes::INCORRECT_DATA, "A native histogram has the zero threshold NaN");

        /// The zero bucket is widened to cover the zero bucket of `other` without a threshold within a populated bucket of either.
        /// `other_zero_count` is the zero count `other` would have with that zero bucket. The compensation terms of both, if they
        /// have them, are summed as in `zeroCountForLargerThreshold` (Prometheus's other operand has none).
        Float64 other_zero_count = other.zero_count;
        Float64 other_zero_count_compensation = other_compensation ? other_compensation->zero_count : 0;
        Float64 other_zero_threshold = other.zero_threshold;
        while (other_zero_threshold != get().zero_threshold)
        {
            if (get().zero_threshold > other_zero_threshold)
            {
                const WidenedZeroBucket widened = zeroCountForLargerThreshold(other, get().zero_threshold, other_compensation);
                other_zero_count = widened.zero_count;
                other_zero_count_compensation = widened.zero_count_compensation;
                other_zero_threshold = widened.threshold;
            }
            if (other_zero_threshold > get().zero_threshold)
            {
                const WidenedZeroBucket widened = zeroCountForLargerThreshold(recordRef(get()), other_zero_threshold, compensation);
                get().zero_count = widened.zero_count;
                get().zero_threshold = widened.threshold;
                if (compensation)
                    compensation->zero_count = widened.zero_count_compensation;
                /// It moves the arrays of the histogram, so nothing read from it above is used after.
                trimBucketsInZeroBucket(compensation);
            }
        }

        Record & record = get();
        record.zero_count = addWithOptionalCompensation(
            signed_value(other_zero_count), record.zero_count, compensation ? &compensation->zero_count : nullptr);
        if (compensation)
            record.zero_count = timeSeriesKahanAdd(other_zero_count_compensation, record.zero_count, compensation->zero_count);
    }

    Record & record = get();
    record.count = addWithOptionalCompensation(signed_value(other.count), record.count, compensation ? &compensation->count : nullptr);
    record.sum = addWithOptionalCompensation(signed_value(other.sum), record.sum, compensation ? &compensation->sum : nullptr);
    /// The compensation terms of a summed sum, which Prometheus never adds, are added as those of its buckets: unless they are 0.
    if (other_compensation && (other_compensation->count != 0))
        record.count = timeSeriesKahanAdd(other_compensation->count, record.count, compensation->count);
    if (other_compensation && (other_compensation->sum != 0))
        record.sum = timeSeriesKahanAdd(other_compensation->sum, record.sum, compensation->sum);

    BucketCompensation * const positive_terms = compensation ? &compensation->positive : nullptr;
    BucketCompensation * const negative_terms = compensation ? &compensation->negative : nullptr;
    const std::span<const Float64> other_positive_terms
        = other_compensation ? std::span<const Float64>{other_compensation->positive} : std::span<const Float64>{};
    const std::span<const Float64> other_negative_terms
        = other_compensation ? std::span<const Float64>{other_compensation->negative} : std::span<const Float64>{};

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
            subtract, BucketsRef{.indexes = current.positiveIndexes(), .counts = current.positiveCounts()}, positive_terms,
            current.customValues(), other.positive, other_positive_terms, other.custom_values, intersected_bounds,
            next.positiveCounts());
        bytes.swap(spare);
        compact(compensation);
        return;
    }

    /// The operand of the higher resolution is reduced to the lower one: the histogram in place, `other` on the fly.
    if (other.schema < record.schema)
        reduceResolution(other.schema, compensation);

    chassert(!compensation || (positive_terms->size() == record.num_positive));
    chassert(!compensation || (negative_terms->size() == record.num_negative));
    chassert(other_positive_terms.empty() || (compensation && (other_positive_terms.size() == other.positive.size())));
    chassert(other_negative_terms.empty() || (compensation && (other_negative_terms.size() == other.negative.size())));

    const auto start_next_record = [&](size_t num_positive, size_t num_negative) -> Record &
    {
        return startNextRecord(num_positive, num_negative, current.customValues());
    };

    /// The buckets are summed by code compiled for each way of summing: a check of `compensation` per bucket is too slow for the
    /// plain sum.
    PlainSum::Terms no_terms;
    const bool in_next_record = compensation
        ? addBucketsOfBothSides<CompensatedSum>(
            record, *positive_terms, *negative_terms, other, other_positive_terms, other_negative_terms, subtract, start_next_record)
        : addBucketsOfBothSides<PlainSum>(record, no_terms, no_terms, other, no_terms, no_terms, subtract, start_next_record);
    if (in_next_record)
        bytes.swap(spare);
}

void TimeSeriesHistogramAccumulator::trimBucketsInZeroBucket(Compensation * compensation)
{
    Record & record = get();
    emptyBucketsBelowThreshold(
        record.positiveIndexes(), record.positiveCounts(), compensation ? &compensation->positive : nullptr, record.schema,
        record.customValues(), record.zero_threshold);
    emptyBucketsBelowThreshold(
        record.negativeIndexes(), record.negativeCounts(), compensation ? &compensation->negative : nullptr, record.schema,
        record.customValues(), record.zero_threshold);
    /// As Prometheus, which compacts here: every empty bucket goes, not only the trimmed ones.
    compact(compensation);
}

void TimeSeriesHistogramAccumulator::removeUnusedPartsOfCustomBuckets()
{
    /// Prometheus never reads the zero bucket and the negative buckets of a histogram with custom buckets.
    if (!usesCustomBuckets())
        return;
    Record & record = get();
    record.zero_threshold = 0;
    record.zero_count = 0;
    shrinkBuckets(record.num_positive, 0);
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

TimeSeriesHistogramAccumulator::Compensation::Compensation(const TimeSeriesHistogramAccumulator & histogram)
    : positive(histogram.get().num_positive)
    , negative(histogram.get().num_negative)
{
}

void TimeSeriesHistogramAccumulator::Compensation::multiply(Float64 factor)
{
    zero_count *= factor;
    count *= factor;
    sum *= factor;
    for (Float64 & term : positive)
        term *= factor;
    for (Float64 & term : negative)
        term *= factor;
}

void TimeSeriesHistogramAccumulator::Compensation::divide(Float64 divisor)
{
    zero_count /= divisor;
    count /= divisor;
    sum /= divisor;
    /// As the buckets of the sum, see TimeSeriesHistogramAccumulator::divide.
    if (divisor == 0)
    {
        positive.clear();
        negative.clear();
        return;
    }
    for (Float64 & term : positive)
        term /= divisor;
    for (Float64 & term : negative)
        term /= divisor;
}

void TimeSeriesHistogramAccumulator::Compensation::serialize(WriteBuffer & buf) const
{
    writeBinaryLittleEndian(zero_count, buf);
    writeBinaryLittleEndian(count, buf);
    writeBinaryLittleEndian(sum, buf);
    writeFloats(positive, buf);
    writeFloats(negative, buf);
}

void TimeSeriesHistogramAccumulator::Compensation::deserialize(ReadBuffer & buf, const TimeSeriesHistogramAccumulator & histogram)
{
    readBinaryLittleEndian(zero_count, buf);
    readBinaryLittleEndian(count, buf);
    readBinaryLittleEndian(sum, buf);
    readFloats(positive, buf);
    readFloats(negative, buf);
    checkCompensationFits(*this, histogram.get(), ErrorCodes::INCORRECT_DATA);
}

}
