#pragma once

#include <algorithm>
#include <bit>
#include <limits>
#include <span>
#include <utility>

#include <absl/container/inlined_vector.h>

#include <base/inplaceMergeWithBuffer.h>
#include <base/sort.h>

#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <DataTypes/TimeSeries/TimeSeriesDuplicateTimestampRule.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

/// Storage of the timeseries samples of a bucket or of a whole state: a flat array of (timestamp, value) pairs kept sorted by timestamp, where duplicate timestamps keep the largest real value (a NaN survives only when every sample at the timestamp is NaN).
/// Out-of-order samples are appended to an unsorted tail of the array; the tail is sorted and merged into the sorted prefix when the state is read.
/// With `compacting`, used for a whole state, the tail is also sorted and merged in before the buffer grows.
template <typename TimestampType, typename ValueType, bool compacting = false>
class AggregateFunctionTimeseriesSamples
{
public:
    /// The bucket map (`HashMap`) relocates cells with `memcpy` and abandons the source,
    /// which is safe here: the buffer's inline single-sample storage is addressed relative to `this` (and the samples are trivially copyable),
    /// an allocated buffer is reached only through a pointer to the heap - no pointers into itself either way.
    static constexpr bool is_position_independent = true;

    void add(TimestampType timestamp, ValueType value)
    {
        /// An unsorted buffer is compacted before any append can grow it, not only before an out-of-order one.
        if constexpr (compacting)
            compactIfFull(1);
        else
            compactBeforeGrowth(1);
        /// Out-of-order and duplicate timestamps are rare (measured ~1 per 1.5 billion adds on production-shaped multithreaded reads), hence `[[unlikely]]`.
        if (!buffer.empty() && timestamp <= buffer.back().first) [[unlikely]]
        {
            auto & last = buffer.back();
            if (timestamp == last.first)
            {
                last.second = TimeSeriesDuplicateTimestampRule::floatSampleWinner(last.second, value);
                return;
            }
            if (isSorted())
                unsorted_begin = buffer.size();
        }
        buffer.emplace_back(timestamp, value);
    }

    ALWAYS_INLINE void addMany(const TimestampType * __restrict timestamps, const ValueType * __restrict values, size_t count)
    {
        if (count == 0)
            return;

        if constexpr (compacting)
            compactIfFull(count);
        else
            compactBeforeGrowth(count);
        const size_t old_size = buffer.size();
        buffer.resize(old_size + count);
        auto * __restrict appended = buffer.data() + old_size;
        for (size_t i = 0; i < count; ++i)
            appended[i] = {timestamps[i], values[i]};

        if (!isSorted())
            return;

        if (old_size && appended[-1].first >= timestamps[0])
        {
            unsorted_begin = old_size;
            return;
        }

        for (size_t i = 1; i < count; ++i)
        {
            if (timestamps[i - 1] >= timestamps[i])
            {
                unsorted_begin = old_size + i;
                return;
            }
        }
    }

    void merge(const AggregateFunctionTimeseriesSamples & other)
    {
        if (other.buffer.empty())
        {
            /// Nothing to merge: the state is left as is (a rare unsorted state stays unsorted until a later operation sorts it).
            return;
        }

        /// A whole state appends the samples and sorts them later, when the buffer grows or is read.
        if constexpr (compacting)
        {
            compactIfFull(other.buffer.size());
            append(other);
            return;
        }

        if (buffer.empty())
        {
            buffer = other.buffer;
            unsorted_begin = other.unsorted_begin;
            sort();
            return;
        }

        sort();

        /// Both the prefix and the tail of `other` are inserted; one reservation saves a second reallocation.
        buffer.reserve(buffer.size() + other.buffer.size());

        /// The sorted prefix of `other` is merged first, so its order is kept; the unsorted tail of `other`, if any, then becomes the tail of this buffer.
        /// `other` belongs to another state and is kept intact.
        const auto other_prefix_begin = other.buffer.begin();
        const auto other_prefix_end = other.isSorted() ? other.buffer.end() : other.buffer.begin() + other.unsorted_begin;

        /// Partial states often cover disjoint timestamp ranges - then the merge is a plain append or prepend.
        if (buffer.back().first < other_prefix_begin->first)
        {
            buffer.insert(buffer.end(), other_prefix_begin, other_prefix_end);
        }
        else if ((other_prefix_end - 1)->first < buffer.front().first)
        {
            buffer.insert(buffer.begin(), other_prefix_begin, other_prefix_end);
        }
        else
        {
            /// Overlapping ranges: the prefix samples are merged into this buffer right from the buffer of `other`.
            mergeSortedSamples(buffer, other_prefix_begin, other_prefix_end);
        }

        if (other_prefix_end != other.buffer.end())
        {
            unsorted_begin = buffer.size();
            buffer.insert(buffer.end(), other_prefix_end, other.buffer.end());
            sort();
        }
    }

    void serialize(WriteBuffer & buf) const
    {
        /// A rare unsorted state is serialized from a sorted copy, so the state is not mutated behind `const`.
        if (!isSorted()) [[unlikely]]
        {
            Buffer sorted_buffer = buffer;
            sortBuffer(sorted_buffer, unsorted_begin);
            writeSamples(sorted_buffer, buf);
            return;
        }
        writeSamples(buffer, buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        /// Deserialize replaces any previous contents.
        buffer.clear();
        unsorted_begin = NO_UNSORTED;

        size_t sample_count = 0;
        readBinaryLittleEndian(sample_count, buf);
        /// The sample count is read from the state and cannot be trusted, so only a bounded amount is reserved
        /// upfront and `add` grows the buffer while the samples are read. That way a corrupted count fails with
        /// an end-of-buffer error instead of allocating memory for the claimed number of samples.
        buffer.reserve(std::min(sample_count, MAX_SAMPLES_TO_RESERVE));
        /// No order is assumed on the wire (older peers serialize hash-map iteration order): `add` detects disorder while reading and `sort` restores the invariant if it was violated.
        for (size_t s = 0; s < sample_count; ++s)
        {
            TimestampType timestamp;
            readBinaryLittleEndian(timestamp, buf);
            ValueType value;
            readBinaryLittleEndian(value, buf);
            add(timestamp, value);
        }
        sort();
    }

    /// Throws if any sample's timestamp is outside the closed range.
    /// For a sorted buffer, checking the first and last timestamps is sufficient.
    template <typename RangeType>
    void checkTimestampsInRange(const RangeType & range) const
    {
        if (isSorted() && !buffer.empty() && range.contains(buffer.front().first)
            && (buffer.size() == 1 || range.contains(buffer.back().first)))
            return;

        forEachSample([&range](TimestampType timestamp, ValueType)
        {
            if (!range.contains(timestamp))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Cannot deserialize data: timestamp {} is outside its bucket's range",
                    static_cast<Int64>(timestamp));
        });
    }

    /// Invokes `f(timestamp, value)` for every sample, in ascending timestamp order with duplicates collapsed.
    template <typename F>
    void forEachSample(F && f) const
    {
        /// A rare unsorted state is iterated via a sorted copy, so the state is not mutated behind `const`.
        if (!isSorted()) [[unlikely]]
        {
            Buffer sorted_buffer = buffer;
            sortBuffer(sorted_buffer, unsorted_begin);
            for (const auto & [timestamp, value] : sorted_buffer)
                f(timestamp, value);
            return;
        }
        for (const auto & [timestamp, value] : buffer)
            f(timestamp, value);
    }

    using Sample = std::pair<TimestampType, ValueType>;

    /// Invokes `f` with a span of all samples, in ascending timestamp order with duplicates collapsed.
    template <typename F>
    void withSortedSamples(F && f) const
    {
        /// A rare unsorted state is passed as a sorted copy, so the state is not mutated behind `const`.
        if (!isSorted()) [[unlikely]]
        {
            const Buffer sorted_buffer = sortedCopy();
            f(std::span<const Sample>(sorted_buffer.data(), sorted_buffer.size()));
            return;
        }
        f(std::span<const Sample>(buffer.data(), buffer.size()));
    }

    /// Like `withSortedSamples`, for the samples of several states taken together.
    template <typename F>
    static void withSortedSamples(std::span<const AggregateFunctionTimeseriesSamples> parts, F && f) requires compacting
    {
        if (parts.size() == 1)
        {
            parts.front().withSortedSamples(std::forward<F>(f));
            return;
        }
        const Buffer merged = sortedUnion(parts);
        f(std::span<const Sample>(merged.data(), merged.size()));
    }

    static void serialize(std::span<const AggregateFunctionTimeseriesSamples> parts, WriteBuffer & buf) requires compacting
    {
        withSortedSamples(parts, [&buf](std::span<const Sample> samples) { writeSamples(samples, buf); });
    }

private:
    /// How many samples `deserialize` reserves before reading the data. Bigger buffers grow while they are read.
    static constexpr size_t MAX_SAMPLES_TO_RESERVE = compacting ? 65536 : 4096;
    /// A buffer of at most this many sorted runs, or of runs `MIN_AVERAGE_RUN_LENGTH` long on average, is sorted by merging them into another buffer.
    /// More runs that alternate in short stretches are sorted in place, because merging them in pairs takes memory for another copy.
    static constexpr size_t MAX_RUNS_TO_MERGE_INTO = 16;
    /// Runs that alternate in stretches shorter than this on average are merged in pairs; checked every `STRETCHES_PER_CHECK` stretches.
    static constexpr size_t MIN_AVERAGE_STRETCH_LENGTH = 4;
    static constexpr size_t STRETCHES_PER_CHECK = 64;
    /// An unsorted tail whose sorted runs are shorter than this on average is sorted instead of merged run by run.
    static constexpr size_t MIN_AVERAGE_RUN_LENGTH = 32;
    /// A tail shorter than this is comparison-sorted at once; a longer one is first partitioned into groups of this many samples on average.
    static constexpr size_t MIN_PARTITION_SORT_SIZE = 2048;
    static constexpr size_t PARTITION_SORT_GROUP_SIZE = 8;

    /// Some buckets hold a single sample - the inline capacity of 1 keeps it in the state itself with no heap allocation.
    using Buffer = absl::InlinedVector<Sample, /* N = */ 1, AllocatorWithMemoryTracking<Sample>>;

    static void writeSamples(std::span<const Sample> samples, WriteBuffer & buf)
    {
        writeBinaryLittleEndian(samples.size(), buf);
        for (const auto & [timestamp, value] : samples)
        {
            writeBinaryLittleEndian(timestamp, buf);
            writeBinaryLittleEndian(value, buf);
        }
    }

    /// A lambda and not a function, so the comparison is inlined into the algorithms it is passed to.
    static constexpr auto lessByTimestamp = [](const Sample & lhs, const Sample & rhs) { return lhs.first < rhs.first; };

    /// Collapses each run of adjacent samples with equal timestamps into one sample with
    /// `TimeSeriesDuplicateTimestampRule::floatSampleWinner`.
    /// Samples before `start_pos` are already unique.
    static void deduplicateSorted(Buffer & buf, size_t start_pos = 0)
    {
        chassert(start_pos <= buf.size());
        size_t last_unique = start_pos == 0 ? 0 : start_pos - 1;
        for (size_t i = last_unique + 1; i < buf.size(); ++i)
        {
            if (buf[i].first == buf[last_unique].first)
                buf[last_unique].second = TimeSeriesDuplicateTimestampRule::floatSampleWinner(buf[last_unique].second, buf[i].second);
            else
                buf[++last_unique] = buf[i];
        }
        if (!buf.empty())
            buf.resize(last_unique + 1);
    }

    /// Memory for merging runs. One buffer serves all the merges of one sort, and it is allocated only when a merge needs it.
    using MergeBuffer = PODArray<Sample>;

    /// Sorts an unsorted tail. It usually consists of a few ascending runs (the samples of one series or of one part each),
    /// so the runs are found and merged; a tail with too many runs for its size is sorted the usual way.
    static void sortTail(Sample * samples, size_t size, MergeBuffer & merge_buffer)
    {
        /// Merging beats `::sort` while `num_runs <= sqrt(size) / 2`, which is checked as `4 * num_runs * num_runs <= size`.
        Sample * const end = samples + size;
        /// The beginnings of the runs, followed by the end of the last run.
        Sample * run_begins[MAX_RUNS_TO_MERGE + 1];
        size_t num_runs = 0;
        for (Sample * pos = samples; pos != end;)
        {
            if (num_runs == MAX_RUNS_TO_MERGE || 4 * (num_runs + 1) * (num_runs + 1) > size)
            {
                ::sort(samples, end, lessByTimestamp);
                return;
            }
            run_begins[num_runs++] = pos;
            pos = std::is_sorted_until(pos, end, lessByTimestamp);
        }
        run_begins[num_runs] = end;

        /// The tail is empty or already sorted, so there is nothing to merge.
        if (num_runs <= 1)
            return;

        /// Adjacent runs are merged pairwise until one run is left: at first the found runs, then the runs made of `step` found runs each.
        auto for_each_merge = [&](auto && f)
        {
            for (size_t step = 1; step < num_runs; step *= 2)
                for (size_t i = 0; i + step < num_runs; i += 2 * step)
                    f(run_begins[i], run_begins[i + step], run_begins[std::min(i + 2 * step, num_runs)]);
        };

        /// The memory for all the merges is allocated at once: a merge copies the shorter of its two runs.
        size_t largest_copy_size = 0;
        for_each_merge([&](Sample * run_begin, Sample * run_middle, Sample * run_end)
        {
            largest_copy_size = std::max(largest_copy_size, std::min<size_t>(run_middle - run_begin, run_end - run_middle));
        });
        merge_buffer.resize_exact(std::max(merge_buffer.size(), largest_copy_size));

        for_each_merge([&](Sample * run_begin, Sample * run_middle, Sample * run_end)
        {
            inplaceMergeWithTempBuffer(run_begin, run_middle, run_end, merge_buffer, lessByTimestamp);
        });
    }

    /// Sorts the tail `[start_pos, size)` of a buffer whose prefix `[0, start_pos)` is sorted and unique, and merges the tail into the prefix.
    static void sortBuffer(Buffer & buf, size_t start_pos = 0)
    {
        chassert(start_pos <= buf.size());
        MergeBuffer merge_buffer;
        if constexpr (compacting)
        {
            /// The tail of a whole state is made of long sorted runs (one per part read), which are merged instead of sorted.
            if (!mergeTailRuns(buf, start_pos))
            {
                sortSamples(buf.data() + start_pos, buf.data() + buf.size());
                inplaceMergeWithTempBuffer(buf.begin(), buf.begin() + start_pos, buf.end(), merge_buffer, lessByTimestamp);
            }
            /// A tail folded into the prefix entirely leaves nothing to deduplicate.
            if (buf.size() != start_pos)
                deduplicateSorted(buf);
            return;
        }
        sortTail(buf.data() + start_pos, buf.size() - start_pos, merge_buffer);
        /// Many series with equal timestamps in one bucket collapse to the distinct timestamps here; only those are merged into the prefix.
        deduplicateSorted(buf, start_pos);
        mergeSortedTail(buf, start_pos, merge_buffer);
    }

    /// Merges the sorted and unique tail `[tail_begin, size)` into the sorted and unique prefix `[0, tail_begin)` in place.
    static void mergeSortedTail(Buffer & buf, size_t tail_begin, MergeBuffer & merge_buffer)
    {
        chassert(tail_begin <= buf.size());
        if (tail_begin == buf.size())
            return;

        /// A tail that lies entirely before the prefix, such as an older part read after a newer one, is moved in front of it.
        if ((buf.end() - 1)->first < buf.begin()->first)
        {
            std::rotate(buf.begin(), buf.begin() + tail_begin, buf.end());
            return;
        }

        /// The prefix samples before `merge_begin` are less than every sample of the tail, so they keep their positions,
        /// and the merge and the deduplication start at `merge_begin`.
        auto tail = buf.begin() + tail_begin;
        auto merge_begin = std::lower_bound(buf.begin(), tail, *tail, lessByTimestamp);
        /// With the tail after the prefix there is nothing to merge, and a unique tail leaves nothing to deduplicate.
        if (merge_begin == tail)
            return;
        inplaceMergeWithTempBuffer(merge_begin, tail, buf.end(), merge_buffer, lessByTimestamp);
        deduplicateSorted(buf, merge_begin - buf.begin());
    }

    /// Merges the sorted and unique samples `[other_begin, other_end)` of another buffer into the sorted and unique buffer `buf`.
    /// The buffer is grown first, and then the samples are merged into it starting from its end, so no other memory is needed.
    static void mergeSortedSamples(Buffer & buf, const Sample * other_begin, const Sample * other_end)
    {
        chassert(other_begin != other_end);
        const size_t old_size = buf.size();
        /// The samples before `merge_begin` are less than every sample of `other`, so they keep their positions,
        /// and the merge and the deduplication start at `merge_begin`.
        const size_t merge_begin = std::lower_bound(buf.begin(), buf.end(), *other_begin, lessByTimestamp) - buf.begin();
        buf.resize(old_size + (other_end - other_begin));
        inplaceMergeWithOtherBuffer(buf.data() + merge_begin, buf.data() + old_size, buf.data() + buf.size(), other_begin, other_end, lessByTimestamp);
        deduplicateSorted(buf, merge_begin);
    }

    /// Sorts the samples in [first, last) by timestamp. A long range is first split into groups of consecutive timestamps
    /// in one counting pass, and the small groups are sorted on their own, which costs much less per sample
    /// than comparison-sorting the whole range.
    static void sortSamples(Sample * first, Sample * last)
    {
        const size_t size = last - first;
        /// The group offsets below are 32-bit, so a tail of 2^32 samples or more is comparison-sorted.
        if (size < MIN_PARTITION_SORT_SIZE || size > std::numeric_limits<UInt32>::max())
        {
            ::sort(first, last, lessByTimestamp);
            return;
        }

        const auto minmax = std::minmax_element(first, last, lessByTimestamp);
        /// The sign bit is flipped, so negative timestamps stay below positive ones and the subtraction does not wrap.
        auto to_unsigned = [](TimestampType timestamp) { return static_cast<UInt64>(static_cast<Int64>(timestamp)) ^ (UInt64{1} << 63); };
        const UInt64 min_timestamp = to_unsigned(minmax.first->first);
        auto offset = [&](TimestampType timestamp) { return to_unsigned(timestamp) - min_timestamp; };

        /// The offsets are scaled down to 32 bits, so that `(offset >> shift) * scale` fits 64 bits and a group index is below `groups`.
        const UInt64 span = offset(minmax.second->first);
        const unsigned shift = (span >> 32) ? std::bit_width(span >> 32) : 0;
        const UInt64 scaled_span = (span >> shift) + 1;
        const size_t groups = size / PARTITION_SORT_GROUP_SIZE;
        const UInt64 scale = (static_cast<UInt64>(groups) << 32) / scaled_span;
        auto group_of = [&](TimestampType timestamp) { return static_cast<size_t>(((offset(timestamp) >> shift) * scale) >> 32); };

        /// `group_ends[g]` first holds the start of group `g` and ends up holding its end.
        VectorWithMemoryTracking<UInt32> group_ends(groups + 1);
        for (const Sample * sample = first; sample != last; ++sample)
            ++group_ends[group_of(sample->first) + 1];
        for (size_t g = 0; g < groups; ++g)
            group_ends[g + 1] += group_ends[g];

        Buffer partitioned;
        partitioned.resize(size);
        for (const Sample * sample = first; sample != last; ++sample)
            partitioned[group_ends[group_of(sample->first)]++] = *sample;

        size_t group_begin = 0;
        for (size_t g = 0; g < groups; ++g)
        {
            ::sort(partitioned.data() + group_begin, partitioned.data() + group_ends[g], lessByTimestamp);
            group_begin = group_ends[g];
        }
        std::copy(partitioned.begin(), partitioned.end(), first);
    }

    /// Merges a tail made of long sorted runs (one per part read) into the buffer; returns false if the runs are short.
    static bool mergeTailRuns(Buffer & buf, size_t unsorted_begin)
    {
        const size_t max_runs = (buf.size() - unsorted_begin) / MIN_AVERAGE_RUN_LENGTH + 1;
        absl::InlinedVector<size_t, 16> bounds{unsorted_begin};
        for (size_t i = unsorted_begin + 1; i < buf.size(); ++i)
        {
            if (buf[i].first >= buf[i - 1].first)
                continue;
            if (bounds.size() == max_runs)
                return false;
            bounds.push_back(i);
        }
        bounds.push_back(buf.size());

        /// Samples that repeat timestamps of the prefix are folded into it rather than merged and deduplicated.
        buf.resize(foldRunsIntoPrefix(buf.data(), bounds));
        if (buf.size() == unsorted_begin)
            return true;

        Buffer tmp;
        mergeRuns(buf.data(), bounds.data(), bounds.size() - 1, tmp);
        gallopMerge(buf.data(), buf.data() + unsorted_begin, buf.data() + buf.size(), tmp);
        return true;
    }

    /// Folds the samples of the tail runs `[bounds[i], bounds[i + 1])` that repeat a timestamp of the sorted prefix `[0, bounds[0])` into it, moves the
    /// other samples together and drops the emptied runs; returns the new end. Only a run that starts with such a timestamp (a series sent again) is folded.
    static size_t foldRunsIntoPrefix(Sample * data, absl::InlinedVector<size_t, 16> & bounds)
    {
        Sample * const prefix_end = data + bounds[0];
        size_t out = bounds[0];
        size_t kept_runs = 0;
        for (size_t run = 0; run + 1 < bounds.size(); ++run)
        {
            const size_t begin = bounds[run];
            const size_t end = bounds[run + 1];
            const size_t run_out = out;
            const TimestampType first_timestamp = data[begin].first;
            Sample * match = prefix_end;
            if (data != prefix_end && data->first <= first_timestamp && first_timestamp <= prefix_end[-1].first)
                match = std::lower_bound(data, prefix_end, data[begin], lessByTimestamp);
            if (match == prefix_end || match->first != first_timestamp)
            {
                if (out != begin)
                    std::copy(data + begin, data + end, data + out);
                out += end - begin;
            }
            else
            {
                for (size_t i = begin; i < end; ++i)
                {
                    const Sample sample = data[i];
                    if (match != prefix_end && match->first < sample.first)
                        match = gallop(match, prefix_end, [&](const Sample & prefix_sample) { return prefix_sample.first < sample.first; });
                    if (match != prefix_end && match->first == sample.first)
                    {
                        match->second = TimeSeriesDuplicateTimestampRule::floatSampleWinner(match->second, sample.second);
                        ++match;
                    }
                    else
                        data[out++] = sample;
                }
            }
            if (out != run_out)
                bounds[kept_runs++] = run_out;
        }
        bounds.resize(kept_runs);
        bounds.push_back(out);
        return out;
    }

    /// Merges the `count` adjacent sorted runs starting at `bounds[0..count)`, the last one ending at `bounds[count]`.
    static void mergeRuns(Sample * data, const size_t * bounds, size_t count, Buffer & tmp)
    {
        if (count < 2)
            return;
        const size_t half = count / 2;
        mergeRuns(data, bounds, half, tmp);
        mergeRuns(data, bounds + half, count - half, tmp);
        gallopMerge(data + bounds[0], data + bounds[half], data + bounds[count], tmp);
    }

    struct Run
    {
        const Sample * begin;
        const Sample * end;
    };
    using Runs = absl::InlinedVector<Run, MAX_RUNS_TO_MERGE_INTO>;

    /// Collects the sorted part and the sorted runs of the tail; returns false if there are more than `MAX_RUNS_TO_MERGE_INTO` runs
    /// and they are shorter than `MIN_AVERAGE_RUN_LENGTH` on average.
    bool findRuns(Runs & runs, bool & has_duplicates) const
    {
        runs.clear();
        has_duplicates = false;
        return appendRuns(runs, has_duplicates, std::max(MAX_RUNS_TO_MERGE_INTO + 1, buffer.size() / MIN_AVERAGE_RUN_LENGTH + 1));
    }

    /// Appends the sorted part and the sorted runs of the tail to `runs`; returns false if that makes more than `max_runs` runs.
    bool appendRuns(Runs & runs, bool & has_duplicates, size_t max_runs) const
    {
        if (buffer.empty())
            return true;
        const Sample * data = buffer.data();
        const size_t tail_begin = isSorted() ? buffer.size() : unsorted_begin;
        size_t run_begin = 0;
        for (size_t i = tail_begin; i < buffer.size(); ++i)
        {
            if (i != tail_begin && data[i].first > data[i - 1].first)
                continue;
            if (i != tail_begin && data[i].first == data[i - 1].first)
            {
                has_duplicates = true;
                continue;
            }
            if (runs.size() == max_runs)
                return false;
            runs.push_back({data + run_begin, data + i});
            run_begin = i;
        }
        if (runs.size() == max_runs)
            return false;
        runs.push_back({data + run_begin, data + buffer.size()});
        return true;
    }

    /// Returns the samples of all parts sorted and deduplicated: long sorted runs are merged, short ones sorted.
    static Buffer sortedUnion(std::span<const AggregateFunctionTimeseriesSamples> parts)
    {
        size_t total = 0;
        for (const auto & part : parts)
            total += part.buffer.size();

        Buffer merged;
        merged.reserve(total);
        Runs runs;
        bool has_duplicates = false;
        bool long_runs = true;
        for (const auto & part : parts)
            long_runs = long_runs && part.appendRuns(runs, has_duplicates, total / MIN_AVERAGE_RUN_LENGTH + parts.size());
        if (long_runs)
        {
            mergeRunsInto(runs, merged, has_duplicates);
            return merged;
        }

        for (const auto & part : parts)
            merged.insert(merged.end(), part.buffer.begin(), part.buffer.end());
        sortSamples(merged.data(), merged.data() + merged.size());
        deduplicateSorted(merged);
        return merged;
    }

    /// Writes the samples of the runs to the empty `dst` sorted and deduplicated. The run with the smallest next timestamp gives its samples
    /// up to the next timestamp of the other runs at once; runs that alternate in short stretches (e.g. with shared timestamps) are merged in pairs.
    /// Without `in_pairs` such runs are left to the caller: false is returned and `dst` holds no result.
    static bool mergeRunsInto(Runs & runs, Buffer & dst, bool has_duplicates, bool in_pairs = true)
    {
        size_t total = 0;
        for (const auto & run : runs)
            total += run.end - run.begin;
        dst.resize(total);
        Sample * const out_begin = dst.data();
        Sample * out = out_begin;

        /// The runs are kept in a heap with the smallest next timestamp on top, so a stretch costs time logarithmic in the number of runs.
        auto earlier = [](const Run & lhs, const Run & rhs) { return lhs.begin->first < rhs.begin->first; };
        auto later = [&](const Run & lhs, const Run & rhs) { return earlier(rhs, lhs); };
        std::make_heap(runs.begin(), runs.end(), later);
        size_t stretches = 0;
        const Sample * window_begin = out;
        while (runs.size() > 2)
        {
            std::pop_heap(runs.begin(), runs.end(), later);
            Run & run = runs.back();
            const TimestampType next = runs.front().begin->first;
            const Sample * stop = run.begin + 1;
            if (stop != run.end && stop->first <= next)
                stop = gallop(stop, run.end, [&](const Sample & sample) { return sample.first <= next; });
            /// The first sample may share its timestamp with the last one written, which comes from another run.
            if (out != out_begin && run.begin->first == out[-1].first)
            {
                out[-1].second = TimeSeriesDuplicateTimestampRule::floatSampleWinner(out[-1].second, run.begin->second);
                ++run.begin;
            }
            out = std::copy(run.begin, stop, out);
            run.begin = stop;
            if (run.begin == run.end)
                runs.pop_back();
            else
                std::push_heap(runs.begin(), runs.end(), later);
            if (++stretches % STRETCHES_PER_CHECK == 0)
            {
                if (static_cast<size_t>(out - window_begin) < STRETCHES_PER_CHECK * MIN_AVERAGE_STRETCH_LENGTH)
                {
                    if (!in_pairs)
                        return false;
                    break;
                }
                window_begin = out;
            }
        }

        /// The rest is merged without looking at the samples written so far, so its first sample may repeat the last one.
        /// The runs are merged in the order of their next timestamps, so the stretches grow from level to level.
        ::sort(runs.begin(), runs.end(), earlier);
        Sample * const rest_begin = out;
        out = runs.size() == 1 ? std::copy(runs.front().begin, runs.front().end, out) : mergeInPairs(runs, out);
        if (rest_begin != out_begin && rest_begin != out && rest_begin[-1].first == rest_begin->first)
            has_duplicates = true;
        dst.resize(out - out_begin);
        if (has_duplicates)
            deduplicateSorted(dst);
        return true;
    }

    /// Writes the samples of the runs to `out` sorted, merging adjacent runs in pairs level by level between `out` and a temporary buffer.
    /// The last level writes to `out`; returns the end of the written samples.
    static Sample * mergeInPairs(Runs & runs, Sample * out)
    {
        size_t total = 0;
        for (const auto & run : runs)
            total += run.end - run.begin;
        size_t levels = 0;
        while ((size_t{1} << levels) < runs.size())
            ++levels;
        Buffer tmp;
        if (levels > 1)
            tmp.resize(total);

        Runs merged_runs;
        size_t written = 0;
        for (size_t level = 0; level < levels; ++level)
        {
            Sample * const level_begin = (levels - 1 - level) % 2 == 0 ? out : tmp.data();
            Sample * level_out = level_begin;
            merged_runs.clear();
            for (size_t i = 0; i < runs.size(); i += 2)
            {
                Sample * begin = level_out;
                if (i + 1 < runs.size())
                    level_out = mergeTwo(runs[i], runs[i + 1], level_out);
                else
                    level_out = std::copy(runs[i].begin, runs[i].end, level_out);
                merged_runs.push_back({begin, level_out});
            }
            runs.swap(merged_runs);
            written = level_out - level_begin;
        }
        /// The last level wrote to `out`. The count is returned as an offset so that the pointer into `tmp` does not escape.
        return out + written;
    }

    /// Writes the samples of two sorted runs to `out` in timestamp order; samples of both runs with the same timestamp become one.
    static Sample * mergeTwo(Run lhs, Run rhs, Sample * out)
    {
        while (lhs.begin != lhs.end && rhs.begin != rhs.end)
        {
            if (lhs.begin->first < rhs.begin->first)
            {
                const TimestampType next = rhs.begin->first;
                const Sample * stop = gallop(lhs.begin, lhs.end, [&](const Sample & sample) { return sample.first < next; });
                out = std::copy(lhs.begin, stop, out);
                lhs.begin = stop;
            }
            else if (rhs.begin->first < lhs.begin->first)
            {
                const TimestampType next = lhs.begin->first;
                const Sample * stop = gallop(rhs.begin, rhs.end, [&](const Sample & sample) { return sample.first < next; });
                out = std::copy(rhs.begin, stop, out);
                rhs.begin = stop;
            }
            else
            {
                *out++ = {lhs.begin->first, TimeSeriesDuplicateTimestampRule::floatSampleWinner(lhs.begin->second, rhs.begin->second)};
                ++lhs.begin;
                ++rhs.begin;
            }
        }
        out = std::copy(lhs.begin, lhs.end, out);
        return std::copy(rhs.begin, rhs.end, out);
    }

    /// Merges the sorted ranges [first, middle) and [middle, last), moving each stretch of one side
    /// that comes before the other side's next sample at once. Equal timestamps keep the left side first.
    static void gallopMerge(Sample * first, Sample * middle, Sample * last, Buffer & tmp)
    {
        /// Samples that are already in place at either end are not moved.
        first = std::upper_bound(first, middle, *middle, lessByTimestamp);
        last = std::lower_bound(middle, last, middle[-1], lessByTimestamp);
        if (first == middle || middle == last)
            return;

        tmp.assign(first, middle);
        const Sample * left = tmp.data();
        const Sample * left_end = left + tmp.size();
        Sample * right = middle;
        Sample * out = first;
        while (true)
        {
            Sample * right_stop = gallop(right, last, [&](const Sample & sample) { return sample.first < left->first; });
            out = std::copy(right, right_stop, out);
            right = right_stop;
            if (right == last)
                break;
            const Sample * left_stop = gallop(left, left_end, [&](const Sample & sample) { return sample.first <= right->first; });
            out = std::copy(left, left_stop, out);
            left = left_stop;
            if (left == left_end)
                return;
        }
        std::copy(left, left_end, out);
    }

    /// Returns the end of the prefix of [begin, end) where `pred` holds, knowing it holds for `*begin`.
    /// Probes positions 1, 3, 7, 15, ... and then bisects, so a long stretch costs few comparisons.
    template <typename Iterator, typename Pred>
    static Iterator gallop(Iterator begin, Iterator end, Pred pred)
    {
        const size_t size = end - begin;
        size_t low = 1;
        size_t high = 2;
        while (high <= size && pred(begin[high - 1]))
        {
            low = high;
            high *= 2;
        }
        return std::partition_point(begin + low, begin + std::min(high - 1, size), pred);
    }

    /// Returns the samples of an unsorted state sorted and deduplicated, leaving the state as is.
    [[nodiscard]] Buffer sortedCopy() const
    {
        Buffer sorted_buffer;
        if constexpr (compacting)
        {
            Runs runs;
            bool has_duplicates = false;
            if (findRuns(runs, has_duplicates))
            {
                sorted_buffer.reserve(buffer.size());
                if (mergeRunsInto(runs, sorted_buffer, has_duplicates, /* in_pairs = */ runs.size() <= MAX_RUNS_TO_MERGE_INTO + 1))
                    return sorted_buffer;
            }
        }
        sorted_buffer = buffer;
        sortBuffer(sorted_buffer, unsorted_begin);
        return sorted_buffer;
    }

    /// Restores the invariant in place after out-of-order `add`s; no-op in the common (already sorted) case.
    void sort()
    {
        if (isSorted())
            return;
        sortBuffer(buffer, unsorted_begin);
        unsorted_begin = NO_UNSORTED;
    }

    [[nodiscard]] bool isSorted() const { return unsorted_begin == NO_UNSORTED; }

    /// Duplicates (the same timestamps coming from many series) can make the unsorted tail much longer than the number of distinct timestamps.
    /// So before the buffer would be reallocated, the unsorted tail is sorted and deduplicated, which can leave enough room to avoid growing.
    /// If more than a half of the capacity is still used, the buffer is grown geometrically right away, so a nearly full buffer is not compacted again by every following add.
    ALWAYS_INLINE void compactBeforeGrowth(size_t extra)
    {
        if (buffer.size() + extra <= buffer.capacity() || isSorted())
            return;
        /// A small buffer is cheaper to grow than to sort at every growth.
        if (buffer.capacity() < MIN_CAPACITY_TO_COMPACT)
            return;
        sort();
        if (buffer.size() > buffer.capacity() / 2)
            buffer.reserve(std::max(buffer.size() + extra, 2 * buffer.capacity()));
    }

    /// The most runs of an unsorted tail that are merged, whatever its size.
    static constexpr size_t MAX_RUNS_TO_MERGE = 64;

    /// Buffers with a smaller capacity grow without sorting the unsorted tail first.
    static constexpr size_t MIN_CAPACITY_TO_COMPACT = 64;

    /// An unsorted buffer is sorted before it grows, so duplicate timestamps collapse instead of taking memory.
    void compactIfFull(size_t count)
    {
        if (isSorted() || buffer.size() + count <= buffer.capacity())
            return;
        compact(count);
    }

    void NO_INLINE compact(size_t count)
    {
        /// When the sorted part alone needs a bigger buffer, a few runs or long runs are merged right into it, which costs about as much as growing.
        if (unsorted_begin + count > buffer.capacity() / 2)
        {
            Runs runs;
            bool has_duplicates = false;
            if (findRuns(runs, has_duplicates))
            {
                Buffer merged;
                merged.reserve(std::max(buffer.capacity() * 2, buffer.size() + count));
                if (mergeRunsInto(runs, merged, has_duplicates, /* in_pairs = */ runs.size() <= MAX_RUNS_TO_MERGE_INTO + 1))
                {
                    buffer = std::move(merged);
                    unsorted_begin = NO_UNSORTED;
                    return;
                }
            }
        }

        sort();
        /// Grow when sorting freed less than half of the buffer, so a full sort happens at most once per half-buffer of new samples.
        if (buffer.size() + count > buffer.capacity() / 2)
            buffer.reserve(std::max(buffer.capacity() * 2, buffer.size() + count));
    }

    /// Appends the samples of another state; its unsorted tail is sorted where it lands, so the buffer's tail stays made of long sorted runs.
    void append(const AggregateFunctionTimeseriesSamples & other)
    {
        const size_t old_size = buffer.size();
        buffer.insert(buffer.end(), other.buffer.begin(), other.buffer.end());
        const bool in_order = other.isSorted() && (old_size == 0 || buffer[old_size - 1].first < buffer[old_size].first);
        if (isSorted() && !in_order)
            unsorted_begin = old_size ? old_size : other.unsorted_begin;
        if (!other.isSorted())
            sortSamples(buffer.data() + old_size + other.unsorted_begin, buffer.data() + buffer.size());
    }

    /// The value of `unsorted_begin` for a buffer with no unsorted tail.
    static constexpr size_t NO_UNSORTED = std::numeric_limits<size_t>::max();

    /// The samples. The prefix `[0, unsorted_begin)` is sorted by timestamp and unique, the rest is in arbitrary order;
    /// `NO_UNSORTED` means the whole buffer is sorted and unique.
    Buffer buffer;
    size_t unsorted_begin = NO_UNSORTED;
};

/// All samples of a state, kept in one or more compacting buffers. A merge with a state that is destroyed right after
/// moves its buffers over instead of copying them, and the buffers are merged only when the samples are read.
template <typename TimestampType, typename ValueType>
class AggregateFunctionTimeseriesFlatSamples
{
public:
    using Samples = AggregateFunctionTimeseriesSamples<TimestampType, ValueType, /* compacting = */ true>;
    using Sample = typename Samples::Sample;

    AggregateFunctionTimeseriesFlatSamples() : parts(1) {}

    void add(TimestampType timestamp, ValueType value) { parts.front().add(timestamp, value); }

    ALWAYS_INLINE void addMany(const TimestampType * __restrict timestamps, const ValueType * __restrict values, size_t count)
    {
        parts.front().addMany(timestamps, values, count);
    }

    void merge(const AggregateFunctionTimeseriesFlatSamples & other)
    {
        for (const auto & part : other.parts)
            parts.front().merge(part);
    }

    /// Takes the samples of `other`, which must be destroyed right after.
    void mergeAndDestroy(AggregateFunctionTimeseriesFlatSamples & other)
    {
        if (parts.size() + other.parts.size() > MAX_PARTS)
        {
            merge(other);
            return;
        }
        parts.reserve(parts.size() + other.parts.size());
        for (auto & part : other.parts)
            parts.push_back(std::move(part));
    }

    void serialize(WriteBuffer & buf) const { Samples::serialize(parts, buf); }

    void deserialize(ReadBuffer & buf)
    {
        parts.resize(1);
        parts.front().deserialize(buf);
    }

    /// Invokes `f` with a span of all samples, in ascending timestamp order with duplicates collapsed.
    template <typename F>
    void withSortedSamples(F && f) const
    {
        Samples::withSortedSamples(parts, std::forward<F>(f));
    }

private:
    /// Reading merges the runs of all buffers, so their number is bounded.
    static constexpr size_t MAX_PARTS = 64;

    absl::InlinedVector<Samples, 1> parts;
};

}
