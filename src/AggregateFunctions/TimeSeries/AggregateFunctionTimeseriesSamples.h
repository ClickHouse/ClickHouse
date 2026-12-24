#pragma once

#include <optional>

#include <algorithm>
#include <bit>
#include <memory>
#include <span>
#include <utility>

#include <base/sort.h>

#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>

#include <DataTypes/TimeSeries/TimeSeriesDuplicateTimestampRule.h>


namespace DB
{

/// Stores the samples of a state as (timestamp, value) pairs.
///
/// The samples are read in ascending timestamp order, one sample per timestamp: of the samples with the same timestamp
/// the largest real value is kept (a NaN is kept only if all of them are NaN).
///
/// The samples are kept in chunks:
///
///     sorted chunks                         growing chunk
///     [10 20 30]  [50 60 70]  [55 65]       [90 80 85]  <- new samples
///
/// - A sorted chunk has strictly ascending timestamps and is never changed.
/// - New samples are added to the growing chunk, which becomes a new sorted chunk when it is big enough.
/// - Sorted chunks can go in any order and overlap.
///
/// The sorted chunks are put in order, and the overlapping ones are merged, when the number of samples doubles
/// and when `getSortedChunks` is called to calculate the result. That call also turns the growing chunk into a sorted chunk:
///
///     [10 20 30]  [50 55 60 65 70]  [80 85 90]
///
/// Then every bucket of the state is a range of samples going through one or more consecutive chunks.
template <typename TimestampType, typename ValueType, void (*check_merge_cancelled)() = nullptr>
class AggregateFunctionTimeseriesSamples
{
public:
    using Sample = std::pair<TimestampType, ValueType>;

    /// A sorted chunk is immutable, so states can share it.
    using Chunk = PODArray<Sample>;
    using ChunkPtr = std::shared_ptr<const Chunk>;
    using ChunkList = VectorWithMemoryTracking<ChunkPtr>;

    /// The samples of one bucket of a sorted state: a range of samples with ascending timestamps going through consecutive sorted chunks.
    /// Most buckets lie in one chunk, so the samples of the bucket in its first chunk are kept as a span,
    /// and reading them doesn't go through the pointer to the chunk.
    struct Bucket
    {
        /// The samples of the bucket in its first chunk.
        std::span<const Sample> first_chunk_samples;
        /// The chunks following the first one where the bucket goes on. Empty for a bucket which lies in one chunk.
        std::span<const ChunkPtr> next_chunks;
        /// The position after the last sample of the bucket in `next_chunks.back()`.
        size_t end_in_last_chunk = 0;

        [[nodiscard]] bool empty() const { return first_chunk_samples.empty(); }

        [[nodiscard]] size_t size() const
        {
            size_t sample_count = first_chunk_samples.size();
            for (size_t i = 0; i != next_chunks.size(); ++i)
                sample_count += (i + 1 == next_chunks.size()) ? end_in_last_chunk : next_chunks[i]->size();
            return sample_count;
        }

        /// Invokes `f(samples)` for the samples of the bucket in each of its chunks: a span of samples with ascending timestamps,
        /// and the timestamps go on ascending from one span to the next.
        template <typename F>
        ALWAYS_INLINE void forEachChunk(F && f) const
        {
            f(first_chunk_samples);
            for (size_t i = 0; i != next_chunks.size(); ++i)
            {
                const Chunk & chunk = *next_chunks[i];
                f(std::span<const Sample>(chunk.data(), (i + 1 == next_chunks.size()) ? end_in_last_chunk : chunk.size()));
            }
        }
    };

    /// Splits the sorted chunks returned by `getSortedChunks` into buckets.
    class BucketSplitter
    {
    public:
        explicit BucketSplitter(std::span<const ChunkPtr> chunks_) : chunks(chunks_) { seekToChunk(0); }

        [[nodiscard]] bool isFinished() const { return pos == chunk_end; }

        /// The timestamp of the next sample.
        [[nodiscard]] TimestampType getNextTimestamp() const
        {
            chassert(!isFinished());
            return pos->first;
        }

        /// Returns the next sample together with the samples following it which have timestamps not greater than `last_timestamp`.
        template <typename CheckCancelled>
        ALWAYS_INLINE Bucket nextBucket(Int64 last_timestamp, CheckCancelled && check_cancelled)
        {
            chassert(!isFinished());
            const Sample * begin = pos;
            ++pos;
            if (static_cast<Int64>(chunk_end[-1].first) <= last_timestamp)
            {
                /// The rest of the chunk belongs to the bucket, so its samples are not checked one by one.
                pos = chunk_end;
            }
            else
            {
                while (pos != chunk_end && static_cast<Int64>(pos->first) <= last_timestamp)
                {
                    ++pos;
                    check_cancelled();
                }
            }

            Bucket bucket;
            bucket.first_chunk_samples = std::span<const Sample>(begin, pos);
            if (pos != chunk_end)
                return bucket;

            /// The chunk is over. The bucket goes on in the next chunks while they start with its samples.
            const size_t next_chunks_begin = chunk_index + 1;
            size_t num_next_chunks = 0;
            seekToChunk(next_chunks_begin);
            while (!isFinished() && static_cast<Int64>(pos->first) <= last_timestamp)
            {
                check_cancelled();
                ++num_next_chunks;
                if (static_cast<Int64>(chunk_end[-1].first) <= last_timestamp)
                {
                    bucket.end_in_last_chunk = chunk_end - pos;
                    seekToChunk(chunk_index + 1);
                }
                else
                {
                    const Sample * chunk_begin = pos;
                    while (static_cast<Int64>(pos->first) <= last_timestamp)
                    {
                        ++pos;
                        check_cancelled();
                    }
                    bucket.end_in_last_chunk = pos - chunk_begin;
                    break;
                }
            }
            bucket.next_chunks = chunks.subspan(next_chunks_begin, num_next_chunks);
            return bucket;
        }

    private:
        void seekToChunk(size_t index)
        {
            chunk_index = index;
            if (index < chunks.size())
            {
                const Chunk & chunk = *chunks[index];
                pos = chunk.data();
                chunk_end = pos + chunk.size();
            }
            else
            {
                pos = nullptr;
                chunk_end = nullptr;
            }
        }

        std::span<const ChunkPtr> chunks;
        /// The chunk with the next sample, the position of that sample and the end of the samples of that chunk.
        /// `pos == chunk_end` after all the samples have been read.
        size_t chunk_index = 0;
        const Sample * pos = nullptr;
        const Sample * chunk_end = nullptr;
    };

    AggregateFunctionTimeseriesSamples() = default;

    /// Copies only the growing chunk and the pointers to the sorted chunks.
    AggregateFunctionTimeseriesSamples(const AggregateFunctionTimeseriesSamples & other)
    {
        copyFrom(other);
    }

    AggregateFunctionTimeseriesSamples & operator=(const AggregateFunctionTimeseriesSamples & other)
    {
        if (this != &other)
            copyFrom(other);
        return *this;
    }

    ALWAYS_INLINE void add(TimestampType timestamp, ValueType value)
    {
        auto & samples = growing_chunk.samples;
        chassert(samples.capacity() <= MAX_GROWING_CHUNK_SIZE);
        /// The capacity of the growing chunk is at most `MAX_GROWING_CHUNK_SIZE`, so the chunk doesn't get full here.
        if (!samples.empty() && samples.back().first < timestamp && samples.size() + 1 < samples.capacity()) [[likely]]
        {
            samples.emplace_back(timestamp, value);
            return;
        }
        addSlow(timestamp, value);
    }

    ALWAYS_INLINE void addMany(const TimestampType * __restrict timestamps, const ValueType * __restrict values, size_t count)
    {
        addSamples(SamplesInTwoArrays{timestamps, values}, count);
    }

    /// Like `addMany`, but in pieces of at most `MAX_GROWING_CHUNK_SIZE` samples: samples in timestamp order then make the same chunks as with `add`.
    ALWAYS_INLINE void addManyInGrowingChunks(const TimestampType * __restrict timestamps, const ValueType * __restrict values, size_t count)
    {
        for (size_t i = 0; i < count; i += MAX_GROWING_CHUNK_SIZE)
            addMany(timestamps + i, values + i, std::min(count - i, MAX_GROWING_CHUNK_SIZE));
    }

    void merge(const AggregateFunctionTimeseriesSamples & other)
    {
        if (other.empty())
            return;

        /// The chunks of both states are collected here, and they are put in order later.
        if (empty())
        {
            *this = other;
            return;
        }

        if (!other.sorted_chunks.chunks.empty())
        {
            /// A sorted growing chunk goes to a chunk before the chunks of `other`. Otherwise it would take the samples of
            /// the growing chunk of `other`, and partial states following each other would give overlapping chunks.
            if (growing_chunk.is_sorted && !growing_chunk.samples.empty())
                flushGrowingChunk();
            /// Sorted chunks are never changed, so they are shared with `other` and their samples are not copied.
            for (const auto & chunk : other.sorted_chunks.chunks)
                addSortedChunk(chunk);
        }

        addSamples(SamplesInOneArray{other.growing_chunk.samples.data()}, other.growing_chunk.samples.size());
    }

    void serialize(WriteBuffer & buf) const
    {
        /// An unsorted state is serialized from a sorted copy, so the state is not mutated behind `const`.
        if (!isSorted())
        {
            AggregateFunctionTimeseriesSamples sorted_copy = *this;
            sorted_copy.sort();
            sorted_copy.serialize(buf);
            return;
        }

        const size_t sample_count = sorted_chunks.num_samples + growing_chunk.samples.size();
        writeBinaryLittleEndian(sample_count, buf);

        auto write_samples = [&buf](const Chunk & samples)
        {
            for (const auto & [timestamp, value] : samples)
            {
                writeBinaryLittleEndian(timestamp, buf);
                writeBinaryLittleEndian(value, buf);
            }
        };

        for (const auto & chunk : sorted_chunks.chunks)
            write_samples(*chunk);
        write_samples(growing_chunk.samples);
    }

    void deserialize(ReadBuffer & buf)
    {
        /// Deserialize replaces any previous contents.
        sorted_chunks.chunks.clear();
        sorted_chunks.num_samples = 0;
        sorted_chunks.are_ordered = true;
        sorted_chunks.num_samples_after_merge = 0;
        growing_chunk.samples.clear();
        growing_chunk.is_sorted = true;

        size_t sample_count = 0;
        readBinaryLittleEndian(sample_count, buf);

        /// The sample count is read from the state and cannot be trusted. The samples are read chunk by chunk, so a corrupted count
        /// fails with an end-of-buffer error instead of allocating memory for the claimed number of samples.
        while (sample_count != 0)
        {
            const size_t chunk_size = std::min(sample_count, MAX_SORTED_CHUNK_SIZE);
            Chunk chunk;
            chunk.reserve_exact(chunk_size);
            bool is_chunk_sorted = true;
            for (size_t i = 0; i != chunk_size; ++i)
            {
                TimestampType timestamp;
                readBinaryLittleEndian(timestamp, buf);
                ValueType value;
                readBinaryLittleEndian(value, buf);
                if (!chunk.empty() && timestamp <= chunk.back().first)
                    is_chunk_sorted = false;
                chunk.emplace_back(timestamp, value);
            }
            /// No order is assumed on the wire. Samples which are out of order are sorted only inside their chunk here,
            /// and the chunks are sorted when the state is read.
            if (!is_chunk_sorted)
                sortAndDeduplicate(chunk);
            addSortedChunk(std::make_shared<const Chunk>(std::move(chunk)));
            sample_count -= chunk_size;
        }

        /// A state is serialized sorted, so the samples read from it count as merged.
        sorted_chunks.num_samples_after_merge = sorted_chunks.num_samples;
    }

    /// Sorts the samples and returns all of them as a sequence of chunks: the samples read chunk by chunk have ascending timestamps
    /// with duplicates collapsed. The chunks are valid until the next change of the state.
    std::span<const ChunkPtr> getSortedChunks()
    {
        sort();
        return std::span<const ChunkPtr>(sorted_chunks.chunks.data(), sorted_chunks.chunks.size());
    }

    /// A sorted state has no duplicate timestamps, even across chunk boundaries.
    [[nodiscard]] std::optional<size_t> sizeIfSorted() const
    {
        if (!isSorted())
            return std::nullopt;
        return sorted_chunks.num_samples + growing_chunk.samples.size();
    }

    /// Sorts the samples and returns all of them as one bucket.
    Bucket getSortedSamples()
    {
        const auto chunks = getSortedChunks();
        Bucket bucket;
        if (!chunks.empty())
        {
            bucket.first_chunk_samples = std::span<const Sample>(chunks.front()->data(), chunks.front()->size());
            bucket.next_chunks = chunks.subspan(1);
            bucket.end_in_last_chunk = chunks.back()->size();
        }
        return bucket;
    }

private:
    /// The most samples in a sorted chunk made straight from samples which come in order: from a run of new samples
    /// with ascending timestamps, and from a serialized state. A few big chunks are much cheaper to allocate than many small ones.
    /// A merge of overlapping chunks can make bigger chunks, of less than `2 * MIN_SAMPLES_FOR_CHUNKED_MERGE` samples.
    static constexpr size_t MAX_SORTED_CHUNK_SIZE = 4096;

    /// New samples which can't continue the growing chunk make a sorted chunk if there are at least this many of them,
    /// and a sorted growing chunk of at least this size becomes a sorted chunk instead of becoming unsorted.
    /// Smaller chunks appear only when the state is read, merged or deserialized, or when overlapping chunks are merged.
    static constexpr size_t MIN_SORTED_CHUNK_SIZE = 32;

    /// The most samples in the growing chunk. When it reaches this size, it becomes a sorted chunk;
    /// an unsorted growing chunk is sorted and deduplicated first.
    static constexpr size_t MAX_GROWING_CHUNK_SIZE = 256;

    /// After an unsorted growing chunk is sorted and deduplicated, it becomes a new sorted chunk if at least this many samples are left,
    /// otherwise it continues growing. It is bigger than `MIN_SORTED_CHUNK_SIZE`: when the same timestamps come again and again,
    /// the samples collapse in the growing chunk and don't pile up in small chunks.
    static constexpr size_t MIN_DEDUPLICATED_CHUNK_SIZE_TO_FLUSH = MAX_GROWING_CHUNK_SIZE / 2;

    /// The growing chunk of a state without sorted chunks starts with memory for this many samples and grows by doubling,
    /// because many states get only a few samples.
    static constexpr size_t INITIAL_GROWING_CHUNK_CAPACITY = 4;

    /// The array of sorted chunks with a smaller capacity grows without merging overlapping chunks first.
    static constexpr size_t MIN_CAPACITY_TO_MERGE_CHUNKS_BEFORE_GROWTH = 8;

    /// Overlapping chunks are first merged into single chunks in batches of at least this many samples, then the batches are
    /// merged into a list of chunks, which needs no array for all the samples. Overlapping chunks with fewer samples in total
    /// become one chunk, because one array is faster than a list for few samples.
    static constexpr size_t MIN_SAMPLES_FOR_CHUNKED_MERGE = 16 * MAX_SORTED_CHUNK_SIZE;

    /// The doubling must end exactly at the most samples the growing chunk can have, so a full growing chunk has no spare capacity.
    static_assert(std::has_single_bit(INITIAL_GROWING_CHUNK_CAPACITY) && std::has_single_bit(MAX_GROWING_CHUNK_SIZE)
        && std::has_single_bit(MAX_SORTED_CHUNK_SIZE));
    static_assert(INITIAL_GROWING_CHUNK_CAPACITY <= MAX_GROWING_CHUNK_SIZE && MAX_GROWING_CHUNK_SIZE <= MAX_SORTED_CHUNK_SIZE);

    /// The chunk new samples are added to. It has less than `MAX_GROWING_CHUNK_SIZE` samples between the calls.
    /// Its capacity never exceeds the most samples it can have, so a full growing chunk becomes a sorted chunk without copying its samples.
    struct GrowingChunk
    {
        Chunk samples;
        /// Whether the samples have strictly ascending timestamps. An empty growing chunk is sorted.
        bool is_sorted = true;
    };

    /// The sorted chunks: each of them has samples with strictly ascending timestamps.
    struct SortedChunks
    {
        ChunkList chunks;
        /// The number of samples in all the chunks.
        size_t num_samples = 0;
        /// Whether each chunk begins after the end of the previous chunk. Otherwise the chunks can go in any order and overlap.
        bool are_ordered = true;
        /// How many samples the chunks had right after overlapping chunks were merged last time, or after the state was deserialized.
        size_t num_samples_after_merge = 0;
    };

    /// New samples passed as an array of timestamps and an array of values.
    struct SamplesInTwoArrays
    {
        const TimestampType * timestamps;
        const ValueType * values;

        [[nodiscard]] TimestampType timestamp(size_t i) const { return timestamps[i]; }
        [[nodiscard]] ValueType value(size_t i) const { return values[i]; }
    };

    /// New samples passed as one array.
    struct SamplesInOneArray
    {
        const Sample * samples;

        [[nodiscard]] TimestampType timestamp(size_t i) const { return samples[i].first; }
        [[nodiscard]] ValueType value(size_t i) const { return samples[i].second; }
    };

    /// A lambda and not a function, so the comparison is inlined into the algorithms it is passed to.
    static constexpr auto lessByTimestamp = [](const Sample & lhs, const Sample & rhs) { return lhs.first < rhs.first; };

    /// `PODArray` can't be copied by assignment, so the samples of the growing chunk are copied here.
    void copyFrom(const AggregateFunctionTimeseriesSamples & other)
    {
        sorted_chunks = other.sorted_chunks;

        /// The growing chunk gets the same capacity, so it keeps growing exactly to the most samples it can have.
        growing_chunk.samples.reserve_exact(other.growing_chunk.samples.capacity());
        growing_chunk.samples.assign(other.growing_chunk.samples);
        growing_chunk.is_sorted = other.growing_chunk.is_sorted;
    }

    /// Allocates the memory of the growing chunk while it is empty.
    /// A state which already has sorted chunks is likely to get many samples again, so the growing chunk gets the memory
    /// for `MAX_GROWING_CHUNK_SIZE` samples at once. Otherwise it starts small and grows by doubling.
    void allocateGrowingChunk()
    {
        growing_chunk.samples.reserve_exact(sorted_chunks.chunks.empty() ? INITIAL_GROWING_CHUNK_CAPACITY : MAX_GROWING_CHUNK_SIZE);
    }

    /// The first sample, an out-of-order or duplicate one, or one which needs more memory or fills the growing chunk.
    NO_INLINE void addSlow(TimestampType timestamp, ValueType value)
    {
        auto & samples = growing_chunk.samples;
        if (samples.empty())
        {
            allocateGrowingChunk();
        }
        /// Out-of-order and duplicate timestamps are rare (measured ~1 per 1.5 billion adds on production-shaped multithreaded reads), hence `[[unlikely]]`.
        else if (timestamp <= samples.back().first) [[unlikely]]
        {
            auto & last = samples.back();
            if (timestamp == last.first)
            {
                last.second = TimeSeriesDuplicateTimestampRule::floatSampleWinner(last.second, value);
                return;
            }
            if (growing_chunk.is_sorted)
            {
                if (samples.size() >= MIN_SORTED_CHUNK_SIZE)
                {
                    flushGrowingChunk();
                    allocateGrowingChunk();
                }
                else
                {
                    growing_chunk.is_sorted = false;
                }
            }
        }
        chassert(samples.capacity() != 0);
        samples.emplace_back(timestamp, value);
        if (samples.size() >= MAX_GROWING_CHUNK_SIZE)
            onGrowingChunkFull();
    }

    /// Adds new samples in any order: they are split into runs with ascending timestamps.
    template <typename NewSamples>
    ALWAYS_INLINE void addSamples(const NewSamples & new_samples, size_t count)
    {
        for (size_t run_begin = 0; run_begin != count;)
        {
            size_t run_end = run_begin + 1;
            while (run_end != count && new_samples.timestamp(run_end - 1) < new_samples.timestamp(run_end))
                ++run_end;
            /// The samples which follow a run in the same call can't continue it.
            addSortedRun(new_samples, run_begin, run_end, /* can_be_continued = */ run_end == count);
            run_begin = run_end;
        }
    }

    /// Adds the new samples `[begin, end)`, which have strictly ascending timestamps.
    /// `can_be_continued` is false if it's known that the next samples will have timestamps not greater than the last one of these.
    template <typename NewSamples>
    void addSortedRun(const NewSamples & new_samples, size_t begin, size_t end, bool can_be_continued)
    {
        auto & samples = growing_chunk.samples;
        while (begin != end)
        {
            /// Whether the new samples can be appended to the growing chunk and it stays sorted.
            bool continues_growing_chunk = true;
            if (!samples.empty())
            {
                auto & last = samples.back();
                const TimestampType first_timestamp = new_samples.timestamp(begin);
                if (first_timestamp == last.first)
                {
                    last.second = TimeSeriesDuplicateTimestampRule::floatSampleWinner(last.second, new_samples.value(begin));
                    ++begin;
                    continue;
                }
                continues_growing_chunk = growing_chunk.is_sorted && (last.first < first_timestamp);
                if (!continues_growing_chunk && growing_chunk.is_sorted && samples.size() >= MIN_SORTED_CHUNK_SIZE)
                {
                    flushGrowingChunk();
                    continues_growing_chunk = true;
                }
            }

            const size_t count = end - begin;
            size_t num_added = 0;
            if (count >= MIN_SORTED_CHUNK_SIZE && (!continues_growing_chunk || (!can_be_continued && samples.empty())))
            {
                /// Either the order of these samples would be lost in the growing chunk, or nothing will continue them there,
                /// so they make a sorted chunk at once.
                num_added = std::min(count, MAX_SORTED_CHUNK_SIZE);
                addSortedChunk(makeChunk(new_samples, begin, begin + num_added));
            }
            else if (count >= MAX_GROWING_CHUNK_SIZE && samples.empty())
            {
                /// These samples would fill the growing chunk completely, so they make a sorted chunk without being copied to it first.
                num_added = std::min(count, MAX_SORTED_CHUNK_SIZE);
                addSortedChunk(makeChunk(new_samples, begin, begin + num_added));
            }
            else
            {
                if (samples.empty())
                    allocateGrowingChunk();
                if (!continues_growing_chunk)
                    growing_chunk.is_sorted = false;
                num_added = std::min(count, MAX_GROWING_CHUNK_SIZE - samples.size());
                /// The capacity is rounded up to a power of two here, as when the chunk grows by doubling.
                samples.reserve(samples.size() + num_added);
                for (size_t i = begin; i != begin + num_added; ++i)
                    samples.emplace_back(new_samples.timestamp(i), new_samples.value(i));
                if (samples.size() >= MAX_GROWING_CHUNK_SIZE)
                    onGrowingChunkFull();
            }
            begin += num_added;
        }
    }

    template <typename NewSamples>
    static ChunkPtr makeChunk(const NewSamples & new_samples, size_t begin, size_t end)
    {
        Chunk chunk;
        chunk.resize_exact(end - begin);
        for (size_t i = begin; i != end; ++i)
            chunk[i - begin] = Sample{new_samples.timestamp(i), new_samples.value(i)};
        return std::make_shared<const Chunk>(std::move(chunk));
    }

    /// Sorts samples by timestamp and collapses the samples with equal timestamps into one sample with
    /// `TimeSeriesDuplicateTimestampRule::floatSampleWinner`.
    static void sortAndDeduplicate(Chunk & samples)
    {
        if (samples.empty())
            return;
        ::sort(samples.begin(), samples.end(), lessByTimestamp);
        size_t last_unique = 0;
        for (size_t i = 1; i < samples.size(); ++i)
        {
            if (samples[i].first == samples[last_unique].first)
                samples[last_unique].second = TimeSeriesDuplicateTimestampRule::floatSampleWinner(samples[last_unique].second, samples[i].second);
            else
                samples[++last_unique] = samples[i];
        }
        samples.resize_assume_reserved(last_unique + 1);
    }

    void sortGrowingChunk()
    {
        if (growing_chunk.is_sorted)
            return;
        sortAndDeduplicate(growing_chunk.samples);
        growing_chunk.is_sorted = true;
    }

    /// Makes a new sorted chunk of the samples of the growing chunk, which must be sorted. The growing chunk becomes empty.
    void flushGrowingChunk()
    {
        auto & samples = growing_chunk.samples;
        chassert(growing_chunk.is_sorted && !samples.empty());
        if (samples.size() == samples.capacity())
        {
            /// A growing chunk without spare capacity becomes a sorted chunk as it is, and the next samples go to newly allocated memory.
            addSortedChunk(std::make_shared<const Chunk>(std::move(samples)));
        }
        else
        {
            /// The samples are copied to a chunk without spare capacity, and the growing chunk keeps its memory.
            addSortedChunk(std::make_shared<const Chunk>(samples.begin(), samples.end()));
            samples.clear();
        }
    }

    /// Called when the growing chunk has the most samples it can have.
    void onGrowingChunkFull()
    {
        if (!growing_chunk.is_sorted)
        {
            sortGrowingChunk();
            /// Many samples with equal timestamps collapse to a few, then the chunk continues growing.
            if (growing_chunk.samples.size() < MIN_DEDUPLICATED_CHUNK_SIZE_TO_FLUSH)
                return;
        }
        flushGrowingChunk();
    }

    void addSortedChunk(ChunkPtr chunk)
    {
        if (sorted_chunks.chunks.size() == sorted_chunks.chunks.capacity())
            mergeChunksBeforeGrowth();
        chassert(!chunk->empty());
        if (!sorted_chunks.chunks.empty() && chunk->front().first <= sorted_chunks.chunks.back()->back().first)
            sorted_chunks.are_ordered = false;
        const size_t chunk_size = chunk->size();
        sorted_chunks.chunks.push_back(std::move(chunk));
        sorted_chunks.num_samples += chunk_size;
    }

    /// The same timestamps coming again and again (from many series, for example) can make the sorted chunks much longer in total
    /// than the number of distinct timestamps. So before the array of sorted chunks would be reallocated, overlapping chunks are merged
    /// if the number of samples has doubled since the last merge. Merging collapses the samples with equal timestamps.
    void mergeChunksBeforeGrowth()
    {
        auto & chunks = sorted_chunks.chunks;
        if (sorted_chunks.are_ordered)
            return;
        /// A small array is cheaper to grow than to merge chunks at every growth.
        if (chunks.capacity() < MIN_CAPACITY_TO_MERGE_CHUNKS_BEFORE_GROWTH)
            return;

        if (sorted_chunks.num_samples < 2 * sorted_chunks.num_samples_after_merge)
            return;

        mergeOverlappingChunks();
        if (chunks.size() > chunks.capacity() / 2)
        {
            /// Merging has freed little room, so the array grows now.
            chunks.reserve(2 * chunks.capacity());
        }
        else
        {
            /// The array has only as much room as the chunks left, so the number of samples is checked again
            /// when the number of chunks doubles.
            chunks.shrink_to_fit();
        }
    }

    /// Returns the first position in the sorted samples `[begin, end)` with a timestamp not less than `timestamp`.
    /// The position is searched with steps growing exponentially from `begin`, so the search is fast if the position is close to `begin`.
    static const Sample * gallopingLowerBound(const Sample * begin, const Sample * end, TimestampType timestamp)
    {
        const size_t size = end - begin;
        /// The samples before `offset` are less than `timestamp`.
        size_t offset = 0;
        size_t step = 1;
        while (offset + step <= size && begin[offset + step - 1].first < timestamp)
        {
            offset += step;
            step *= 2;
        }
        /// The sample at `offset + step - 1`, if any, is not less than `timestamp`.
        const Sample * search_end = begin + std::min(offset + step - 1, size);
        return std::lower_bound(begin + offset, search_end, timestamp,
            [](const Sample & sample, TimestampType searched_timestamp) { return sample.first < searched_timestamp; });
    }

    /// A small add can merge all previously buffered runs. Charge duplicates and
    /// bulk copies to the same interval, including the tail of an unpaired run.
    struct MergeProgress
    {
        size_t remaining = MAX_SORTED_CHUNK_SIZE;

        void advance()
        {
            if constexpr (check_merge_cancelled != nullptr)
            {
                if (--remaining == 0)
                {
                    check_merge_cancelled();
                    remaining = MAX_SORTED_CHUNK_SIZE;
                }
            }
        }

        Sample * copy(const Sample * begin, const Sample * end, Sample * out)
        {
            if constexpr (check_merge_cancelled != nullptr)
            {
                while (static_cast<size_t>(end - begin) >= remaining)
                {
                    out = std::copy_n(begin, remaining, out);
                    begin += remaining;
                    check_merge_cancelled();
                    remaining = MAX_SORTED_CHUNK_SIZE;
                }
                remaining -= static_cast<size_t>(end - begin);
            }
            return std::copy(begin, end, out);
        }
    };

    /// Merges two runs of sorted samples to `out`, collapsing the samples with equal timestamps. Returns the end of the merged samples.
    /// It's a galloping merge: the samples of one run going before the next sample of the other run are found and copied together.
    static Sample * mergeSortedRuns(
        const Sample * left, const Sample * left_end, const Sample * right, const Sample * right_end, Sample * out, MergeProgress & progress)
    {
        while (left != left_end && right != right_end)
        {
            const Sample * left_run_end = gallopingLowerBound(left, left_end, right->first);
            out = progress.copy(left, left_run_end, out);
            left = left_run_end;
            if (left == left_end)
                break;

            if (left->first == right->first)
            {
                *out++ = Sample{left->first, TimeSeriesDuplicateTimestampRule::floatSampleWinner(left->second, right->second)};
                progress.advance();
                ++left;
                ++right;
                continue;
            }

            const Sample * right_run_end = gallopingLowerBound(right, right_end, left->first);
            out = progress.copy(right, right_run_end, out);
            right = right_run_end;
        }
        out = progress.copy(left, left_end, out);
        return progress.copy(right, right_end, out);
    }

    /// Merges two or more sorted chunks into one sorted chunk.
    static ChunkPtr mergeChunks(const ChunkPtr * chunks, size_t num_chunks, MergeProgress & progress)
    {
        chassert(num_chunks >= 2);

        /// Sorted runs to merge: at first the chunks, then the results of merging them.
        using Run = std::pair<const Sample *, const Sample *>;
        VectorWithMemoryTracking<Run> runs;
        runs.reserve(num_chunks);
        size_t sample_count = 0;
        for (size_t i = 0; i != num_chunks; ++i)
        {
            const Chunk & chunk = *chunks[i];
            runs.emplace_back(chunk.data(), chunk.data() + chunk.size());
            sample_count += chunk.size();
            progress.advance();
        }

        /// Adjacent runs are merged pairwise until one run is left. Each pass reads the runs written by the previous pass,
        /// so the passes write to two buffers in turn.
        Chunk buffers[2];
        size_t num_passes = 0;
        while (runs.size() > 1)
        {
            Chunk & buffer = buffers[num_passes % 2];
            buffer.resize_exact(sample_count);
            Sample * out = buffer.data();
            size_t num_runs_after_pass = 0;
            for (size_t i = 0; i < runs.size(); i += 2)
            {
                Sample * merged_begin = out;
                if (i + 1 < runs.size())
                    out = mergeSortedRuns(runs[i].first, runs[i].second, runs[i + 1].first, runs[i + 1].second, out, progress);
                else
                    out = progress.copy(runs[i].first, runs[i].second, out);
                runs[num_runs_after_pass++] = Run{merged_begin, out};
            }
            runs.resize(num_runs_after_pass);
            /// The next pass writes no more samples than this pass has written.
            sample_count = out - buffer.data();
            ++num_passes;
        }

        Chunk & merged = buffers[(num_passes - 1) % 2];
        merged.resize_assume_reserved(sample_count);
        merged.shrink_to_fit();
        return std::make_shared<const Chunk>(std::move(merged));
    }

    /// The class collects sorted samples into a list of chunks. Samples which are copied make chunks of at most
    /// `MAX_SORTED_CHUNK_SIZE` samples, and a chunk which is added whole keeps its size.
    class ChunkListWriter
    {
    public:
        explicit ChunkListWriter(MergeProgress & progress_) : progress(progress_) {}

        void append(Sample sample)
        {
            reserveCurrentChunk();
            current_chunk.data()[current_chunk.size()] = sample;
            current_chunk.resize_assume_reserved(current_chunk.size() + 1);
            progress.advance();
            flushFullChunk();
        }

        void append(std::span<const Sample> samples)
        {
            while (!samples.empty())
            {
                reserveCurrentChunk();
                const size_t count = std::min(samples.size(), MAX_SORTED_CHUNK_SIZE - current_chunk.size());
                progress.copy(samples.data(), samples.data() + count, current_chunk.data() + current_chunk.size());
                current_chunk.resize_assume_reserved(current_chunk.size() + count);
                samples = samples.subspan(count);
                flushFullChunk();
            }
        }

        /// Whether a whole chunk can be added without copying it. The samples collected so far become a chunk then,
        /// so they must not be too few.
        [[nodiscard]] bool canAppendChunk() const { return current_chunk.empty() || current_chunk.size() >= MIN_SORTED_CHUNK_SIZE; }

        /// Adds a whole chunk without copying it. The samples collected so far become a chunk first.
        void appendChunk(ChunkPtr chunk)
        {
            chassert(canAppendChunk());
            flush();
            chunks.push_back(std::move(chunk));
            progress.advance();
        }

        /// Makes a chunk of the samples collected so far, however few they are.
        void flush()
        {
            if (current_chunk.empty())
                return;
            if (current_chunk.size() != current_chunk.capacity())
                current_chunk.shrink_to_fit();
            chunks.push_back(std::make_shared<const Chunk>(std::move(current_chunk)));
            current_chunk = Chunk();
        }

        /// Returns the list of all the samples added. The writer is empty after that.
        ChunkList finish()
        {
            flush();
            return std::exchange(chunks, {});
        }

    private:
        void reserveCurrentChunk()
        {
            chassert(current_chunk.size() <= MAX_SORTED_CHUNK_SIZE);
            if (current_chunk.capacity() == 0)
                current_chunk.reserve_exact(MAX_SORTED_CHUNK_SIZE);
        }

        void flushFullChunk()
        {
            if (current_chunk.size() == MAX_SORTED_CHUNK_SIZE)
                flush();
        }

        MergeProgress & progress;
        ChunkList chunks;

        /// The copied samples which are not in a chunk of the list yet.
        Chunk current_chunk;
    };

    /// The class reads the samples of a list of sorted chunks, where each chunk begins after the end of the previous one.
    /// A chunk is released as soon as it has been read, so the memory of the list shrinks while it is read.
    class ChunkListReader
    {
    public:
        explicit ChunkListReader(ChunkList chunks_) : chunks(std::move(chunks_)) { openChunk(); }

        /// Whether all the chunks have been read. The other methods, except `remainingSamples`, need a reader which is not finished.
        [[nodiscard]] bool isFinished() const { return chunk_index == chunks.size(); }

        /// The samples of the current chunk which have not been read yet. It is empty only if the reader is finished.
        [[nodiscard]] std::span<const Sample> remainingSamples() const { return unread_samples; }

        /// Whether no sample of the current chunk has been read.
        [[nodiscard]] bool isAtChunkBegin() const
        {
            chassert(!isFinished());
            return unread_samples.size() == chunks[chunk_index]->size();
        }

        /// Marks the first `count` unread samples as read. When the current chunk ends, the reader goes to the next one.
        void skip(size_t count)
        {
            chassert(!isFinished());
            unread_samples = unread_samples.subspan(count);
            if (unread_samples.empty())
            {
                /// The memory of the chunk is freed here unless another state shares the chunk.
                chunks[chunk_index].reset();
                ++chunk_index;
                openChunk();
            }
        }

        /// Returns the current chunk, which must be unread, and goes to the next one.
        ChunkPtr takeChunk()
        {
            chassert(isAtChunkBegin());
            ChunkPtr chunk = std::move(chunks[chunk_index]);
            ++chunk_index;
            openChunk();
            return chunk;
        }

    private:
        void openChunk()
        {
            if (chunk_index < chunks.size())
                unread_samples = std::span<const Sample>(chunks[chunk_index]->data(), chunks[chunk_index]->size());
            else
                unread_samples = {};
        }

        ChunkList chunks;

        /// The chunk which is being read. The chunks before it have been read and released.
        size_t chunk_index = 0;

        std::span<const Sample> unread_samples;
    };

    /// Moves the unread samples of the current chunk of the reader which go before the end timestamp to the writer.
    static void moveSamplesBefore(ChunkListReader & reader, TimestampType end_timestamp, ChunkListWriter & writer)
    {
        chassert(!reader.isFinished());
        const std::span<const Sample> remaining = reader.remainingSamples();
        if (reader.isAtChunkBegin() && remaining.back().first < end_timestamp && writer.canAppendChunk())
        {
            writer.appendChunk(reader.takeChunk());
            return;
        }

        const Sample * samples_begin = remaining.data();
        const Sample * samples_end = gallopingLowerBound(samples_begin, samples_begin + remaining.size(), end_timestamp);
        const size_t count = samples_end - samples_begin;
        writer.append(remaining.first(count));
        reader.skip(count);
    }

    /// Merges two lists of sorted chunks into one, collapsing the samples with equal timestamps.
    /// In each of the two lists, and in the returned one, each chunk begins after the end of the previous one,
    /// so chunks in `left_chunks` never overlap, and chunks in `right_chunks` never overlap,
    /// but chunks in `left_chunks` and `right_chunks` can overlap.
    /// The chunks of the two lists are released while they are read.
    ///
    /// Example, drawn with small chunks, as if `MIN_SORTED_CHUNK_SIZE` were 4 and `MAX_SORTED_CHUNK_SIZE` were 8:
    ///     left:   [1 2 3]         [7 8 9]                     [20 21 22]
    ///     right:          [4 5 6]     [9 10 11 12 25 26]                 [30 31]
    ///
    ///     result: [1 2 3]  [4 5 6]  [7 8 9 10 11 12]  [20 21 22]  [25 26]  [30 31]
    ///              moved    moved    copied            moved       copied   moved
    ///
    /// A chunk which lies between two consecutive samples of the other list is moved to the result as it is, without copying.
    /// Where the lists interleave, the samples are copied: `7 8` of the left list go before `9` of the right list,
    /// the two samples `9` become one, and `10 11 12` go before `20`. When one list ends, the rest of the current chunk
    /// of the other list is copied (`25 26`), and its following chunks are moved.
    /// The copied samples make new chunks of at most `MAX_SORTED_CHUNK_SIZE` samples. A chunk is moved only if the copied
    /// samples waiting before it are none or at least `MIN_SORTED_CHUNK_SIZE`, otherwise it is copied too: `[20 21 22]`
    /// is moved because six copied samples wait before it, and with the real minimum of 32 it would be copied.
    static ChunkList mergeOrderedChunkLists(ChunkList left_chunks, ChunkList right_chunks, MergeProgress & progress)
    {
        ChunkListReader left{std::move(left_chunks)};
        ChunkListReader right{std::move(right_chunks)};
        ChunkListWriter writer(progress);
        while (!left.isFinished() && !right.isFinished())
        {
            const Sample & left_sample = left.remainingSamples().front();
            const Sample & right_sample = right.remainingSamples().front();
            if (left_sample.first < right_sample.first)
            {
                moveSamplesBefore(left, right_sample.first, writer);
            }
            else if (right_sample.first < left_sample.first)
            {
                moveSamplesBefore(right, left_sample.first, writer);
            }
            else
            {
                writer.append(Sample{left_sample.first, TimeSeriesDuplicateTimestampRule::floatSampleWinner(left_sample.second, right_sample.second)});
                left.skip(1);
                right.skip(1);
            }
        }

        /// The rest of the list which is left: the rest of its current chunk is copied, the following chunks are kept as they are.
        auto drain = [&writer](ChunkListReader & reader)
        {
            if (reader.isFinished())
                return;
            if (!reader.isAtChunkBegin())
            {
                writer.append(reader.remainingSamples());
                reader.skip(reader.remainingSamples().size());
            }
            writer.flush();
            while (!reader.isFinished())
                writer.appendChunk(reader.takeChunk());
        };
        drain(left);
        drain(right);
        return writer.finish();
    }

    /// Merges two or more overlapping chunks into a list of chunks which don't overlap, and releases the given chunks.
    static ChunkList mergeOverlappingGroup(std::span<ChunkPtr> group, MergeProgress & progress)
    {
        /// The group is split into batches of consecutive chunks, and each batch is merged into one chunk.
        /// A batch is closed when it has `MIN_SAMPLES_FOR_CHUNKED_MERGE` samples, and a chunk which has as many by itself
        /// is a batch alone, so a merged chunk has less than twice as many samples.
        /// A group with fewer than `MIN_SAMPLES_FOR_CHUNKED_MERGE` samples is one batch, so it becomes one chunk.
        VectorWithMemoryTracking<ChunkList> lists;
        for (size_t batch_begin = 0; batch_begin != group.size();)
        {
            progress.advance();
            size_t batch_end = batch_begin + 1;
            size_t batch_samples = group[batch_begin]->size();
            while (batch_end != group.size() && batch_samples < MIN_SAMPLES_FOR_CHUNKED_MERGE
                && group[batch_end]->size() < MIN_SAMPLES_FOR_CHUNKED_MERGE)
            {
                batch_samples += group[batch_end++]->size();
                progress.advance();
            }

            ChunkList list;
            if (batch_end - batch_begin > 1)
            {
                list.push_back(mergeChunks(group.data() + batch_begin, batch_end - batch_begin, progress));
                for (size_t i = batch_begin; i != batch_end; ++i)
                {
                    group[i].reset();
                    progress.advance();
                }
            }
            else
            {
                list.push_back(std::move(group[batch_begin]));
            }
            lists.push_back(std::move(list));
            batch_begin = batch_end;
        }

        /// Each merged batch is a list of one chunk. Adjacent lists are merged pairwise until one list is left.
        while (lists.size() > 1)
        {
            size_t num_lists_after_pass = 0;
            for (size_t i = 0; i < lists.size(); i += 2)
            {
                if (i + 1 < lists.size())
                {
                    ChunkList merged = mergeOrderedChunkLists(std::move(lists[i]), std::move(lists[i + 1]), progress);
                    lists[num_lists_after_pass++] = std::move(merged);
                }
                else
                {
                    /// The list without a pair is the last of at least three, so it never moves to itself.
                    lists[num_lists_after_pass++] = std::move(lists[i]);
                }
            }
            lists.resize(num_lists_after_pass);
        }
        return std::move(lists.front());
    }

    /// Puts the sorted chunks in ascending order and replaces each sequence of overlapping chunks with merged chunks
    /// which don't overlap. A chunk which doesn't overlap with other chunks is kept as it is.
    void mergeOverlappingChunks()
    {
        /// Multiple small merges can happen within a single call to `addMany`.
        if constexpr (check_merge_cancelled != nullptr)
            check_merge_cancelled();
        MergeProgress progress;

        /// Merging releases the chunks it has read, so the chunks are taken out of the state first. If merging throws,
        /// the state is left without its sorted samples, and never with an empty pointer. The lost samples are not needed,
        /// because the exception fails the query.
        ChunkList chunks = std::exchange(sorted_chunks.chunks, {});
        sorted_chunks.num_samples = 0;
        sorted_chunks.num_samples_after_merge = 0;
        sorted_chunks.are_ordered = true;

        ::sort(chunks.begin(), chunks.end(), [](const ChunkPtr & lhs, const ChunkPtr & rhs) { return lhs->front().first < rhs->front().first; });

        ChunkList result;
        result.reserve(chunks.size());
        for (size_t group_begin = 0; group_begin != chunks.size();)
        {
            progress.advance();
            /// The chunks `[group_begin, group_end)` overlap: each of them begins not after the end of the previous ones.
            size_t group_end = group_begin + 1;
            TimestampType group_last_timestamp = chunks[group_begin]->back().first;
            while (group_end != chunks.size() && chunks[group_end]->front().first <= group_last_timestamp)
            {
                group_last_timestamp = std::max(group_last_timestamp, chunks[group_end]->back().first);
                ++group_end;
                progress.advance();
            }

            if (group_end - group_begin == 1)
            {
                result.push_back(std::move(chunks[group_begin]));
            }
            else
            {
                auto group = std::span<ChunkPtr>(chunks).subspan(group_begin, group_end - group_begin);
                for (auto & chunk : mergeOverlappingGroup(group, progress))
                {
                    result.push_back(std::move(chunk));
                    progress.advance();
                }
            }
            group_begin = group_end;
        }

        size_t num_samples = 0;
        for (const auto & chunk : result)
        {
            num_samples += chunk->size();
            progress.advance();
        }

        sorted_chunks.chunks = std::move(result);
        sorted_chunks.num_samples = num_samples;
        sorted_chunks.num_samples_after_merge = num_samples;
    }

    /// Makes the state sorted: the growing chunk is sorted and becomes a sorted chunk, then the sorted chunks are put in order
    /// and the overlapping ones are merged.
    void sort()
    {
        if (!growing_chunk.samples.empty())
        {
            sortGrowingChunk();
            flushGrowingChunk();
        }

        if (!sorted_chunks.are_ordered)
            mergeOverlappingChunks();
    }

    /// Whether the samples read chunk by chunk, the growing chunk last, have strictly ascending timestamps.
    [[nodiscard]] bool isSorted() const
    {
        if (!sorted_chunks.are_ordered)
            return false;
        const auto & samples = growing_chunk.samples;
        if (samples.empty())
            return true;
        return growing_chunk.is_sorted && (sorted_chunks.chunks.empty() || sorted_chunks.chunks.back()->back().first < samples.front().first);
    }

    [[nodiscard]] bool empty() const { return sorted_chunks.chunks.empty() && growing_chunk.samples.empty(); }

    SortedChunks sorted_chunks;
    GrowingChunk growing_chunk;
};

}
