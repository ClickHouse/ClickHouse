#pragma once

#include <base/defines.h>
#include <base/getL2CacheSize.h>
#include <base/getPageSize.h>
#include <base/types.h>
#include <base/unaligned.h>
#include <Common/Allocator.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/PODArray.h>
#include <Common/PartitionedRecordBuffer.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <bit>
#include <memory>
#include <mutex>
#include <span>
#include <string_view>


namespace DB
{

/// A filter of the tags of the keys of a set, kept next to the table of their fingerprints (see
/// `FilteredKeys`): the tags of the long strings among keys of strings, or of every row that carries one. It
/// has `bits_per_cell` bits per cell of the table, and the tag of every key sets one of them. A probe whose
/// bit is not set is of no key, so it needs no fingerprint (see `test`). When no key has a tag, the filter
/// takes no memory.
///
/// The filter of a table that several threads fill is filled in two steps, so that each thread writes one
/// segment of the filter, in its cache:
/// - the thread that fills a bucket of the table notes the tags of its new keys by segment (`note`, then
///   `keep`), at the same time as the threads of other buckets;
/// - once every bucket is filled, threads set the bits of one segment at a time (`fillSegment`), at the same
///   time for different segments; then `finishFill` runs once.
/// One thread fills a filter from a list of tags at once (`createFilled`). After that, `test` may run on any
/// number of threads.
class TagFilter
{
public:
    /// The bits of the filter for each cell of the table.
    static constexpr size_t bits_per_cell = 8;

    /// The notes of the tags of the new keys of one bucket by segment, created with the first tag of the
    /// bucket, so that keys without tags cost nothing. The thread that fills the bucket owns them.
    using BucketTags = std::unique_ptr<PartitionedRecordBuffer>;

    /// Returns the bytes of the filter of a table of `num_cells` cells: a power of two, at least a page.
    static size_t bytesFor(size_t num_cells)
    {
        const size_t bytes = std::bit_ceil(num_cells * bits_per_cell / 8);
        return std::clamp<size_t>(bytes, std::bit_ceil<size_t>(getPageSize()), max_bytes);
    }

    /// Returns the bytes that the build of the filter of a table of `num_cells` cells takes for `num_keys` keys
    /// with tags: the filter, and the notes of their tags between the fill of the buckets and the fill of the
    /// filter (see `note`).
    static size_t estimateBuildBytes(size_t num_cells, size_t num_keys) { return bytesFor(num_cells) + num_keys * sizeof(UInt32); }

    /// A segment is a quarter of the second-level cache, so that the thread that fills it keeps it in its
    /// cache next to the tags that it reads.
    explicit TagFilter(size_t num_cells)
        : filter_bytes(bytesFor(num_cells))
        , mask(filter_bytes * 8 - 1)
        , num_segments(std::bit_ceil(std::clamp<size_t>(filter_bytes / (getL2CacheSize() / 4), 1, max_segments)))
        , segment_shift(std::countr_zero(filter_bytes * 8) - std::countr_zero(num_segments))
    {
    }

    /// Returns the filter of `tags`, the tags of the keys of a table of `num_cells` cells, filled on this
    /// thread.
    static std::unique_ptr<TagFilter> createFilled(size_t num_cells, std::span<const UInt32> tags)
    {
        auto filter = std::make_unique<TagFilter>(num_cells);
        if (tags.empty())
            return filter;
        filter->memory.resize_fill(filter->filter_bytes / sizeof(UInt64), 0);
        UInt64 * words = filter->memory.data();
        for (const UInt32 tag : tags)
        {
            const size_t bit = tag & filter->mask;
            words[bit >> 6] |= 1ULL << (bit & 63);
        }
        return filter;
    }

    /// Notes that the filter has to get the bit of `tag`, the tag of a new key of the bucket of `tags`.
    ALWAYS_INLINE void note(BucketTags & tags, UInt32 tag) const
    {
        if (!tags) [[unlikely]]
            tags = std::make_unique<PartitionedRecordBuffer>(
                num_segments, segments_per_group, PartitionedRecordBuffer::min_first_chunk_bytes);
        const UInt32 bit = tag & static_cast<UInt32>(mask);
        unalignedStore<UInt32>(tags->append(bit >> segment_shift, sizeof(UInt32)), bit);
    }

    /// Keeps the notes of a filled bucket, if it has any, until `fillSegment` sets their bits. The first
    /// notes allocate the filter.
    void keep(BucketTags tags)
    {
        if (!tags)
            return;
        tags->finishAppending();
        std::lock_guard lock(notes_mutex);
        if (memory.empty())
            memory.resize_exact(filter_bytes / sizeof(UInt64));
        notes.push_back(std::move(tags));
    }

    /// Returns the number of segments that have bits to set, none when no key has a tag.
    [[nodiscard]] size_t numSegments() const { return memory.empty() ? 0 : num_segments; }

    /// Clears `segment` and sets its bits for the tags of all the buckets. The thread is the first to write
    /// the pages of the segment, so it faults them in with one call.
    void fillSegment(size_t segment)
    {
        UInt64 * words = memory.data();
        const size_t segment_bytes = filter_bytes / num_segments;
        char * segment_begin = reinterpret_cast<char *>(words) + segment * segment_bytes;
        populatePages(segment_begin, segment_bytes);
        memset(segment_begin, 0, segment_bytes);
        for (const auto & tags : notes)
        {
            tags->forEachChunk(segment, [&](std::string_view chunk)
            {
                for (size_t i = 0; i < chunk.size(); i += sizeof(UInt32))
                {
                    const UInt32 bit = unalignedLoad<UInt32>(chunk.data() + i);
                    words[bit >> 6] |= 1ULL << (bit & 63);
                }
            });
            tags->releasePartition(segment);
        }
    }

    /// Frees the notes.
    void finishFill() { notes.clear(); }

    /// Returns the bytes of the filter, 0 when no key has a tag.
    [[nodiscard]] size_t allocatedBytes() const { return memory.size() * sizeof(UInt64); }

    /// Sets `may_contain[i]` to 0 when no key has the tag `tags[i]`, and to 1 when a key may have it.
    void test(std::span<const UInt32> tags, std::span<UInt8> may_contain) const
    {
        chassert(may_contain.size() == tags.size());
        if (memory.empty())
        {
            std::ranges::fill(may_contain, 0);
            return;
        }
        const UInt64 * words = memory.data();
        const size_t count = tags.size();

        /// Prefetches the word of the tag `prefetch_distance` places ahead.
        for (size_t i = 0; i < count; ++i)
        {
            if (i + prefetch_distance < count)
                DB::prefetchAddress(words + ((tags[i + prefetch_distance] & mask) >> 6));
            const size_t bit = tags[i] & mask;
            may_contain[i] = (words[bit >> 6] >> (bit & 63)) & 1;
        }
    }

private:
    /// A tag has 32 bits, so more bits than that would stay unused.
    static constexpr size_t max_bytes = (1ULL << 32) / 8;

    /// At most this many segments, so that the first chunks of the notes of a bucket stay small.
    static constexpr size_t max_segments = 1024;

    /// Neighbouring segments are filled close in time, so the blocks of their notes are freed together.
    static constexpr size_t segments_per_group = 16;

    /// How far ahead `test` prefetches, as far as the lookups of `PartitionedHashSet` do.
    static constexpr size_t prefetch_distance = 16;

    const size_t filter_bytes;

    /// The bit of a tag is `tag & mask`, and segment `s` holds the bits from `s << segment_shift` on.
    const size_t mask;
    const size_t num_segments;
    const size_t segment_shift;

    /// The words of the filter, allocated by the first `keep` that has notes and cleared by `fillSegment`.
    PODArray<UInt64> memory;

    /// The notes of the filled buckets, until `fillSegment` sets their bits.
    std::mutex notes_mutex;
    VectorWithMemoryTracking<BucketTags> notes;
};

}
