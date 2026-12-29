#pragma once

#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Common/HashTable/BitmapSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/unaligned.h>
#include <Common/ProfileEvents.h>

#include <atomic>
#include <algorithm>
#include <memory>
#include <string_view>


namespace ProfileEvents
{
    extern const Event SetsBuiltInParallel;
}

namespace DB
{

/// Builds a `BitmapSet` in two stages, so that one thread writes each slice of the bitmap:
/// - Stage 0: a thread takes a claim of route buckets at a time (see `RouteBucketClaims`) and sorts the
///   fingerprints of each bucket by slice into an array of the bucket.
/// - Stage 1: a thread takes a slice at a time, clears it and sets the bits of its fingerprints from every
///   bucket.
/// The streams route by hash, so every bucket holds fingerprints from the whole range. The sort gives each
/// thread whole words of its own, which need no atomic writes.
template <typename Key, typename Hashes>
class BitmapSetBuild final : public IFormBuild
{
public:
    BitmapSetBuild(VectorWithMemoryTracking<BufferedKeys<Key, Hashes> *> streams_, Key min_fingerprint_, Key max_fingerprint, size_t fingerprints_bytes)
        : streams(std::move(streams_))
        , min_fingerprint(min_fingerprint_)
        , bitmap(std::make_unique<BitmapSet<Key>>(min_fingerprint_, max_fingerprint))
        , slice_shift(sliceShift(UInt64(max_fingerprint - min_fingerprint_)))
        , num_slices((UInt64(max_fingerprint - min_fingerprint_) >> slice_shift) + 1)
        , bucket_claims(fingerprints_bytes)
        , sorted_buckets(num_route_buckets)
    {
    }

    [[nodiscard]] size_t numStages() const override { return 2; }

    /// The fill has as much work as the sort, and a slice is work for one thread.
    [[nodiscard]] size_t numWorkers(size_t stage) const override
    {
        return stage == sort_stage ? bucket_claims.numWorkers() : std::min(num_slices, bucket_claims.numWorkers());
    }

    bool buildNext(size_t stage) override
    {
        if (stage == sort_stage)
            return bucket_claims.claimNext([&](size_t bucket) { sortBucket(bucket); });

        const size_t slice = next_slice.fetch_add(1, std::memory_order_relaxed);
        if (slice >= num_slices)
            return false;
        fillSlice(slice);
        return true;
    }

    std::optional<AdaptiveSetKeys> finish() override
    {
        if (streams.size() > 1) /// The streams that buffered keys routed them at the same time.
            ProfileEvents::increment(ProfileEvents::SetsBuiltInParallel);
        decltype(sorted_buckets){}.swap(sorted_buckets);
        return KeysInMemory(std::move(bitmap));
    }

    [[nodiscard]] std::string_view name() const override { return "a bitmap of fingerprints"; }

private:
    static constexpr size_t sort_stage = 0;

    /// A slice has at least 2^22 values, 512 KiB of words, which stay in the L2 cache of the thread that
    /// fills them.
    static constexpr size_t min_slice_shift = 22;

    /// At most this many slices, so that the sort of a bucket appends at few enough places to stay in the
    /// cache.
    static constexpr size_t max_slices = 1024;

    /// The fingerprints of a route bucket, sorted by slice: those of slice `s` are
    /// `keys[offsets[s], offsets[s + 1])`.
    struct SortedBucket
    {
        PaddedPODArray<Key> keys;
        VectorWithMemoryTracking<size_t> offsets;
    };

    /// Returns the `slice_shift` of a range of `last_bit + 1` values: at least `min_slice_shift`, and large
    /// enough for at most `max_slices` slices.
    static size_t sliceShift(UInt64 last_bit)
    {
        size_t shift = min_slice_shift;
        while ((last_bit >> shift) + 1 > max_slices)
            ++shift;
        return shift;
    }

    [[nodiscard]] size_t sliceOf(Key fingerprint) const { return UInt64(fingerprint - min_fingerprint) >> slice_shift; }

    /// Sorts the fingerprints of `bucket` in every stream by slice into the array of the bucket, and frees
    /// them: one pass counts the fingerprints of each slice, and a second one puts them in place.
    void sortBucket(size_t bucket)
    {
        SortedBucket & sorted = sorted_buckets[bucket];
        sorted.offsets.assign(num_slices + 1, 0);
        size_t * counts = sorted.offsets.data() + 1;
        forEachBucketChunk(streams, bucket, [&](const char * data, size_t num_fingerprints)
        {
            for (size_t i = 0; i < num_fingerprints; ++i)
                ++counts[sliceOf(unalignedLoad<Key>(data + i * sizeof(Key)))];
        });
        for (size_t slice = 0; slice < num_slices; ++slice)
            sorted.offsets[slice + 1] += sorted.offsets[slice];

        sorted.keys.resize_exact(sorted.offsets[num_slices]);
        VectorWithMemoryTracking<size_t> positions(sorted.offsets.begin(), sorted.offsets.end() - 1);
        Key * out = sorted.keys.data();
        forEachBucketChunk(streams, bucket, [&](const char * data, size_t num_fingerprints)
        {
            for (size_t i = 0; i < num_fingerprints; ++i)
            {
                const Key fingerprint = unalignedLoad<Key>(data + i * sizeof(Key));
                size_t & position = positions[sliceOf(fingerprint)];
                out[position] = fingerprint;
                ++position;
            }
        });
        releaseBucket(streams, bucket);
    }

    /// Clears the bits of `slice` and sets those of its fingerprints from every bucket.
    void fillSlice(size_t slice)
    {
        bitmap->fillBits(UInt64(slice) << slice_shift, UInt64(1) << slice_shift, [&](auto && add)
        {
            for (const auto & sorted : sorted_buckets)
                for (size_t i = sorted.offsets[slice]; i < sorted.offsets[slice + 1]; ++i)
                    add(sorted.keys[i]);
        });
    }

    const VectorWithMemoryTracking<BufferedKeys<Key, Hashes> *> streams;
    const Key min_fingerprint;
    std::unique_ptr<BitmapSet<Key>> bitmap;

    /// A slice has `2^slice_shift` values of the range.
    const size_t slice_shift;
    const size_t num_slices;
    RouteBucketClaims bucket_claims;

    /// Filled by the sort stage, one for each route bucket.
    VectorWithMemoryTracking<SortedBucket> sorted_buckets;
    std::atomic<size_t> next_slice{0};
};

}
