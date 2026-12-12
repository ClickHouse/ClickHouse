#pragma once

#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Interpreters/AdaptiveSet/Prefilter/FilteredKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/HashFilter.h>
#include <Interpreters/AdaptiveSet/Prefilter/TagFilter.h>
#include <Common/HashTable/PartitionedHashSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ProfileEvents.h>

#include <atomic>
#include <memory>
#include <string_view>


namespace ProfileEvents
{
    extern const Event SetsBuiltInParallel;
}

namespace DB
{

/// Builds a `PartitionedHashSet` of fingerprints (see `FingerprintEncoding`) in stages:
/// - Stage 0: a thread takes a claim of route buckets at a time (see `RouteBucketClaims`) and fills the
///   buckets of the table with their keys (see `PartitionedHashSet::fillBucket`). It also notes the tags of
///   the new keys that have one, and adds the others to the filter of hashes, when the plan gave one.
/// - Stage 1, only for keys with tags: a thread takes a segment of the tag filter at a time and fills it from
///   the notes (see `TagFilter`).
template <typename Key, typename Cell, typename Hashes>
class PartitionedHashSetBuild final : public IFormBuild
{
public:
    using Table = PartitionedHashSet<Key, Cell, Hashes>;

    PartitionedHashSetBuild(
        VectorWithMemoryTracking<BufferedKeys<Key, Hashes> *> streams_,
        PartitionedHashSetLayout layout,
        HashFilter::Plan hash_filter_plan,
        Key min_fingerprint,
        Key max_fingerprint,
        size_t fingerprints_bytes)
        : streams(std::move(streams_))
        , table(std::make_unique<Table>(layout, min_fingerprint, max_fingerprint))
        , tag_filter(Hashes::has_tags ? std::make_unique<TagFilter>(layout.numCells()) : nullptr)
        , hash_filter(hash_filter_plan ? std::make_unique<HashFilter>(hash_filter_plan) : nullptr)
        , bucket_claims(fingerprints_bytes)
    {
    }

    [[nodiscard]] size_t numStages() const override { return Hashes::has_tags ? 2 : 1; }

    [[nodiscard]] size_t numWorkers(size_t stage) const override
    {
        if constexpr (Hashes::has_tags)
            if (stage == tag_filter_stage)
                return std::min(bucket_claims.numWorkers(), tag_filter->numSegments());
        return bucket_claims.numWorkers();
    }

    bool buildNext(size_t stage) override
    {
        if constexpr (Hashes::has_tags)
        {
            if (stage == tag_filter_stage)
            {
                const size_t segment = next_tag_filter_segment.fetch_add(1, std::memory_order_relaxed);
                if (segment >= tag_filter->numSegments())
                    return false;
                tag_filter->fillSegment(segment);
                return true;
            }
        }

        return bucket_claims.claimNext([&](size_t bucket) { buildBucket(bucket); });
    }

    std::optional<AdaptiveSetKeys> finish() override
    {
        if (streams.size() > 1) /// The streams that buffered keys routed them at the same time.
            ProfileEvents::increment(ProfileEvents::SetsBuiltInParallel);
        table->finishFill();
        if constexpr (Hashes::has_tags)
            tag_filter->finishFill();
        return KeysInMemory(
            std::make_unique<PartitionedSetKeys<Key, Cell, Hashes>>(std::move(table), std::move(hash_filter), std::move(tag_filter)));
    }

    [[nodiscard]] std::string_view name() const override
    {
        return Table::narrow ? "a partitioned set in cells of 4 bytes" : "a partitioned set";
    }

private:
    static constexpr size_t tag_filter_stage = 1;

    /// Fills bucket `bucket` of the table with its fingerprints in every stream, and frees them. Each new key
    /// of the bucket goes to one filter: a key with a tag notes its tag for the filter of tags, another key
    /// goes to the filter of hashes.
    void buildBucket(size_t bucket)
    {
        size_t num_fingerprints = 0;
        for (const auto * fingerprints : streams)
            num_fingerprints += fingerprints->getBucketKeyCount(bucket);

        [[maybe_unused]] TagFilter::BucketTags bucket_tags;
        HashFilter::Batch hash_batch;
        table->fillBucket(
            bucket,
            num_fingerprints,
            [&](auto && consume) { forEachBucketChunk(streams, bucket, consume); },
            [&] { releaseBucket(streams, bucket); },
            [&](Key fingerprint) ALWAYS_INLINE
            {
                using Keys = PartitionedSetKeys<Key, Cell, Hashes>;
                if constexpr (Hashes::has_tags)
                {
                    if (Keys::hasTag(fingerprint))
                    {
                        tag_filter->note(bucket_tags, Hashes::tag(fingerprint));
                        return;
                    }
                }
                if (hash_filter)
                    Keys::addToHashFilter(*hash_filter, hash_batch, fingerprint);
            });
        if (hash_filter)
            hash_filter->flush(hash_batch);
        if constexpr (Hashes::has_tags)
            tag_filter->keep(std::move(bucket_tags));
    }

    const VectorWithMemoryTracking<BufferedKeys<Key, Hashes> *> streams;
    std::unique_ptr<Table> table;

    /// Only for keys with tags: the filter of their tags.
    std::unique_ptr<TagFilter> tag_filter;

    /// The filter of the hashes of the keys without tags in front of the table, when the plan gave one.
    std::unique_ptr<HashFilter> hash_filter;
    RouteBucketClaims bucket_claims;
    std::atomic<size_t> next_tag_filter_segment{0};
};

}
