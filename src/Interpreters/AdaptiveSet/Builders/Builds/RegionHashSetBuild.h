#pragma once

#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Interpreters/AdaptiveSet/Prefilter/StringTagFilter.h>
#include <Interpreters/AdaptiveSet/Prefilter/TaggedStrings.h>
#include <Common/HashTable/RegionHashSet.h>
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

/// Builds a `RegionHashSet` in stages:
/// - Stage 0: a thread takes a claim of route buckets at a time (see `RouteBucketClaims`) and fills their
///   regions. For strings, it also notes the tags of the new keys.
/// - Stage 1, only for strings: a thread takes a segment of the tag filter at a time and fills it from the
///   notes (see `StringTagFilter`).
template <typename Key, typename Cell, typename Hashes>
class RegionHashSetBuild final : public IFormBuild
{
public:
    using Table = RegionHashSet<Key, Cell, Hashes>;

    RegionHashSetBuild(
        VectorWithMemoryTracking<BufferedKeys<Key, Hashes> *> streams_,
        RegionHashLayout layout,
        Key min_fingerprint,
        Key max_fingerprint,
        size_t fingerprints_bytes)
        : streams(std::move(streams_))
        , table(std::make_unique<Table>(layout, min_fingerprint, max_fingerprint))
        , tag_filter(Hashes::has_tags ? std::make_unique<StringTagFilter>(layout.numCells()) : nullptr)
        , bucket_claims(fingerprints_bytes)
    {
    }

    [[nodiscard]] size_t numStages() const override { return Hashes::has_tags ? 2 : 1; }

    [[nodiscard]] size_t numWorkers(size_t stage) const override
    {
        if constexpr (Hashes::has_tags)
            if (stage == filter_stage)
                return std::min(bucket_claims.numWorkers(), tag_filter->numSegments());
        return bucket_claims.numWorkers();
    }

    bool buildNext(size_t stage) override
    {
        if constexpr (Hashes::has_tags)
        {
            if (stage == filter_stage)
            {
                const size_t segment = next_filter_segment.fetch_add(1, std::memory_order_relaxed);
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
        ProfileEvents::increment(ProfileEvents::SetsBuiltInParallel);
        table->finishFill();
        if constexpr (Hashes::has_tags)
        {
            tag_filter->finishFill();
            return KeysInMemory(std::make_unique<TaggedStrings<Table>>(std::move(table), std::move(tag_filter)));
        }
        else
            return KeysInMemory(std::move(table));
    }

    [[nodiscard]] std::string_view name() const override
    {
        return Table::narrow ? "a hash table of fingerprints in cells of 4 bytes" : "a hash table of fingerprints";
    }

private:
    static constexpr size_t filter_stage = 1;

    /// Fills the regions of `bucket` with its fingerprints in every stream, and frees them. For strings, it
    /// notes the tags of the new keys of the bucket for the filter.
    void buildBucket(size_t bucket)
    {
        size_t num_fingerprints = 0;
        for (const auto * fingerprints : streams)
            num_fingerprints += fingerprints->getBucketKeyCount(bucket);

        [[maybe_unused]] StringTagFilter::BucketTags bucket_tags;
        table->fillBucket(
            bucket,
            num_fingerprints,
            [&](auto && consume) { forEachBucketChunk(streams, bucket, consume); },
            [&] { releaseBucket(streams, bucket); },
            [&]([[maybe_unused]] Key fingerprint) ALWAYS_INLINE
            {
                if constexpr (Hashes::has_tags)
                {
                    if (Hashes::hasTag(fingerprint))
                        tag_filter->note(bucket_tags, Hashes::tag(fingerprint));
                }
            });
        if constexpr (Hashes::has_tags)
            tag_filter->keep(std::move(bucket_tags));
    }

    const VectorWithMemoryTracking<BufferedKeys<Key, Hashes> *> streams;
    std::unique_ptr<Table> table;

    /// Only for strings: the filter of the tags of the long strings among the keys.
    std::unique_ptr<StringTagFilter> tag_filter;
    RouteBucketClaims bucket_claims;
    std::atomic<size_t> next_filter_segment{0};
};

}
