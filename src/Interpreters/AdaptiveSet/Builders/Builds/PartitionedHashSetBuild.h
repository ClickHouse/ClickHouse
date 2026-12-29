#pragma once

#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/AdaptiveSet/BufferedKeys.h>
#include <Interpreters/AdaptiveSet/Utils/RouteBuckets.h>
#include <Interpreters/AdaptiveSet/Prefilter/FilteredKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/HashFilter.h>
#include <Common/HashTable/PartitionedHashSet.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ProfileEvents.h>

#include <memory>
#include <string_view>


namespace ProfileEvents
{
    extern const Event SetsBuiltInParallel;
}

namespace DB
{

/// Each thread claims a group of buckets, fills those buckets of the table, and adds the new
/// keys to the filter of hashes when the build uses one. Each bucket has a single writer.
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
        , hash_filter(hash_filter_plan ? std::make_unique<HashFilter>(hash_filter_plan) : nullptr)
        , bucket_claims(fingerprints_bytes)
    {
    }

    [[nodiscard]] size_t numStages() const override { return 1; }
    [[nodiscard]] size_t numWorkers(size_t /*stage*/) const override { return bucket_claims.numWorkers(); }

    bool buildNext(size_t /*stage*/) override
    {
        return bucket_claims.claimNext([&](size_t bucket) { buildBucket(bucket); });
    }

    std::optional<AdaptiveSetKeys> finish() override
    {
        if (streams.size() > 1) /// The streams that buffered keys routed them at the same time.
            ProfileEvents::increment(ProfileEvents::SetsBuiltInParallel);
        table->finishFill();
        return KeysInMemory(
            std::make_unique<PartitionedSetKeys<Key, Cell, Hashes>>(std::move(table), std::move(hash_filter)));
    }

    [[nodiscard]] std::string_view name() const override
    {
        return Table::narrow ? "a partitioned set in cells of 4 bytes" : "a partitioned set";
    }

private:
    /// Fills a bucket from its fingerprints in all the streams and frees their buffers.
    void buildBucket(size_t bucket)
    {
        size_t num_fingerprints = 0;
        for (const auto * fingerprints : streams)
            num_fingerprints += fingerprints->getBucketKeyCount(bucket);

        HashFilter::Batch hash_batch;
        table->fillBucket(
            bucket,
            num_fingerprints,
            [&](auto && consume) { forEachBucketChunk(streams, bucket, consume); },
            [&] { releaseBucket(streams, bucket); },
            [&](Key fingerprint) ALWAYS_INLINE
            {
                using Keys = PartitionedSetKeys<Key, Cell, Hashes>;
                if (hash_filter)
                    Keys::addToHashFilter(*hash_filter, hash_batch, fingerprint);
            });
        if (hash_filter)
            hash_filter->flush(hash_batch);
    }

    const VectorWithMemoryTracking<BufferedKeys<Key, Hashes> *> streams;
    std::unique_ptr<Table> table;

    std::unique_ptr<HashFilter> hash_filter;
    RouteBucketClaims bucket_claims;
};

}
