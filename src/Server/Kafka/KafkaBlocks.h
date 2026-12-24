#pragma once

#include <Server/Kafka/KafkaTable.h>
#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>

#include <memory>
#include <mutex>
#include <optional>

namespace DB
{
/// Joins the partitions of a bucket, one for each day, to one sequence of blocks. See `KafkaPartitionId`.
class KafkaBlocks
{
public:
    /// Knows the safe block of every partition.
    const std::shared_ptr<MergeTreeBoundsSubscription> subscription = std::make_shared<MergeTreeBoundsSubscription>(
        /*query_subscriptions_count_=*/1, /*current_subscription_index_=*/0, /*pins_schema_=*/false, /*tracks_gaps_=*/true);

    /// The safe blocks of all buckets that have parts, or nothing if they are not known yet. Asks Keeper when a new day begins.
    std::optional<MapWithMemoryTracking<String, Int64>> refresh(const ContextPtr & context, const KafkaEndpoint & endpoint);

    /// All blocks up to the safe one that can never appear.
    BlockRanges gaps(const String & bucket) const;

    /// See `getKafkaBeginnings`.
    Int64 beginning(const String & bucket) const;

    /// Returns false if the bucket is gone.
    bool addGap(const String & bucket, Int64 first, Int64 last);

private:
    struct Bucket
    {
        Int64 beginning = 0;
        Int64 safe = -1;
        /// Between the days, and what was removed later.
        BlockRanges gaps;
    };

    mutable std::mutex mutex;
    MapWithMemoryTracking<String, Bucket> buckets;
};
}
