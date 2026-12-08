#include <Storages/MergeTree/Streaming/Subscription/SubscriptionEnrichment.h>
#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>

namespace DB
{

static bool partitionBelongsToSubscription(const String & partition_id, size_t subscriptions_count, size_t subscription_index)
{
    return std::hash<String>{}(partition_id) % subscriptions_count == subscription_index;
}

bool enrichSubscription(
    MergeTreeBoundsSubscription & subscription,
    const LocalPartsByPartition & local_parts,
    const CursorPromotersMap & promoters)
{
    auto safe_block_numbers = subscription.snapshot().safe_block_numbers;

    std::map<std::string, int64_t> promoted_partitions;
    for (const auto & [partition_id, parts] : local_parts)
    {
        /// If partition is not managed by this subscription - skip.
        if (!partitionBelongsToSubscription(partition_id, subscription.query_subscriptions_count, subscription.current_subscription_index))
            continue;

        /// Promoter is unknown - it is not possible to enrich this partition, not enough information.
        if (!promoters.contains(partition_id))
            continue;

        const MergeTreeCursorPromoter & promoter = promoters.at(partition_id);

        Int64 starting_cursor = -1;
        if (auto it = safe_block_numbers.find(partition_id); it != safe_block_numbers.end())
            starting_cursor = it->second;

        Int64 cursor = starting_cursor;
        for (const auto & part : parts)
        {
            /// Already entirely consumed.
            if (part.max_block <= cursor)
                continue;

            /// Intersects with the cursor or is contiguous to it — we can read through the part without crossing any gap.
            if (part.min_block <= cursor + 1)
            {
                cursor = part.max_block;
                continue;
            }

            /// A block is still in flight in the gap (being committed, or not yet fetched): stop, don't skip past it.
            if (!promoter.canPromote(cursor, part.min_block))
                break;

            cursor = part.max_block;
        }

        if (cursor > starting_cursor)
            promoted_partitions[partition_id] = cursor;
    }

    std::set<std::string> removed_partitions;
    for (const auto & [partition_id, _] : safe_block_numbers)
        if (!local_parts.contains(partition_id))
            removed_partitions.insert(partition_id);

    return subscription.update(std::move(promoted_partitions), std::move(removed_partitions));
}

}
