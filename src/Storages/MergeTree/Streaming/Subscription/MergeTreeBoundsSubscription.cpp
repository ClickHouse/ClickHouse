#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>

#include <algorithm>
#include <utility>

namespace DB
{

MergeTreeBoundsSubscription::MergeTreeBoundsSubscription(size_t query_subscriptions_count_, size_t current_subscription_index_, bool pins_schema_)
    : query_subscriptions_count(query_subscriptions_count_)
    , current_subscription_index(current_subscription_index_)
    , pins_schema(pins_schema_)
{
}

bool MergeTreeBoundsSubscription::update(std::map<std::string, int64_t> promited_partitions, std::set<std::string> removed_partitions, std::map<std::string, BlockRanges> new_permanent_gaps)
{
    bool changed = false;

    {
        std::lock_guard guard(mutex);
        if (is_disabled)
            return false;

        for (const auto & [partition_id, new_cursor] : promited_partitions)
            safe_block_numbers[partition_id] = new_cursor;

        for (auto & [partition_id, gaps] : new_permanent_gaps)
            permanent_gaps[partition_id].merge(gaps);

        for (const auto & partition_id : removed_partitions)
        {
            safe_block_numbers.erase(partition_id);
            permanent_gaps.erase(partition_id);
        }

        /// Notify when something changed or on first update.
        const bool is_first_update = !std::exchange(was_updated, true);
        changed = is_first_update || !promited_partitions.empty() || !removed_partitions.empty();
    }

    if (changed)
        wake.notify();

    return changed;
}

MergeTreeBoundsSubscription::Snapshot MergeTreeBoundsSubscription::snapshot() const
{
    std::lock_guard guard(mutex);
    return {safe_block_numbers, was_updated};
}

MergeTreeBoundsSubscription::BlockRanges MergeTreeBoundsSubscription::permanentGaps(const std::string & partition_id) const
{
    std::lock_guard guard(mutex);
    auto it = permanent_gaps.find(partition_id);
    return it == permanent_gaps.end() ? BlockRanges{} : it->second;
}

bool MergeTreeBoundsSubscription::addPermanentGap(const std::string & partition_id, Int64 first, Int64 last)
{
    std::lock_guard guard(mutex);
    if (!safe_block_numbers.contains(partition_id))
        return false;
    auto & end = permanent_gaps[partition_id][first];
    end = std::max(end, last);
    return true;
}

void MergeTreeBoundsSubscription::forgetGaps(const std::string & partition_id, Int64 first, Int64 last)
{
    std::lock_guard guard(mutex);
    auto it = permanent_gaps.find(partition_id);
    if (it == permanent_gaps.end())
        return;
    it->second.erase(it->second.lower_bound(first), it->second.upper_bound(last));
    if (it->second.empty())
        permanent_gaps.erase(it);
}

bool MergeTreeBoundsSubscription::isDisabled() const
{
    std::lock_guard guard(mutex);
    return is_disabled;
}

void MergeTreeBoundsSubscription::disable()
{
    {
        std::lock_guard guard(mutex);
        is_disabled = true;
    }

    wake.notify();
}

}
