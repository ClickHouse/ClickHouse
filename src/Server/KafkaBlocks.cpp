#if !defined(OS_WINDOWS)
#include <Server/KafkaBlocks.h>

#include <algorithm>

namespace DB
{
std::optional<MapWithMemoryTracking<String, Int64>> KafkaBlocks::refresh(const ContextPtr & context, const KafkaEndpoint & endpoint)
{
    const auto snapshot = subscription->snapshot();
    if (!snapshot.was_updated)
        return {};

    MapWithMemoryTracking<String, MapWithMemoryTracking<Int64, Int64>> days;
    for (const auto & [partition_id, block] : snapshot.safe_block_numbers)
    {
        const auto id = KafkaPartitionId::parse(partition_id);
        days[id.bucket].emplace(id.day, block);
    }

    /// Only this thread changes them, except that others add gaps.
    MapWithMemoryTracking<String, Int64> result;
    {
        std::lock_guard lock(mutex);
        std::erase_if(buckets, [&](const auto & item) { return !days.contains(item.first); });
        for (const auto & [name, bucket] : buckets)
            result.emplace(name, bucket.safe);
    }

    /// Newer than the snapshot, so it knows all parts that were committed before the first one of the next day.
    std::optional<KafkaPromoters> promoters;
    std::optional<MapWithMemoryTracking<String, Int64>> beginnings;
    for (const auto & [name, blocks] : days)
    {
        const auto known = result.find(name);
        Int64 safe = known == result.end() ? -1 : known->second;
        BlockRanges gaps;
        for (const auto & [day, block] : blocks)
        {
            const Int64 begin = day * kafka_blocks_per_day;
            if (safe + 1 < begin)
            {
                if (!promoters)
                    promoters.emplace(context, endpoint);
                /// This replica does not have everything of the previous days yet.
                if (!promoters->isEmptyBetween(name, safe, begin))
                    break;
                addBlockRange(gaps, safe + 1, begin - 1);
                safe = begin - 1;
            }
            safe = std::max(safe, begin + block);
        }
        if (safe < 0)
            continue;
        if (known == result.end() && !beginnings)
            beginnings.emplace(getKafkaBeginnings(context, endpoint));
        std::lock_guard lock(mutex);
        auto & bucket = buckets[name];
        if (known == result.end())
            if (const auto beginning = beginnings->find(name); beginning != beginnings->end())
                bucket.beginning = beginning->second;
        result[name] = safe;
        bucket.safe = safe;
        for (const auto & [first, last] : gaps)
            addBlockRange(bucket.gaps, first, last);
    }
    return result;
}

BlockRanges KafkaBlocks::gaps(const String & name) const
{
    BlockRanges result;
    {
        std::lock_guard lock(mutex);
        if (const auto it = buckets.find(name); it != buckets.end())
            result = it->second.gaps;
    }
    for (const auto & [partition_id, _] : subscription->snapshot().safe_block_numbers)
    {
        const auto id = KafkaPartitionId::parse(partition_id);
        if (id.bucket != name)
            continue;
        for (const auto & [first, last] : subscription->permanentGaps(partition_id))
            addBlockRange(result, id.position(first), id.position(last));
    }
    return result;
}

Int64 KafkaBlocks::beginning(const String & name) const
{
    std::lock_guard lock(mutex);
    return buckets.at(name).beginning;
}

bool KafkaBlocks::addGap(const String & name, Int64 first, Int64 last)
{
    std::lock_guard lock(mutex);
    const auto it = buckets.find(name);
    if (it == buckets.end())
        return false;
    addBlockRange(it->second.gaps, first, last);
    return true;
}
}
#endif
