#include <Storages/MergeTree/Compaction/PartitionStatistics.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>

namespace DB
{

PartitionsStatistics calculateStatisticsForParts(const std::vector<MergeTreeDataPartPtr> & parts, time_t current_time)
{
    PartitionsStatistics stats;

    for (const auto & part : parts)
    {
        PartitionStatistics & partition_stats = stats[part->info.getPartitionId()];

        partition_stats.part_count += 1;
        partition_stats.min_age = std::min(partition_stats.min_age, current_time - part->modification_time);
        partition_stats.total_size += part->getExistingBytesOnDisk();
        partition_stats.delete_ttl_applied_at
            = std::max(partition_stats.delete_ttl_applied_at, part->ttl_infos.delete_ttl_applied_at);
        partition_stats.group_by_ttl_applied_at
            = std::max(partition_stats.group_by_ttl_applied_at, part->ttl_infos.group_by_ttl_applied_at);
        partition_stats.recompression_ttl_applied_at
            = std::max(partition_stats.recompression_ttl_applied_at, part->ttl_infos.recompression_ttl_applied_at);
    }

    return stats;
}

void applyInMemoryTTLMergeTimes(
    PartitionsStatistics & partitions_stats,
    const PartitionIdToTTLs & delete_merge_times,
    const PartitionIdToTTLs & group_by_merge_times,
    const PartitionIdToTTLs & recompress_merge_times,
    bool use_stored_times)
{
    const auto apply = [](time_t & time, const PartitionIdToTTLs & times_in_memory, const String & partition_id)
    {
        if (auto it = times_in_memory.find(partition_id); it != times_in_memory.end())
            time = std::max(time, it->second);
    };

    for (auto & [partition_id, stats] : partitions_stats)
    {
        if (!use_stored_times)
        {
            stats.delete_ttl_applied_at = 0;
            stats.group_by_ttl_applied_at = 0;
            stats.recompression_ttl_applied_at = 0;
        }

        apply(stats.delete_ttl_applied_at, delete_merge_times, partition_id);
        apply(stats.group_by_ttl_applied_at, group_by_merge_times, partition_id);
        apply(stats.recompression_ttl_applied_at, recompress_merge_times, partition_id);
    }
}

}
