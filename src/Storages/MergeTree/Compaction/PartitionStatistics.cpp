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
        partition_stats.last_delete_ttl_merge_time
            = std::max(partition_stats.last_delete_ttl_merge_time, part->ttl_infos.last_delete_ttl_merge_time);
        partition_stats.last_recompression_ttl_merge_time
            = std::max(partition_stats.last_recompression_ttl_merge_time, part->ttl_infos.last_recompression_ttl_merge_time);
    }

    return stats;
}

void applyInMemoryTTLMergeTimes(
    PartitionsStatistics & partitions_stats,
    const PartitionIdToTTLs & delete_merge_times,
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
            stats.last_delete_ttl_merge_time = 0;
            stats.last_recompression_ttl_merge_time = 0;
        }

        apply(stats.last_delete_ttl_merge_time, delete_merge_times, partition_id);
        apply(stats.last_recompression_ttl_merge_time, recompress_merge_times, partition_id);
    }
}

}
