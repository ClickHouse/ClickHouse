#pragma once

#include <Storages/MergeTree/Compaction/PartProperties.h>

#include <map>
#include <unordered_map>
#include <string>

namespace DB
{

struct PartitionStatistics
{
    time_t min_age = std::numeric_limits<time_t>::max();
    size_t part_count = 0;
    size_t total_size = 0;

    /// The latest TTL merge times in the partition, zero if there is none. The TTL merge selectors postpone the partition by them.
    /// Calculated from the parts, then `applyInMemoryTTLMergeTimes` adds the times of the TTL merges kept in memory.
    time_t last_delete_ttl_merge_time = 0;
    time_t last_recompression_ttl_merge_time = 0;
};
using PartitionsStatistics = std::unordered_map<std::string, PartitionStatistics>;

PartitionsStatistics calculateStatisticsForParts(const std::vector<MergeTreeDataPartPtr> & parts, time_t current_time);

using PartitionIdToTTLs = std::map<String, time_t>;

/// Set the TTL merge times of the partitions to the latest of the stored and the in-memory time.
/// Without `use_stored_times` (`persist_ttl_merge_times`), only the in-memory times are used.
void applyInMemoryTTLMergeTimes(
    PartitionsStatistics & partitions_stats,
    const PartitionIdToTTLs & delete_merge_times,
    const PartitionIdToTTLs & recompress_merge_times,
    bool use_stored_times);

}
