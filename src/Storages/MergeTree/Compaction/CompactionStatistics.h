#pragma once

#include <Storages/MergeTree/Compaction/PartProperties.h>
#include <Storages/MergeTree/MergeTreeData.h>

namespace DB
{

namespace CompactionStatistics
{

/** Estimate approximate amount of disk space needed for merge. With a surplus.
  * `current_time` is the moment expired parts are recognized at; 0 means the local clock.
  */
/// `has_patch_parts` keeps fully expired source parts in the estimate: a patch can move their rows
/// back into the future, and a patched merge writes them out instead of dropping them.
UInt64 estimateNeededDiskSpaceForMerge(
    const MergeTreeDataPartsVector & source_parts,
    const bool & account_for_deleted = false,
    time_t current_time = 0,
    bool has_patch_parts = false);

/** Estimate approximate amount of disk space needed to mutate a part. With a surplus.
  * A mutation may write back the rows of a part whose TTL has expired, so such a part counts like any other.
  */
UInt64 estimateNeededDiskSpaceForMutation(const MergeTreeDataPartPtr & source_part);

/** Estimate approximate amount of disk space needed to be free before schedule such merge.
  */
UInt64 estimateAtLeastAvailableSpace(const PartsRange & range);

/** Get maximum total size of parts to do merge, at current moment of time.
  * It depends on number of free threads in background_pool and amount of free space in disk.
  * `respect_min_unreserved_space` keeps the min_unreserved_disk_space_for_merge headroom out of the limit.
  */
UInt64 getMaxSourcePartsBytesForMerge(const MergeTreeData & data, bool respect_min_unreserved_space = true);

/** For explicitly passed size of pool and number of used tasks.
  * This method could be used to calculate threshold depending on number of tasks in replication queue.
  */
UInt64 getMaxSourcePartsBytesForMerge(
    const MergeTreeData & data, size_t max_count, size_t scheduled_tasks_count, bool respect_min_unreserved_space = true);

/** Same as above but with settings specification.
  */
UInt64 getMaxSourcePartsBytesForMerge(
    size_t max_count,
    size_t scheduled_tasks_count,
    size_t max_unreserved_free_space,
    size_t size_lowering_threshold,
    size_t size_limit_at_min_pool_space,
    size_t size_limit_at_max_pool_space);

/** Get maximum total size of parts to do mutation, at current moment of time.
  * It depends only on amount of free space in disk.
  */
UInt64 getMaxSourcePartBytesForMutation(const MergeTreeData & data, String * out_log_comment = nullptr);

/** Get the maximum number of parts to merge at once, so that the fixed memory cost of a merge, proportional to
  * `source parts * columns`, fits the memory limit of the server (see `merge_memory_estimate_per_source_part_column`).
  */
size_t getMaxPartsToMergeAtOnceForMemory(const MergeTreeData & data);
size_t getMaxPartsToMergeAtOnceForMemory(Int64 memory_limit, size_t num_columns, size_t bytes_per_source_part_column);

/** Returns maximal allowed number of rows in part for the storage.
  * If storage has text or vector similarity indexes, the number of rows in part cannot exceed 2^32.
  */
UInt64 getMaxResultPartRowsCount(const MergeTreeData & data);

/** Returns upper bound on number of rows in result part after merge.
  * Actual rows count may be less than this value for special MergeTree storages.
 */
UInt64 estimateResultPartRowsCount(const PartsRange & parts);

};

}
