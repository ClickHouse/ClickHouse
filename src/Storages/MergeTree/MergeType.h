#pragma once

#include <base/types.h>

namespace DB
{

/// Type of Merge. Used to control amount of different merges during merges
/// assignment. Also allows to apply special logic during merge process
/// Stored in FutureMergedMutatedPart and
/// ReplicatedMergeTreeLogEntry.
///
/// Order is important, don't try to change it.
enum class MergeType : uint8_t
{
    /// Just regular merge
    Regular = 1,
    /// Merge assigned to delete rows from parts
    TTLDelete = 2,
    /// Merge with recompression
    TTLRecompress = 3,
    /// Merge assigned to drop parts completely
    TTLDrop = 4,
    /// Merge assigned to aggregate rows by a `GROUP BY` TTL
    TTLGroupBy = 5,
    /// Merge that deletes the files of expired skip indexes from one part and hardlinks the rest of its files
    TTLClearIndex = 6,
};

/// Specification of merge in terms of part coverage.
enum class MergeCoverage : uint8_t
{
    /// Continuous by block numbers parts
    PartitionSegment = 1,
    /// All parts in partition
    FullPartition = 2,
};

/// Check parsed merge_type from raw int and get enum value.
MergeType checkAndGetMergeType(std::underlying_type_t<MergeType> merge_type);

/// Check this merge assigned with TTL
bool isTTLMergeType(MergeType merge_type);

}
