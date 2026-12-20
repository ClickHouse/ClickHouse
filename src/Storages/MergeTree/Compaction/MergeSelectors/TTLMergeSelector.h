#pragma once

#include <Storages/MergeTree/Compaction/MergeSelectors/IMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/DisjointPartsRangesSet.h>
#include <Storages/MergeTree/Compaction/PartitionStatistics.h>
#include <Storages/TTLDescription.h>

namespace DB
{

/** Merge selector, which is used to remove values with expired ttl.
  * It selects parts to merge by greedy algorithm:
  *  1. Finds part with the most earliest expired ttl and includes it to result.
  *  2. Tries to find the longest range of parts with expired ttl, that includes part from step 1.
  * A partition is skipped for `merge_timeout` seconds after the last TTL merge of the same kind in it.
  */
class ITTLMergeSelector : public IMergeSelector
{
    class MergeRangesConstructor;
    friend class MergeRangesConstructor;

public:
    ITTLMergeSelector(
        const PartitionsStatistics & partitions_stats_,
        Int64 merge_timeout_,
        time_t current_time_,
        size_t max_parts_to_merge_at_once_ = 0);

    [[nodiscard]] PartsRanges select(
        const PartsRanges & parts_ranges,
        const MergeConstraints & merge_constraints,
        const RangeFilter & range_filter) const override;

protected:
    /// Get TTL value for part, may depend on child type and some settings in constructor.
    [[nodiscard]] virtual time_t getTTLForPart(const PartProperties & part) const = 0;

    /// Returns true if part can be used during ranges building process.
    [[nodiscard]] virtual bool canConsiderPart(const PartProperties & part) const = 0;

    /// The latest time when the TTL of the kind of the selector was applied in the partition, zero if never.
    [[nodiscard]] virtual time_t getTTLAppliedAt(const PartitionStatistics & partition_stats) const = 0;

private:
    struct CenterPosition
    {
        RangesIterator range;
        PartsIterator center;
        time_t ttl{};
    };

    [[nodiscard]] bool needToPostponePartition(const std::string & partition_id) const;

    [[nodiscard]] std::vector<CenterPosition> findCenters(const PartsRanges & parts_ranges) const;

    PartsIterator findLeftRangeBorder(
        const CenterPosition & center_position,
        size_t & usable_memory,
        size_t & usable_rows,
        size_t & usable_parts,
        DisjointPartsRangesSet & disjoint_set) const;

    PartsIterator findRightRangeBorder(
        const CenterPosition & center_position,
        size_t & usable_memory,
        size_t & usable_rows,
        size_t & usable_parts,
        DisjointPartsRangesSet & disjoint_set) const;

    const PartitionsStatistics & partitions_stats;
    const Int64 merge_timeout;
    const time_t current_time;
    const size_t max_parts_to_merge_at_once;
};

/// Select parts that must be fully deleted because of ttl for part.
class TTLPartDropMergeSelector : public ITTLMergeSelector
{
public:
    TTLPartDropMergeSelector(const PartitionsStatistics & partitions_stats_, time_t current_time_, size_t max_parts_to_drop_at_once_);

private:
    [[nodiscard]] time_t getTTLForPart(const PartProperties & part) const override;

    /// Actually does not check anything. Allows to use any part.
    [[nodiscard]] bool canConsiderPart(const PartProperties & part) const override;

    /// Dropping the completely expired parts is never postponed.
    [[nodiscard]] time_t getTTLAppliedAt(const PartitionStatistics & partition_stats) const override;
};

/// Select parts that have some rows expired for a ttl deleting rows (table or `WHERE`).
class TTLRowDeleteMergeSelector : public ITTLMergeSelector
{
public:
    TTLRowDeleteMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_);

private:
    [[nodiscard]] time_t getTTLForPart(const PartProperties & part) const override;

    /// Checks that part has at least one unfinished row ttl. Because if all ttls
    /// are finished for part - it will be considered by TTLPartDropMergeSelector.
    [[nodiscard]] bool canConsiderPart(const PartProperties & part) const override;

    [[nodiscard]] time_t getTTLAppliedAt(const PartitionStatistics & partition_stats) const override;
};

/// Select parts that have some rows expired for a `GROUP BY` ttl.
class TTLGroupByRowsMergeSelector : public ITTLMergeSelector
{
public:
    TTLGroupByRowsMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_);

private:
    [[nodiscard]] time_t getTTLForPart(const PartProperties & part) const override;

    [[nodiscard]] bool canConsiderPart(const PartProperties & part) const override;

    /// Shares the timeout with `TTLRowDeleteMergeSelector`, but not the time: the two kinds of merges do not postpone each other.
    [[nodiscard]] time_t getTTLAppliedAt(const PartitionStatistics & partition_stats) const override;
};

/// Select parts whose rows have all expired for some `GROUP BY` ttl, so that a part is rewritten once per rule.
class TTLGroupByPartsMergeSelector : public ITTLMergeSelector
{
public:
    TTLGroupByPartsMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_);

private:
    /// Returns the earliest time at which all the rows of the part have expired for an unfinished `GROUP BY` TTL.
    [[nodiscard]] time_t getTTLForPart(const PartProperties & part) const override;

    [[nodiscard]] bool canConsiderPart(const PartProperties & part) const override;

    /// The same time as of `TTLGroupByRowsMergeSelector`: both assign `TTLGroupBy` merges.
    [[nodiscard]] time_t getTTLAppliedAt(const PartitionStatistics & partition_stats) const override;
};

/// Select parts that have some expired column ttls.
///
/// A column TTL can only be honoured by rewriting the part - dropping the part is not an alternative
/// way of clearing a column - so this selector runs regardless of `ttl_only_drop_parts`, unlike
/// `TTLRowDeleteMergeSelector`.
class TTLColumnDeleteMergeSelector : public ITTLMergeSelector
{
public:
    TTLColumnDeleteMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_);

private:
    /// Returns the earliest due time among the unfinished column TTLs of the part, so that a row TTL
    /// that expires earlier does not make the part eligible before a column TTL is actually due.
    [[nodiscard]] time_t getTTLForPart(const PartProperties & part) const override;

    [[nodiscard]] bool canConsiderPart(const PartProperties & part) const override;

    /// Shares the timeout and the time with `TTLRowDeleteMergeSelector`: both assign `TTLDelete` merges.
    [[nodiscard]] time_t getTTLAppliedAt(const PartitionStatistics & partition_stats) const override;
};

/// Select parts to merge using information about recompression TTL and compression codec of existing parts.
class TTLRecompressMergeSelector : public ITTLMergeSelector
{
public:
    TTLRecompressMergeSelector(const PartitionsStatistics & partitions_stats_, Int64 merge_timeout_, time_t current_time_);

private:
    /// Return part min recompression TTL.
    [[nodiscard]] time_t getTTLForPart(const PartProperties & part) const override;

    /// Checks that part's codec is not already equal to required codec
    /// according to recompression TTL. It doesn't make sense to assign such merge.
    [[nodiscard]] bool canConsiderPart(const PartProperties & part) const override;

    [[nodiscard]] time_t getTTLAppliedAt(const PartitionStatistics & partition_stats) const override;
};

/// Select single parts whose expired skip index files can be deleted. Expects unlimited merge constraints.
class TTLIndexClearMergeSelector : public ITTLMergeSelector
{
public:
    TTLIndexClearMergeSelector(const PartitionsStatistics & partitions_stats_, time_t current_time_);

private:
    [[nodiscard]] time_t getTTLForPart(const PartProperties & part) const override;
    [[nodiscard]] bool canConsiderPart(const PartProperties & part) const override;
    [[nodiscard]] time_t getTTLAppliedAt(const PartitionStatistics & partition_stats) const override;
};

}
