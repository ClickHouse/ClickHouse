#pragma once

#include <Core/Names.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/Statistics/Statistics.h>

namespace DB
{

/// The range of values the statistics describe, with the NULL sentinel when nullable; std::nullopt when unbounded.
std::optional<Range> createRangeFromEstimate(const Estimate & estimate, bool is_nullable);

/// Part pruner based on column statistics (min/max and NULL count from `Basic` statistics,
/// plus the deprecated `MinMax` statistics).
/// Similar to PartitionPruner but uses per-column statistics instead of partition keys.
/// When usable statistics are available for columns used in the filter condition,
/// this pruner can skip entire parts where the column ranges don't overlap with the query condition.
class StatisticsPartPruner
{
public:
    StatisticsPartPruner(const StorageMetadataPtr & metadata, const ActionsDAG::Node & filter_node, ContextPtr context);

    /// Check if the part can potentially match the filter condition based on statistics.
    /// Returns BoolMask with the same semantics as KeyCondition::checkInHyperrectangle:
    ///   - can_be_true: whether any rows in the part might satisfy the condition
    ///   - can_be_false: whether any rows in the part might not satisfy the condition
    BoolMask checkPartCanMatch(const Estimates & estimates);

    /// Returns true if no columns with MinMax statistics are used in the filter, then all parts will match.
    [[nodiscard]] bool isUseless() const { return useless; }

    /// True when the predicate can prove that every row of some part matches.
    [[nodiscard]] bool canMatchWholePart();

    /// True when the predicate has an `IN`/`NOT IN`/`has`/`notHas` whose set is multi-element
    /// or unready, so it cannot prove whole-part coverage. Checking this before constructing
    /// `StatisticsPartPruner` avoids cloning the filter DAG and sorting large `IN` sets only to discard them.
    [[nodiscard]] static bool hasMultiElementOrUnreadySet(const ActionsDAG::Node & root);

    /// Get the list of column names used in the filter condition that have statistics.
    [[nodiscard]] Names getUsedColumns() const { return {used_column_names.begin(), used_column_names.end()}; }

    /// Get the columns whose estimates `checkPartCanMatch` may use.
    [[nodiscard]] NameSet getRequiredColumns() const;

private:
    /// Get or create a KeyCondition for the given columns, using cache to avoid recreating for each part.
    KeyCondition * getKeyConditionForEstimates(const NamesAndTypesList & columns_and_types, bool record_used_columns = true);

    /// Cache key_condition by column names to avoid recreating them for each part.
    std::unordered_map<Names, std::unique_ptr<KeyCondition>, NamesHash> key_condition_cache;

    std::vector<std::pair<String, bool>> null_predicates;

    const ActionsDAGWithInversionPushDown filter_dag;
    const ContextPtr context;
    std::map<String, DataTypePtr> stats_column_name_to_type_map;
    NameOrderedSet used_column_names;
    bool useless = true;
};

}
