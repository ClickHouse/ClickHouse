#pragma once

#include <Core/Names.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/Statistics/Statistics.h>

namespace DB
{

struct ColumnDescription;

/// The range of values the statistics describe, with the NULL sentinel when nullable; std::nullopt when unbounded.
std::optional<Range> createRangeFromEstimate(const Estimate & estimate, bool is_nullable);

/// The Nullable column whose NULL map `name` is (`IS NULL` is rewritten to `<col>.null` by `optimize_functions_to_subcolumns`).
/// Nothing when `name` is a column, a path of a JSON column, or a subcolumn of another column.
std::optional<String> tryResolveNullMapParent(const ColumnsDescription & columns, const String & name);

/// Part pruner based on column statistics (min/max and NULL count from `Basic` statistics,
/// plus the deprecated `MinMax` statistics).
/// Similar to PartitionPruner but uses per-column statistics instead of partition keys.
/// When usable statistics are available for columns used in the filter condition,
/// this pruner can skip entire parts where the column ranges don't overlap with the query condition.
class StatisticsPartPruner
{
public:
    StatisticsPartPruner(const StorageMetadataPtr & metadata, const ActionsDAG::Node & filter_node, ContextPtr context);

    /// Whether the column has statistics that can be used for part pruning.
    static bool hasStatisticsForPartPruning(const ColumnDescription * column);

    /// Check if the part can potentially match the filter condition based on statistics.
    /// Returns BoolMask with the same semantics as KeyCondition::checkInHyperrectangle:
    ///   - can_be_true: whether any rows in the part might satisfy the condition
    ///   - can_be_false: whether any rows in the part might not satisfy the condition
    BoolMask checkPartCanMatch(const Estimates & estimates);

    /// Returns true if no columns with MinMax statistics are used in the filter, then all parts will match.
    [[nodiscard]] bool isUseless() const { return useless; }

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
