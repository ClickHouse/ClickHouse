#include <Processors/QueryPlan/PhysicalJoinDescription.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Block.h>
#include <Interpreters/ConstantJoin.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/IKeyValueEntity.h>
#include <Interpreters/JoinSwitcher.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/PasteJoin.h>
#include <Interpreters/SpillingHashJoin.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>

namespace DB
{

static TableJoin::Clauses makeTableJoinClauses(const VectorWithMemoryTracking<PhysicalJoinClause> & clauses)
{
    TableJoin::Clauses result;
    result.reserve(clauses.size());
    for (const auto & clause : clauses)
    {
        auto & table_join_clause = result.emplace_back();
        for (const auto & key : clause.keys)
            table_join_clause.addKey(key.left, key.right, key.null_safe);
        table_join_clause.analyzer_left_filter_condition_column_name = clause.left_filter_column;
        table_join_clause.analyzer_right_filter_condition_column_name = clause.right_filter_column;
    }
    return result;
}

Names PhysicalJoinClause::getKeyNames(JoinTableSide side) const
{
    Names names;
    names.reserve(keys.size());
    for (const auto & key : keys)
        names.push_back(side == JoinTableSide::Left ? key.left : key.right);
    return names;
}

Names PhysicalJoinDescription::getColumnsAddedByJoin() const
{
    /// The same rule as in `TableJoin::setUsedColumns`: the left side has priority, and a name is not
    /// repeated more often than the right side has it.
    UnorderedMapWithMemoryTracking<std::string_view, size_t> right_counts;
    for (const auto & column : *right_header)
        ++right_counts[column.name];

    Names names;
    for (const auto & name : used_columns)
    {
        if (left_header->has(name))
            continue;
        if (auto it = right_counts.find(name); it != right_counts.end() && it->second > 0)
        {
            --it->second;
            names.push_back(name);
        }
    }
    return names;
}

String PhysicalJoinDescription::formatClauses() const
{
    return TableJoin::formatClauses(makeTableJoinClauses(clauses), /*short_format=*/ true);
}

String PhysicalJoinDescription::formatClausesPretty(const ExplainFormatSettings & settings) const
{
    return TableJoin::formatClausesPretty(makeTableJoinClauses(clauses), settings);
}

JoinAlgorithmTraits JoinAlgorithmTraits::of(const IJoin & join)
{
    return
    {
        .name = join.getName(),
        .pipeline_type = join.pipelineType(),
        .supports_parallel_join = join.supportParallelJoin(),
        .has_delayed_blocks = join.hasDelayedBlocks(),
        .can_preserve_left_block_order = join.canPreserveLeftBlockOrder(),
        .supports_clone = join.isCloneSupported(),
        .supports_clone_for_shard = join.isCloneForShardSupported(),
        .any_take_last_row = join.anyTakeLastRow(),
    };
}

std::shared_ptr<TableJoin> makeTableJoin(const PhysicalJoinDescription & description)
{
    auto table_join = std::make_shared<TableJoin>(
        description.join_settings, description.join_use_nulls, description.tmp_volume, description.tmp_data);

    table_join->setJoinOperator(description.join_operator);
    if (description.right_key_value_storage)
        table_join->setStorageJoin(description.right_key_value_storage);
    if (description.constant_condition)
        table_join->setJoinExpressionValue(*description.constant_condition);

    table_join->getClauses() = makeTableJoinClauses(description.clauses);
    table_join->setAsofInequality(description.asof_inequality);
    table_join->getMixedJoinExpression() = description.mixed_condition;

    table_join->setInputColumns(description.left_header->getNamesAndTypesList(), description.right_header->getNamesAndTypesList());
    table_join->setUsedColumns(description.used_columns);

    for (const auto & [name, avg_bytes] : description.right_columns_avg_bytes)
        table_join->setRightColumnAvgBytes(name, avg_bytes);
    for (const auto & name : description.right_computed_columns)
        table_join->setRightColumnComputed(name);

    return table_join;
}

JoinPtr createJoin(const PhysicalJoinDescription & description, const SelectedJoinAlgorithm & algorithm)
{
    auto table_join = makeTableJoin(description);
    if (!algorithm.row_store_candidate_columns.empty())
        table_join->setRowStoreCandidateColumns(algorithm.row_store_candidate_columns);
    if (!algorithm.allow_packed_string_keys)
        table_join->setPackedStringKeysInHashJoinEnabled(false);

    const auto build_layout = algorithm.parallel_hash_layout
        ? HashJoinBuildLayout::twoLevel(algorithm.max_threads)
        : HashJoinBuildLayout::oneBucket(1).withProbeStreamsCutoff(algorithm.probe_streams_cutoff);

    auto left_header = description.left_header;
    auto right_header = description.right_header;

    switch (algorithm.type)
    {
        case PhysicalJoinAlgorithm::Hash:
            return HashJoin::create(
                table_join, right_header, build_layout, algorithm.any_take_last_row, algorithm.stats_collecting_params);
        case PhysicalJoinAlgorithm::SpillingHash:
            return std::make_shared<SpillingHashJoin>(
                table_join,
                left_header,
                right_header,
                table_join->getTempDataOnDisk(),
                algorithm.grace_hash_join_initial_buckets,
                algorithm.grace_hash_join_max_buckets,
                build_layout,
                algorithm.stats_collecting_params,
                algorithm.any_take_last_row);
        case PhysicalJoinAlgorithm::GraceHash:
            /// The same spill threshold as `hash` uses, `grace_hash` just starts partitioned right away.
            /// Legacy mode gets 0, which is what standalone `grace_hash` was built with before the
            /// threshold applied to it, so the size limits stay its only spill trigger.
            return std::make_shared<GraceHashJoin>(
                algorithm.grace_hash_join_initial_buckets,
                algorithm.grace_hash_join_max_buckets,
                table_join,
                left_header,
                right_header,
                table_join->getTempDataOnDisk(),
                algorithm.any_take_last_row,
                table_join->legacyJoinSizeLimitsTriggerSpilling() ? 0 : algorithm.max_bytes_before_external_join,
                algorithm.max_threads);
        case PhysicalJoinAlgorithm::PartialMerge:
            return std::make_shared<MergeJoin>(table_join, right_header);
        case PhysicalJoinAlgorithm::FullSortingMerge:
            return std::make_shared<FullSortingMergeJoin>(
                table_join, right_header, algorithm.null_direction, algorithm.parallel_full_sorting_merge);
        case PhysicalJoinAlgorithm::Switching:
            return std::make_shared<JoinSwitcher>(
                table_join, right_header, algorithm.any_take_last_row, algorithm.stats_collecting_params);
        case PhysicalJoinAlgorithm::Constant:
            return std::make_shared<ConstantJoin>(table_join, right_header, algorithm.any_take_last_row);
        case PhysicalJoinAlgorithm::Paste:
            return std::make_shared<PasteJoin>(table_join, right_header);
    }
    UNREACHABLE();
}

JoinPtr createJoinPrototype(const PhysicalJoinDescription & description, SelectedJoinAlgorithm algorithm)
{
    /// The join reserves its hash table from the statistics.
    algorithm.stats_collecting_params.build.disable();
    algorithm.stats_collecting_params.match.disable();
    return createJoin(description, algorithm);
}

}
