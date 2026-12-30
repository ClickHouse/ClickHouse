#include <Storages/MergeTree/PartitionPruner.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace
{

std::optional<PartitionKeyOfNullRows> getNullRows(const KeyDescription & partition_key, const ActionsDAGWithInversionPushDown & filter_dag)
{
    if (!filter_dag.dag || !QueryPlanOptimizations::dagReadsUnspecifiedValueUnderNull(*filter_dag.dag))
        return {};

    PartitionKeyOfNullRows null_rows(partition_key);
    if (!null_rows.exists())
        return {};
    return null_rows;
}

}

PartitionPruner::PartitionPruner(
    const StorageMetadataPtr & metadata,
    const ActionsDAGWithInversionPushDown & filter_dag,
    ContextPtr context,
    bool strict,
    bool skip_analysis,
    bool require_ready_sets)
    : partition_key(MergeTreePartition::adjustPartitionKey(metadata, context))
    , partition_condition(
          filter_dag,
          context,
          partition_key.column_names,
          partition_key.expression,
          true /* single_point */,
          skip_analysis,
          require_ready_sets)
    , null_rows(getNullRows(partition_key, filter_dag))
    , useless((strict && (partition_condition.isRelaxed() || null_rows)) || partition_condition.alwaysUnknownOrTrue())
{
}

bool PartitionPruner::canBePruned(const IMergeTreeDataPart & part) const
{
    if (part.isEmpty())
        return true;

    const auto verdict = checkPartition(part);
    return !verdict.can_match && !(verdict.null_rows_can_match && null_rows->partMayHaveNulls(part.getMinMaxIndex()));
}

bool PartitionPruner::canPartitionBePruned(const IMergeTreeDataPart & part) const
{
    /// The part says nothing about NULLs in the other parts of the partition, which can be on another replica.
    const auto verdict = checkPartition(part);
    return !verdict.can_match && !verdict.null_rows_can_match;
}

PartitionPruner::Verdict PartitionPruner::checkPartition(const IMergeTreeDataPart & part) const
{
    const auto & partition_id = part.info.getPartitionId();
    if (auto it = partition_filter_map.find(partition_id); it != partition_filter_map.end())
        return it->second;

    const auto & partition_value = part.partition.value;
    Verdict verdict{.can_match = mayBeTrue(partition_value)};
    if (null_rows)
    {
        const auto null_rows_value = null_rows->calculate(partition_value);
        verdict.null_rows_can_match = !null_rows_value || mayBeTrue(*null_rows_value);
    }
    partition_filter_map.emplace(partition_id, verdict);

    if (!verdict.can_match && !verdict.null_rows_can_match)
    {
        LOG_TRACE(getLogger("PartitionPruner"), "Partition {} gets pruned",
            part.partition.serializeToString(partition_key.sample_block));
    }

    return verdict;
}

bool PartitionPruner::mayBeTrue(const Row & partition_value) const
{
    std::vector<FieldRef> index_value(partition_value.begin(), partition_value.end());
    for (auto & field : index_value)
    {
        // NULL_LAST
        if (field.isNull())
            field = POSITIVE_INFINITY;
    }

    return partition_condition.mayBeTrueInRange(
        partition_value.size(), index_value.data(), index_value.data(), partition_key.data_types);
}

}
