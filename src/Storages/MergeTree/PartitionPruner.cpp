#include <Storages/MergeTree/PartitionPruner.h>

#include <Storages/MergeTree/MergeTreeIndexAnalyzerNames.h>
#include <Common/logger_useful.h>

namespace DB
{

PartitionPruner::PartitionPruner(
    const StorageMetadataPtr & metadata,
    const ActionsDAGWithInversionPushDown & filter_dag,
    ContextPtr context,
    bool strict,
    bool skip_analysis,
    bool require_ready_sets)
    : partition_key(MergeTreePartition::adjustPartitionKey(metadata, context))
    /// Match the partition key not only by the original names of its expressions but also by the
    /// names the same expressions get after the query's rewrite passes, otherwise a rewritten
    /// filter expression does not match an expression partition key (issue #103128). The alternative
    /// form is not computed when there is no filter to analyze.
    , partition_condition(
          filter_dag,
          context,
          partition_key.column_names,
          partition_key.expression,
          true /* single_point */,
          skip_analysis,
          require_ready_sets,
          /* require_ready_sets_for_not_in_ = */ false,
          /* preserve_direct_comparisons_ = */ false,
          (skip_analysis || !filter_dag.predicate) ? nullptr : getAlternativeKeyExpression(partition_key, metadata->getColumns(), filter_dag.predicate, context))
    , useless((strict && partition_condition.isRelaxed()) || partition_condition.alwaysUnknownOrTrue())
{
}

bool PartitionPruner::canBePruned(const IMergeTreeDataPart & part) const
{
    if (part.isEmpty())
        return true;

    return canPartitionBePruned(part);
}

bool PartitionPruner::canPartitionBePruned(const IMergeTreeDataPart & part) const
{
    const auto & partition_id = part.info.getPartitionId();
    bool is_valid = false;

    if (auto it = partition_filter_map.find(partition_id); it != partition_filter_map.end())
    {
        is_valid = it->second;
    }
    else
    {
        const auto & partition_value = part.partition.value;
        std::vector<FieldRef> index_value(partition_value.begin(), partition_value.end());
        for (auto & field : index_value)
        {
            // NULL_LAST
            if (field.isNull())
                field = POSITIVE_INFINITY;
        }

        is_valid = partition_condition.mayBeTrueInRange(
            partition_value.size(), index_value.data(), index_value.data(), partition_key.data_types);
        partition_filter_map.emplace(partition_id, is_valid);

        if (!is_valid)
        {
            LOG_TRACE(getLogger("PartitionPruner"), "Partition {} gets pruned",
                part.partition.serializeToString(partition_key.sample_block));
        }
    }

    return !is_valid;
}

}
