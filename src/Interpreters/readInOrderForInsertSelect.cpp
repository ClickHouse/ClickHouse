#include <Interpreters/readInOrderForInsertSelect.h>

#include <Core/Block.h>
#include <Core/Settings.h>
#include <Core/SortDescription.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InsertDependenciesBuilder.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/optimizeReadInOrder.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageProxy.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool compile_sort_description;
    extern const SettingsUInt64 min_count_to_compile_sort_description;
}

namespace
{

/// Whether the rows in the order of the sorting key come partition by partition: every expression of the partition key
/// is the first expression of the sorting key or a monotonic function of it, like in
/// `PARTITION BY toYYYYMM(time) ORDER BY (time, user)`.
/// Otherwise, like in `PARTITION BY toYYYYMM(time) ORDER BY (user, time)`, a block of rows in the order of the sorting key
/// has rows of many partitions and is split into many small parts.
bool isPartitionKeyMonotonicInSortingKey(const StorageInMemoryMetadata & metadata)
{
    if (!metadata.hasPartitionKey())
        return true;

    const auto & sorting_key = metadata.getSortingKey();
    const auto & partition_key = metadata.getPartitionKey();
    const auto & partition_key_dag = partition_key.expression->getActionsDAG();

    const auto * first_sorting_node = sorting_key.expression->getActionsDAG().tryFindInOutputs(sorting_key.column_names.front());
    if (!first_sorting_node)
        return false;

    /// A function is matched only if it is monotonic on the whole range of its argument.
    const auto matches = matchTrees({first_sorting_node}, partition_key_dag);
    for (const auto & name : partition_key.column_names)
    {
        const auto * partition_node = partition_key_dag.tryFindInOutputs(name);
        if (!partition_node)
            return false;

        /// A constant.
        if (partition_node->column)
            continue;

        const auto it = matches.find(partition_node);
        if (it == matches.end() || it->second.node != first_sorting_node)
            return false;
    }

    return true;
}

struct SortingOverSelect
{
    /// Calculates the columns of `description` that are not columns of the `SELECT`, and appends them to its columns.
    std::optional<ActionsDAG> expression;
    SortDescription description;
};

/// The order in which the table sorts the rows of a part, expressed over the columns of the `SELECT`:
/// they are the columns of `insert_header` by position, before the conversion to its types.
std::optional<SortingOverSelect> getSortingKeyOverSelect(
    const Block & select_header, const Block & insert_header, const KeyDescription & sorting_key, const Settings & settings)
{
    /// The query fails later, when the columns are converted.
    if (select_header.columns() != insert_header.columns())
        return {};

    const auto & sorting_key_dag = sorting_key.expression->getActionsDAG();

    ActionsDAG dag(select_header.getColumnsWithTypeAndName());
    const ActionsDAG::NodeRawConstPtrs select_nodes = dag.getOutputs();

    /// The columns of the table that the sorting key is calculated from, under their names in the table.
    ActionsDAG::NodeRawConstPtrs table_nodes;
    table_nodes.reserve(sorting_key_dag.getInputs().size());
    for (const auto * input : sorting_key_dag.getInputs())
    {
        /// A column that is not inserted gets a default value, which is calculated after the `SELECT`.
        if (!insert_header.has(input->result_name))
            return {};

        /// The values are converted after the `SELECT` as well, and a conversion does not have to keep their order
        /// (it also replaces `NULL` with a default value, see `insert_null_as_default`).
        const size_t position = insert_header.getPositionByName(input->result_name);
        const auto & select_type = select_header.getByPosition(position).type;
        if (!select_type->equals(*insert_header.getByPosition(position).type) || !select_type->equals(*input->result_type))
            return {};

        const auto * node = select_nodes[position];
        if (node->result_name != input->result_name)
            node = &dag.addAlias(*node, input->result_name);
        table_nodes.push_back(node);
    }

    /// The inputs of the sorting key are bound to these outputs by name.
    dag.getOutputs() = std::move(table_nodes);
    dag.mergeInplace(sorting_key_dag.clone());

    SortingOverSelect result;
    result.description.compile_sort_description = settings[Setting::compile_sort_description];
    result.description.min_count_to_compile_sort_description = settings[Setting::min_count_to_compile_sort_description];
    result.description.reserve(sorting_key.column_names.size());

    ActionsDAG::NodeRawConstPtrs outputs = select_nodes;
    for (size_t i = 0; i < sorting_key.column_names.size(); ++i)
    {
        const auto * node = dag.tryFindInOutputs(sorting_key.column_names[i]);
        if (!node)
            return {};

        String name;
        const auto select_node = std::ranges::find(select_nodes, skipAliases(node));
        if (select_node != select_nodes.end()
            && select_header.getPositionByName((*select_node)->result_name) == static_cast<size_t>(select_node - select_nodes.begin()))
        {
            /// A column of the `SELECT` as it is.
            name = (*select_node)->result_name;
        }
        else
        {
            name = "__sorting_key_" + toString(i);
            while (select_header.has(name))
                name += '_';
            outputs.push_back(&dag.addAlias(*node, name));
        }

        /// The same as in `MergeTreeDataWriter::writeTempPart`, which checks whether a block is already sorted.
        const bool is_reverse = !sorting_key.reverse_flags.empty() && sorting_key.reverse_flags[i];
        result.description.emplace_back(name, is_reverse ? -1 : 1, 1);
    }

    if (outputs.size() > select_nodes.size())
    {
        dag.getOutputs() = std::move(outputs);
        dag.removeUnusedActions(/*allow_remove_inputs=*/ false);
        result.expression = std::move(dag);
    }

    return result;
}

}

bool tryReadInOrderForInsertSelect(
    QueryPlan & select_plan,
    const QueryPlanOptimizationSettings & optimization_settings,
    const Block & insert_header,
    const StoragePtr & table,
    const StorageMetadataPtr & metadata_snapshot,
    const ContextPtr & context)
{
    /// Not `IStorage::isMergeTree`, which is also true for a table that only forwards the rows to a `MergeTree` table.
    if (!castStorage<MergeTreeData>(table, DeferredTable::Load) || !metadata_snapshot->hasSortingKey())
        return false;

    if (!isPartitionKeyMonotonicInSortingKey(*metadata_snapshot))
        return false;

    /// Rows with equal sorting keys that are read from different parts come in the order in which their streams are merged,
    /// while a single stream that is not read in order has them in the order of the parts, that is, of their insertion.
    if (InsertDependenciesBuilder::insertReachesSerialDestination(table, context, /*preserve_input_order=*/ true))
        return false;

    auto sorting = getSortingKeyOverSelect(
        *select_plan.getCurrentHeader(), insert_header, metadata_snapshot->getSortingKey(), context->getSettingsRef());
    if (!sorting)
        return false;

    return QueryPlanOptimizations::tryReadInOrderOfSortDescription(
        select_plan, std::move(sorting->expression), sorting->description, context->getSettingsRef(), optimization_settings);
}

}
