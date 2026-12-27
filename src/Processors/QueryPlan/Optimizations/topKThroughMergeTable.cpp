#include <Core/SortDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/StorageMerge.h>
#include <Common/typeid_cast.h>

namespace DB::QueryPlanOptimizations
{

bool addTopKToRead(QueryPlan & plan, QueryPlan::Node & read_node, const ActionsDAG & keys, const SortingStep & sort, size_t max_rows)
{
    auto * reading = typeid_cast<ReadFromMergeTree *>(read_node.step.get());
    if (!reading || !canUseLazyMaterializationForReadingStep(reading))
        return false;

    /// The sort finds its columns by name.
    static constexpr std::string_view key_name_prefix = "__top_k_key_";
    auto get_key_name = [](size_t i) { return fmt::format("{}{}", key_name_prefix, i); };
    const auto header = reading->getOutputHeader();
    if (header->getNameSet().size() != header->columns()
        || std::ranges::any_of(*header, [](const auto & column) { return column.name.starts_with(key_name_prefix); }))
        return false;

    SortDescription description;
    NameSet key_columns;
    ActionsDAG::NodeRawConstPtrs computed_keys;
    for (size_t i = 0; i < sort.getSortDescription().size(); ++i)
    {
        const auto * key = keys.getOutputs()[i];
        while (key->type == ActionsDAG::ActionType::ALIAS
            || (key->type == ActionsDAG::ActionType::FUNCTION && key->function_base->getName() == "materialize"))
            key = key->children.front();

        /// The same for all rows of the table, e.g. `_table` or the default of a column that the table does not have.
        if (key->type == ActionsDAG::ActionType::COLUMN)
            continue;

        auto & sort_column = description.emplace_back(sort.getSortDescription()[i]);
        if (key->type == ActionsDAG::ActionType::INPUT)
        {
            sort_column.column_name = key->result_name;
            key_columns.insert(key->result_name);
        }
        else
        {
            sort_column.column_name = get_key_name(computed_keys.size());
            computed_keys.push_back(key);
        }
    }

    auto add_keys_dag = ActionsDAG::cloneSubDAG(computed_keys, /*remove_aliases=*/ true);
    key_columns.insert_range(add_keys_dag.getRequiredColumnsNames());

    Names lazy_columns;
    for (const auto & column : reading->getAllColumnNames())
        if (!key_columns.contains(column))
            lazy_columns.push_back(column);
    if (!isLazyReadWorthwhile(*reading, lazy_columns, max_rows))
        return false;

    /// The top-n goes below the expressions that convert the columns of the table to the columns of the `Merge` table: above them
    /// the read does not see that a sort key is its own column, and every column would be read to be converted.
    auto * const root = plan.getRootNode();
    plan.replaceRootNode(&read_node);

    if (!computed_keys.empty())
    {
        const auto key_inputs = add_keys_dag.getInputs();
        ActionsDAG::NodeRawConstPtrs outputs;
        for (const auto & column : *header)
        {
            const auto it = std::ranges::find(key_inputs, column.name, &ActionsDAG::Node::result_name);
            outputs.push_back(it != key_inputs.end() ? *it : &add_keys_dag.addInput(column));
        }
        for (size_t i = 0; i < computed_keys.size(); ++i)
            outputs.push_back(&add_keys_dag.addAlias(*add_keys_dag.getOutputs()[i], get_key_name(i)));
        add_keys_dag.getOutputs() = std::move(outputs);

        auto add_keys_step = std::make_unique<ExpressionStep>(header, std::move(add_keys_dag));
        add_keys_step->setStepDescription("Compute sort keys for the top-n of the table");
        plan.addStep(std::move(add_keys_step));
    }

    /// Without a key any `max_rows` rows of the table will do.
    if (!description.empty())
    {
        auto sorting_step = std::make_unique<SortingStep>(plan.getCurrentHeader(), std::move(description), max_rows, sort.getSettings());
        sorting_step->setStepDescription("Sorting for the top-n of the table");
        plan.addStep(std::move(sorting_step));
    }
    plan.addStep(std::make_unique<LimitStep>(plan.getCurrentHeader(), max_rows, /*offset_=*/ 0));

    if (!computed_keys.empty())
    {
        const auto header_with_keys = plan.getCurrentHeader();
        ActionsDAG remove_keys_dag(header_with_keys->getColumnsWithTypeAndName());
        remove_keys_dag.getOutputs().resize(header->columns());
        auto remove_keys_step = std::make_unique<ExpressionStep>(header_with_keys, std::move(remove_keys_dag));
        remove_keys_step->setStepDescription("Remove sort keys of the top-n of the table");
        plan.addStep(std::move(remove_keys_step));
    }

    if (&read_node != root)
    {
        auto * last_expression = root;
        while (last_expression->children.front() != &read_node)
            last_expression = last_expression->children.front();
        last_expression->children.front() = plan.getRootNode();
        plan.replaceRootNode(root);
    }
    return true;
}

/// The top-n of a `Merge` table is among the top-n of its tables. A table which keeps only its top-n reads the columns which
/// are not sort keys lazily, for these rows only.
///
/// This runs after `optimizeReadInOrder`: a sort which is still a full one does not read the tables in order.
void pushTopKIntoMergeTable(QueryPlan::Node & node, size_t max_rows_of_all_tables)
{
    const auto * limit_step = typeid_cast<const LimitStep *>(node.step.get());
    if (!limit_step || node.children.size() != 1)
        return;

    /// `WITH TIES` needs all rows equal to the last one, `WITH TOTALS` and `exact_rows_before_limit` need all rows.
    if (limit_step->withTies() || limit_step->alwaysReadTillEnd())
        return;

    const size_t limit = limit_step->getLimitForSorting();
    if (limit == 0)
        return;

    const auto * sort_node = node.children.front();
    const auto * sort_step = typeid_cast<const SortingStep *>(sort_node->step.get());
    if (!sort_step || sort_node->children.size() != 1)
        return;

    if (sort_step->getType() != SortingStep::Type::Full || sort_step->hasPartitions() || sort_step->hasLimitByHint())
        return;

    /// `max_rows_to_sort` and `max_bytes_to_sort` are for the rows of all tables together.
    if (sort_step->getSettings().size_limits.hasLimits())
        return;

    auto * read_node = sort_node->children.front();
    const auto * source_node = read_node;
    while (typeid_cast<const ExpressionStep *>(source_node->step.get()))
        source_node = source_node->children.front();
    auto * merge = typeid_cast<ReadFromMerge *>(source_node->step.get());
    if (!merge)
        return;

    /// The sort keys are computed from the columns of the read.
    const auto expressions = mergeExpressionsAboveLimit(read_node);
    if (!expressions)
        return;

    ActionsDAG::NodeRawConstPtrs keys;
    for (const auto & sort_column : sort_step->getSortDescription())
        keys.push_back(&expressions->findInOutputs(sort_column.column_name));

    merge->pushTopK(ActionsDAG::cloneSubDAG(keys, /*remove_aliases=*/ true), *sort_step, limit, max_rows_of_all_tables);
}

}
