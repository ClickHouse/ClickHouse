#include <Core/SortDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Storages/StorageMerge.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <base/unit.h>

namespace DB::QueryPlanOptimizations
{

namespace
{

bool isLazyReadWorthwhile(const ReadFromMergeTree & reading, const Names & lazy_columns, size_t max_rows)
{
    /// A selective filter saves the same reads, and its selectivity is not known here.
    if (reading.getPrewhereInfo() || reading.getRowLevelFilter() || reading.isQueryWithFinal())
        return false;

    size_t marks = 0;
    for (const auto & part : reading.getParts())
    {
        /// A lazy read makes many small requests, which can be slower than one large request.
        if (part.data_part->isStoredOnRemoteDisk())
            return false;
        marks += part.getMarksCount();
    }

    /// The rows can all be in different granules. Checked before the sizes of the columns, which a part can have to calculate first.
    if (marks <= max_rows)
        return false;

    double lazy_bytes = 0;
    for (const auto & part : reading.getParts())
    {
        size_t part_bytes = 0;
        for (const auto & column : lazy_columns)
            part_bytes += part.data_part->getColumnSize(column).data_uncompressed;
        if (part_bytes)
            lazy_bytes += static_cast<double>(part_bytes) * static_cast<double>(part.getMarksCount()) / static_cast<double>(part.data_part->getMarksCount());
    }

    /// Measured with 4 to 32 threads: reading a granule on its own costs up to as much as reading 1 MiB more, and the additional
    /// steps of the plan cost up to as much as reading 64 MiB.
    static constexpr double granule_overhead_bytes = 1_MiB;
    static constexpr double plan_overhead_bytes = 64_MiB;
    const double granule_bytes = lazy_bytes / static_cast<double>(marks) + granule_overhead_bytes;
    return static_cast<double>(max_rows) * granule_bytes + plan_overhead_bytes < lazy_bytes;
}

/// Combine branch conversions and sort expressions. Stop at steps that can change the row count.
std::optional<ActionsDAG> mergeExpressionsAboveLimit(QueryPlan::Node *& node)
{
    ActionsDAG result(node->step->getOutputHeader()->getColumnsWithTypeAndName());
    while (const auto * expression_step = typeid_cast<const ExpressionStep *>(node->step.get()))
    {
        /// E.g. `rowNumberInAllBlocks` gives other values above a limit, where it gets fewer rows.
        const auto & expression = expression_step->getExpression();
        if (expression.hasArrayJoin() || isSensitiveToEvaluationCount(expression) || dagContainsNonReadySet(expression))
            return {};

        result = ActionsDAG::merge(expression.clone(), std::move(result));
        node = node->children.front();
    }
    return result;
}

struct TopK
{
    const SortingStep & sort;
    size_t max_rows;
    QueryPlan::Nodes & nodes;
    const Optimization::ExtraSettings & settings;
    bool optimize_top_k;

    bool addToRead(QueryPlan & owner, QueryPlan::Node & read_node, const ActionsDAG & keys) const;
    bool pushToBranch(QueryPlan & plan, QueryPlan::Node * child, const ActionsDAG & keys, size_t row_budget) const;
    bool pushThroughUnion(QueryPlan & plan, QueryPlan::Node & node, const ActionsDAG & keys, size_t row_budget) const;
};

bool TopK::addToRead(QueryPlan & owner, QueryPlan::Node & read_node, const ActionsDAG & keys) const
{
    auto * reading = typeid_cast<ReadFromMergeTree *>(read_node.step.get());
    if (!reading || reading->getInputOrder() || reading->isParallelReadingFromReplicas() || !canUseLazyMaterializationForReadingStep(reading))
        return false;

    /// The sort finds its columns by name.
    static constexpr std::string_view key_name_prefix = "__top_k_key_";
    auto get_key_name = [](size_t i) { return fmt::format("{}{}", key_name_prefix, i); };
    const auto header = reading->getOutputHeader();
    if (hasDuplicatedNames(*header) || std::ranges::any_of(*header, [](const auto & column) { return column.name.starts_with(key_name_prefix); }))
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

    /// Sort below the branch's converting expressions. Computing only the keys here lets the read
    /// defer the remaining columns even when the union converts their types.
    QueryPlan plan;
    plan.addStep(std::move(read_node.step));

    if (!computed_keys.empty())
    {
        add_keys_dag.appendInputsForUnusedColumns(*header);
        auto outputs = add_keys_dag.getInputs();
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

    if (optimize_top_k)
        tryOptimizeTopK(plan.getRootNode(), nodes, settings);

    /// Restoring the original header also drops any temporary sort keys.
    owner.replaceNodeWithPlan(&read_node, std::move(plan), header);
    return true;
}

bool TopK::pushToBranch(QueryPlan & plan, QueryPlan::Node * child, const ActionsDAG & keys, size_t row_budget) const
{
    /// Type equality alone ignores time zones, which can affect sort expressions.
    const auto & header = *child->step->getOutputHeader();
    if (hasDuplicatedNames(header))
        return false;
    for (const auto * input : keys.getInputs())
    {
        const auto * column = header.findByName(input->result_name);
        if (!column || column->type->getName() != input->result_type->getName())
            return false;
    }

    auto expressions = mergeExpressionsAboveLimit(child);
    if (!expressions)
        return false;

    const auto child_keys = ActionsDAG::merge(std::move(*expressions), keys.clone());
    if (typeid_cast<ReadFromMergeTree *>(child->step.get()))
        return addToRead(plan, *child, child_keys);
    return pushThroughUnion(plan, *child, child_keys, row_budget);
}

/// A row outside the top K of its branch cannot be needed in the global top K. Keep the outer
/// sort and limit to combine branches, including any for which reading all rows is cheaper.
bool TopK::pushThroughUnion(QueryPlan & plan, QueryPlan::Node & node, const ActionsDAG & keys, size_t row_budget) const
{
    checkStackSize();

    auto * merge = typeid_cast<ReadFromMerge *>(node.step.get());
    const auto * union_step = typeid_cast<const UnionStep *>(node.step.get());
    /// Internal unions may need to preserve the order of individual streams.
    if (merge)
    {
        if (!merge->canExpandToUnion())
            return false;
    }
    else if (!union_step || !union_step->isNarrowingAllowed())
        return false;

    const auto branches = merge ? merge->getChildPlans(/*for_explain=*/false) : QueryPlanRawPtrs{};
    const size_t count = merge ? branches.size() : node.children.size();
    if (!count || (row_budget && count > row_budget / max_rows))
        return false;

    bool changed = false;
    if (merge)
    {
        for (auto * branch : branches)
            changed |= pushToBranch(*branch, branch->getRootNode(), keys, row_budget / count);
    }
    else
    {
        for (auto * child : node.children)
            changed |= pushToBranch(plan, child, keys, row_budget / count);
    }

    /// Expose the new limits to the normal lazy materialization pass. Leave an unmodified
    /// `Merge` alone so queries that do not benefit keep their original pipeline.
    if (changed && merge)
        plan.replaceNodeWithPlan(&node, merge->expandToUnion());
    return changed;
}

}

void pushTopKThroughUnion(
    QueryPlan::Node & node,
    QueryPlan & plan,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & settings,
    const Optimization::ExtraSettings & extra_settings)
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
    if (!typeid_cast<const UnionStep *>(source_node->step.get()) && !typeid_cast<const ReadFromMerge *>(source_node->step.get()))
        return;

    /// The sort keys are computed from the columns of the read.
    const auto expressions = mergeExpressionsAboveLimit(read_node);
    if (!expressions)
        return;

    ActionsDAG::NodeRawConstPtrs keys;
    for (const auto & sort_column : sort_step->getSortDescription())
        keys.push_back(&expressions->findInOutputs(sort_column.column_name));

    const TopK top_k{*sort_step, limit, nodes, extra_settings, settings.try_use_top_k_optimization};
    top_k.pushThroughUnion(plan, *read_node, ActionsDAG::cloneSubDAG(keys, /*remove_aliases=*/ true), settings.max_limit_for_lazy_materialization);
}

}
