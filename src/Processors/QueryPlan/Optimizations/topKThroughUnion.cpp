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

#include <limits>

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

struct TopK
{
    const SortingStep & sort;
    size_t max_rows;
    QueryPlan::Nodes & nodes;
    const Optimization::ExtraSettings & settings;
    bool optimize_top_k;

    bool addToRead(QueryPlan & owner, QueryPlan::Node & read_node, const ActionsDAG & keys) const;
    bool push(QueryPlan & plan, QueryPlan::Node * node, ActionsDAG keys, size_t max_branches) const;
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

/// The global top K is contained in the union of the top K rows of each branch.
/// Keep the outer sort and limit, even when every branch gets its own limit.
bool TopK::push(QueryPlan & plan, QueryPlan::Node * node, ActionsDAG keys, size_t max_branches) const
{
    checkStackSize();

    /// The union matches columns by position, but the sort resolves them by name.
    /// Type equality alone ignores time zones, which can affect sort expressions.
    const auto & header = *node->step->getOutputHeader();
    if (hasDuplicatedNames(header))
        return false;
    for (const auto * input : keys.getInputs())
    {
        const auto * column = header.findByName(input->result_name);
        if (!column || column->type->getName() != input->result_type->getName())
            return false;
    }

    /// Translate the sort keys through aliases and type conversions. An expression such as
    /// `rowNumberInAllBlocks` must see the same rows as before the rewrite.
    while (const auto * step = typeid_cast<const ExpressionStep *>(node->step.get()))
    {
        const auto & expression = step->getExpression();
        if (expression.hasArrayJoin() || isSensitiveToEvaluationCount(expression) || dagContainsNonReadySet(expression))
            return false;

        keys = ActionsDAG::merge(expression.clone(), std::move(keys));
        node = node->children.front();
    }

    bool changed = false;
    if (auto * merge = typeid_cast<ReadFromMerge *>(node->step.get()))
    {
        if (!merge->canExpandToUnion())
            return false;

        const auto branches = merge->getChildPlans(/*for_explain=*/false);
        if (branches.size() > max_branches)
            return false;

        for (auto * branch : branches)
            changed |= push(*branch, branch->getRootNode(), keys.clone(), max_branches / branches.size());

        /// Only expand when a new limit needs to be visible to the lazy materialization pass.
        if (changed)
            plan.replaceNodeWithPlan(node, merge->expandToUnion());
    }
    else if (const auto * union_step = typeid_cast<const UnionStep *>(node->step.get()))
    {
        /// Internal unions may need to preserve the order of individual streams.
        if (!union_step->isNarrowingAllowed() || node->children.size() > max_branches)
            return false;

        for (auto * child : node->children)
            changed |= push(plan, child, keys.clone(), max_branches / node->children.size());
    }
    else
        return addToRead(plan, *node, keys);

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

    const auto & header = *read_node->step->getOutputHeader();
    ActionsDAG inputs(header.getColumnsWithTypeAndName());
    ActionsDAG::NodeRawConstPtrs keys;
    for (const auto & column : sort_step->getSortDescription())
        keys.push_back(&inputs.findInOutputs(column.column_name));

    const auto budget = settings.max_limit_for_lazy_materialization;
    const size_t max_branches = budget ? budget / limit : std::numeric_limits<size_t>::max();
    const TopK top_k{*sort_step, limit, nodes, extra_settings, settings.try_use_top_k_optimization};
    top_k.push(plan, read_node, ActionsDAG::cloneSubDAG(keys, /*remove_aliases=*/ true), max_branches);
}

}
