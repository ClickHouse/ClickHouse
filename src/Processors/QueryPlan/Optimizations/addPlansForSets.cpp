#include <memory>
#include <ranges>
#include <Columns/ColumnConst.h>
#include <Columns/FilterDescription.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/BlocksMarshallingStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ExtremesStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromSystemNumbersStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/StorageMemory.h>
#include <Storages/System/StorageSystemOne.h>
#include <Common/typeid_cast.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::QueryPlanOptimizations
{

bool addPlansForSets(const QueryPlanOptimizationSettings & optimization_settings, QueryPlan & root_plan, QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    auto * delayed = typeid_cast<DelayedCreatingSetsStep *>(node.step.get());
    if (!delayed)
        return false;

    auto plans = DelayedCreatingSetsStep::makePlansForSets(std::move(*delayed), optimization_settings);
    node.children.reserve(1 + plans.size());

    SharedHeaders input_headers;
    input_headers.reserve(1 + plans.size());
    input_headers.push_back(node.children.front()->step->getOutputHeader());

    for (const auto & plan : plans)
    {
        input_headers.push_back(plan->getCurrentHeader());
        node.children.push_back(plan->getRootNode());
        auto [add_nodes, add_resources] = QueryPlan::detachNodesAndResources(std::move(*plan));
        nodes.splice(nodes.end(), std::move(add_nodes));
        root_plan.addResources(std::move(add_resources));
    }

    auto creating_sets = std::make_unique<CreatingSetsStep>(std::move(input_headers));
    creating_sets->setStepDescription("Create sets before main query execution");
    node.step = std::move(creating_sets);
    return true;
}

namespace
{

/// Whether no row of `node` is ever read: `node` is an always-false filter or a `LIMIT` that takes no row,
/// below a chain of steps that only pass rows through, or a `UNION` of such inputs. The inputs that are never read
/// are replaced by `ReadNothingStep`, so their sets, materialized CTEs and tables are not needed.
/// A bare `ReadNothingStep` (e.g. of a table with no parts) is not a cut: the query still builds the sets of such
/// a scope, as `EXPLAIN WHATIF` relies on to find a recursive CTE in them. A scope cut before keeps its filter or
/// `LIMIT` above the `ReadNothingStep`, so it is found again.
bool cutAlwaysEmptyInput(QueryPlan::Node * current, QueryPlan::Nodes & nodes)
{
    while (true)
    {
        if (typeid_cast<const UnionStep *>(current->step.get()))
        {
            bool all_empty = true;
            for (auto * child : current->children)
                all_empty &= cutAlwaysEmptyInput(child, nodes);
            return all_empty;
        }

        if (current->children.size() != 1)
            return false;

        bool is_cut = false;
        if (const auto * filter = typeid_cast<const FilterStep *>(current->step.get()))
        {
            const auto * filter_node = filter->getExpression().tryFindInOutputs(filter->getFilterColumnName());
            is_cut = filter_node && filter_node->column && isColumnConst(*filter_node->column)
                && ConstantFilterDescription(*filter_node->column).always_false;
        }
        /// Unless it reads till end (for totals or `exact_rows_before_limit`), `LIMIT 0` reads no row of its input.
        else if (const auto * limit = typeid_cast<const LimitStep *>(current->step.get()))
        {
            if (limit->getLimitWithOffset() != 0 || limit->alwaysReadTillEnd())
                return false;
            is_cut = true;
        }
        else if (!typeid_cast<const ExpressionStep *>(current->step.get())
            && !typeid_cast<const DelayedCreatingSetsStep *>(current->step.get())
            && !typeid_cast<const DelayedMaterializingCTEsStep *>(current->step.get())
            && !typeid_cast<const ExtremesStep *>(current->step.get())
            && !typeid_cast<const BlocksMarshallingStep *>(current->step.get()))
            return false;

        if (!is_cut)
        {
            current = current->children.front();
            continue;
        }

        auto *& input = current->children.front();
        if (canProduceTotals(*input))
            return false;

        if (!typeid_cast<const ReadNothingStep *>(input->step.get()))
        {
            auto & empty_node = nodes.emplace_back();
            empty_node.step = std::make_unique<ReadNothingStep>(input->step->getOutputHeader());
            input = &empty_node;
        }
        return true;
    }
}

}

/// The sets of a `DelayedCreatingSetsStep` are used only below it, and no row reaches the steps above an
/// always-false filter or a `LIMIT` that takes no row, so none of its sets is needed.
void removeSetsOfAlwaysFalseScope(QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    auto * delayed = typeid_cast<DelayedCreatingSetsStep *>(node.step.get());
    if (!delayed || delayed->getSets().empty() || node.children.size() != 1)
        return;

    if (cutAlwaysEmptyInput(node.children.front(), nodes))
        std::ignore = delayed->detachSets();
}

namespace
{

/// Whether `node` is an always-false filter or a `LIMIT` that takes no row, so no row of its input is ever read.
bool isAlwaysEmptyScopeCut(const QueryPlan::Node & node)
{
    if (node.children.size() != 1 || canProduceTotals(*node.children.front()))
        return false;

    if (const auto * filter = typeid_cast<const FilterStep *>(node.step.get()))
    {
        const auto * filter_node = filter->getExpression().tryFindInOutputs(filter->getFilterColumnName());
        return filter_node && filter_node->column && isColumnConst(*filter_node->column)
            && ConstantFilterDescription(*filter_node->column).always_false;
    }

    /// Unless it reads till end (for totals or `exact_rows_before_limit`), `LIMIT 0` reads no row of its input.
    if (const auto * limit = typeid_cast<const LimitStep *>(node.step.get()))
        return limit->getLimitWithOffset() == 0 && !limit->alwaysReadTillEnd();

    return false;
}

/// Whether a step outputs no rows when its inputs have no rows. Other steps can make rows from nothing, e.g. an
/// aggregation without keys or `RIGHT JOIN` with a table of `Join` engine, so the steps above them get rows.
bool isEmptyForEmptyInputs(const QueryPlan::Node & node)
{
    const auto * step = node.step.get();
    if (typeid_cast<const JoinStep *>(step) || typeid_cast<const JoinStepLogical *>(step))
        return node.children.size() == 2;

    return typeid_cast<const ExpressionStep *>(step)
        || typeid_cast<const FilterStep *>(step)
        || typeid_cast<const LimitStep *>(step)
        || typeid_cast<const OffsetStep *>(step)
        || typeid_cast<const LimitByStep *>(step)
        || typeid_cast<const SortingStep *>(step)
        || typeid_cast<const DistinctStep *>(step)
        || typeid_cast<const UnionStep *>(step)
        || typeid_cast<const DelayedCreatingSetsStep *>(step)
        || typeid_cast<const DelayedMaterializingCTEsStep *>(step)
        || typeid_cast<const ExtremesStep *>(step)
        || typeid_cast<const BlocksMarshallingStep *>(step);
}

/// Whether `node` can output rows, considering that no row of the input of an always-false filter or a `LIMIT 0`
/// is read. If it cannot, no row reaches the steps that use the sets of a `DelayedCreatingSetsStep` above it.
bool canProduceRows(const QueryPlan::Node & node)
{
    if (isAlwaysEmptyScopeCut(node))
        return false;

    if (node.children.empty() || !isEmptyForEmptyInputs(node))
        return true;

    return std::ranges::any_of(node.children, [](const QueryPlan::Node * child) { return canProduceRows(*child); });
}

/// Whether the sets of a `DelayedCreatingSetsStep` can be used: some row can reach the steps below it that use them.
bool hasUsedSets(const QueryPlan::Node & node)
{
    const auto * delayed_sets = typeid_cast<const DelayedCreatingSetsStep *>(node.step.get());
    return delayed_sets && !delayed_sets->getSets().empty() && node.children.size() == 1 && canProduceRows(*node.children.front());
}

/// The materialized CTEs read below a `DelayedMaterializingCTEsStep`.
struct ReadsOfMaterializedCTEs
{
    /// Read outside the scopes cut off by an always-false filter or a `LIMIT 0`.
    MaterializedCTESet live;
    /// Read in the scopes that are cut off, or by the sets that are not used.
    MaterializedCTESet cut_off;
    /// A source outside the cut off scopes can read a materialized CTE in a way that is not seen here,
    /// e.g. a remote table, which sends the temporary table of a CTE to the shards.
    bool has_unknown_reads = false;
    /// The roots of the plans of the sets and the CTEs that can be executed, their scopes are cut off as well.
    VectorWithMemoryTracking<QueryPlan::Node *> nested_plan_roots;
};

/// The CTE that the step reads, if it reads the temporary table of a materialized CTE.
MaterializedCTEPtr getReadMaterializedCTE(const IQueryPlanStep & step)
{
    const auto * read_from_memory = typeid_cast<const ReadFromMemoryStorageStep *>(&step);
    if (!read_from_memory)
        return nullptr;

    const auto * memory = typeid_cast<const StorageMemory *>(read_from_memory->getStorage().get());
    return memory ? memory->getMaterializedCTE() : nullptr;
}

/// Collect the materialized CTEs read below `node`, including by the plans of sets and of other materialized CTEs.
/// Not necessarily all of them: they are used only to find the CTEs that are read in the cut off scopes.
void collectCutOffReads(const QueryPlan::Node & node, ReadsOfMaterializedCTEs & reads)
{
    /// The plan of a CTE that is read in a cut off scope can read other CTEs, which are then not needed either,
    /// unless they are read elsewhere.
    if (auto cte = getReadMaterializedCTE(*node.step); cte && reads.cut_off.insert(cte).second && cte->plan && cte->plan->isInitialized())
        collectCutOffReads(*cte->plan->getRootNode(), reads);

    if (const auto * delayed_sets = typeid_cast<const DelayedCreatingSetsStep *>(node.step.get()))
    {
        for (const auto & set : delayed_sets->getSets())
            if (const auto * plan = set->getQueryPlan(); plan && plan->isInitialized())
                collectCutOffReads(*plan->getRootNode(), reads);
    }

    for (const auto * child : node.children)
        collectCutOffReads(*child, reads);
}

void collectLiveReads(const QueryPlan::Node & node, ReadsOfMaterializedCTEs & reads);

void addLiveRead(const MaterializedCTEPtr & cte, ReadsOfMaterializedCTEs & reads)
{
    /// The plan of a CTE that is read can read other CTEs.
    if (reads.live.insert(cte).second && cte->plan && cte->plan->isInitialized())
    {
        reads.nested_plan_roots.push_back(cte->plan->getRootNode());
        collectLiveReads(*cte->plan->getRootNode(), reads);
    }
}

/// Collect the materialized CTEs that can be read below `node`, outside the scopes cut off by an always-false
/// filter or a `LIMIT 0`: by the sources, the plans of the sets that are used, and the plans of these CTEs.
/// The scopes in the plans of the sets and the CTEs are cut off as well (see `cutAlwaysEmptyScopes`), e.g. a CTE read
/// under `LIMIT 0` in the plan of another CTE that is read.
void collectLiveReads(const QueryPlan::Node & node, ReadsOfMaterializedCTEs & reads)
{
    if (reads.has_unknown_reads)
        return;

    if (isAlwaysEmptyScopeCut(node))
    {
        collectCutOffReads(*node.children.front(), reads);
        return;
    }

    const auto * step = node.step.get();
    if (node.children.empty())
    {
        if (auto cte = getReadMaterializedCTE(*step))
            addLiveRead(cte, reads);
        else if (!typeid_cast<const ReadFromMemoryStorageStep *>(step)
            && !typeid_cast<const ReadFromMergeTree *>(step)
            && !typeid_cast<const ReadFromSystemNumbersStep *>(step)
            && !typeid_cast<const ReadFromSystemOneStep *>(step)
            && !typeid_cast<const ReadNothingStep *>(step))
            reads.has_unknown_reads = true;
        return;
    }

    if (const auto * delayed_sets = typeid_cast<const DelayedCreatingSetsStep *>(step))
    {
        /// The sets that are not used are dropped, see `cutAlwaysEmptyScopes`.
        const bool sets_are_used = hasUsedSets(node);
        for (const auto & set : delayed_sets->getSets())
        {
            if (const auto * plan = set->getQueryPlan(); plan && plan->isInitialized())
            {
                if (sets_are_used)
                {
                    reads.nested_plan_roots.push_back(plan->getRootNode());
                    collectLiveReads(*plan->getRootNode(), reads);
                }
                else
                    collectCutOffReads(*plan->getRootNode(), reads);
            }
        }
    }
    else if (typeid_cast<const CreatingSetsStep *>(step) || typeid_cast<const MaterializingCTEsStep *>(step))
    {
        /// The plans of the sets and the CTEs are already attached below these steps.
        reads.has_unknown_reads = true;
        return;
    }

    for (const auto * child : node.children)
        collectLiveReads(*child, reads);
}

/// Replace the input of each always-false filter and `LIMIT 0` below `node` by `ReadNothingStep`,
/// and drop the sets of the `DelayedCreatingSetsStep` that no row reaches.
/// The new nodes are added to `nodes`, or, in the plans of the sets and the CTEs, which own their nodes,
/// the input node is replaced in place.
void cutAlwaysEmptyScopes(QueryPlan::Node & node, QueryPlan::Nodes * nodes)
{
    if (isAlwaysEmptyScopeCut(node))
    {
        auto *& input = node.children.front();
        if (!typeid_cast<const ReadNothingStep *>(input->step.get()))
        {
            auto empty_step = std::make_unique<ReadNothingStep>(input->step->getOutputHeader());
            if (nodes)
            {
                auto & empty_node = nodes->emplace_back();
                empty_node.step = std::move(empty_step);
                input = &empty_node;
            }
            else
            {
                input->step = std::move(empty_step);
                input->children.clear();
            }
        }
        return;
    }

    if (auto * delayed_sets = typeid_cast<DelayedCreatingSetsStep *>(node.step.get());
        delayed_sets && !delayed_sets->getSets().empty() && !hasUsedSets(node))
        std::ignore = delayed_sets->detachSets();

    for (auto * child : node.children)
        cutAlwaysEmptyScopes(*child, nodes);
}

/// Remove `ctes` from the `DelayedMaterializingCTEsStep` of `node` and of the steps below it, which are read only there.
void eraseMaterializedCTEs(QueryPlan::Node & node, const MaterializedCTESet & ctes)
{
    if (auto * delayed = typeid_cast<DelayedMaterializingCTEsStep *>(node.step.get()))
        std::ignore = delayed->eraseCTEs(ctes);

    for (auto * child : node.children)
        eraseMaterializedCTEs(*child, ctes);
}

}

/// The same for the materialized CTEs of a `DelayedMaterializingCTEsStep`: they are read only below it, so a CTE
/// is not calculated when the query discards all rows it reads from the CTE (e.g. `LIMIT 0`), as when it is inlined.
void removeMaterializedCTEsOfAlwaysFalseScope(QueryPlan::Node & node, QueryPlan::Nodes & nodes)
{
    auto * delayed = typeid_cast<DelayedMaterializingCTEsStep *>(node.step.get());
    if (!delayed || !delayed->hasCTEs() || node.children.size() != 1)
        return;

    ReadsOfMaterializedCTEs reads;
    collectLiveReads(*node.children.front(), reads);
    if (reads.has_unknown_reads)
        return;

    /// A CTE that is not seen to be read at all is kept: it may be read in a way that is not seen here.
    /// Also the CTEs of the `DelayedMaterializingCTEsStep` below this one are removed here, as they are read only below
    /// them: e.g. a CTE that is read only by the plan of a CTE of this step, which is removed, while the reads that
    /// are cut off are not seen anymore when that step is visited.
    MaterializedCTESet ctes_to_remove;
    for (const auto & cte : reads.cut_off)
        if (!reads.live.contains(cte))
            ctes_to_remove.insert(cte);

    if (ctes_to_remove.empty())
        return;

    /// The reads of the removed CTEs are in the cut off scopes and the unused sets, they must not be executed
    /// without the CTEs.
    cutAlwaysEmptyScopes(*node.children.front(), &nodes);
    eraseMaterializedCTEs(node, ctes_to_remove);
    for (auto * nested_plan_root : reads.nested_plan_roots)
    {
        cutAlwaysEmptyScopes(*nested_plan_root, nullptr);
        eraseMaterializedCTEs(*nested_plan_root, ctes_to_remove);
    }
}

void removeMaterializedCTEsOfAlwaysFalseScopes(QueryPlan::Node & root, QueryPlan::Nodes & nodes)
{
    VectorWithMemoryTracking<QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();

        removeMaterializedCTEsOfAlwaysFalseScope(*node, nodes);
        for (auto * child : node->children)
            stack.push_back(child);
    }
}

}
