#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/QueryPlan/Optimizations/JoinRuntimeFilterPlaces.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Common/Exception.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace QueryPlanOptimizations
{

namespace
{

using Place = JoinRuntimeFilterPlaces::Place;
using PlacesOfJoin = JoinRuntimeFilterPlaces::PlacesOfJoin;

const ActionsDAG * expressionOf(const QueryPlan::Node & node)
{
    if (const auto * filter = typeid_cast<const FilterStep *>(node.step.get()))
        return &filter->getExpression();
    if (const auto * expression = typeid_cast<const ExpressionStep *>(node.step.get()))
        return &expression->getExpression();
    return nullptr;
}

bool isRuntimeFilterOnly(const QueryPlan::Node & node)
{
    const auto * filter = typeid_cast<const FilterStep *>(node.step.get());
    if (!filter)
        return false;

    const auto & dag = filter->getExpression();
    const auto conjuncts = ActionsDAG::extractConjunctionAtoms(&dag.findInOutputs(filter->getFilterColumnName()));
    return std::ranges::all_of(conjuncts, [](const auto * conjunct) { return !findAppliedRuntimeFilters(conjunct).empty(); });
}

bool usesFilter(const QueryPlan::Node & node, const NameSet & filter_keys)
{
    const auto * dag = expressionOf(node);
    return dag
        && std::ranges::any_of(findApplyFilterCalls(*dag), [&](const auto & call) { return filter_keys.contains(String(call.second)); });
}

QueryPlan::Node & findNodeOfStep(QueryPlan::Node & root, const IQueryPlanStep & step)
{
    QueryPlan::Node * result = nullptr;
    Stack stack;
    traverseQueryPlan(stack, root, [&](auto & node)
    {
        if (node.step.get() == &step)
            result = &node;
    });
    if (!result)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The plan has no join step any more to which a runtime filter is added");
    return *result;
}

/// Whether a filter in `filter_node` works on the rows of the place. Other runtime filters can be between them.
bool isAtPlace(const QueryPlan::Node & filter_node, const Place & place)
{
    const auto * below = filter_node.children.front();
    while (below != place.root && isRuntimeFilterOnly(*below))
        below = below->children.front();
    if (below == place.root)
        return true;
    if (!place.source)
        return false;

    /// The filter is in the read when it comes to the source of the read, but not to the rows that the read returns.
    while (below != place.root && expressionOf(*below))
        below = below->children.front();
    return below != place.root && below->step.get() == place.source;
}

/// The read can use the condition of such a filter for `PREWHERE` only when no other filter is between them.
bool isFilterOfRead(const QueryPlan::Node & node)
{
    return typeid_cast<const FilterStep *>(node.step.get()) && node.children.front()->children.empty();
}

bool isInSubtree(const QueryPlan::Node & root, const QueryPlan::Node * searched)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> nodes_to_visit{&root};
    while (!nodes_to_visit.empty())
    {
        const auto * node = nodes_to_visit.back();
        nodes_to_visit.pop_back();
        if (node == searched)
            return true;
        nodes_to_visit.insert(nodes_to_visit.end(), node->children.begin(), node->children.end());
    }
    return false;
}

bool hasPlaceInSubtree(const QueryPlan::Node & root, const PlacesOfJoin & stated)
{
    return std::ranges::any_of(stated.places, [&](const auto & place) { return isInSubtree(root, place.root); });
}

/// Replaces the filter step by an expression that returns the same columns of all rows.
void removeFilter(QueryPlan::Node & node)
{
    auto & filter = typeid_cast<FilterStep &>(*node.step);
    auto & dag = filter.getExpression();
    if (filter.removesFilterColumn())
        std::erase(dag.getOutputs(), &dag.findInOutputs(filter.getFilterColumnName()));
    dag.removeUnusedActions(/*allow_remove_inputs=*/ false, /*allow_constant_folding=*/ false);
    node.step = std::make_unique<ExpressionStep>(filter.getInputHeaders().front(), std::move(dag));
}

class FilterMover
{
public:
    FilterMover(
        const QueryPlanOptimizationSettings & optimization_settings_,
        QueryPlan::Node & root_,
        QueryPlan::Nodes & nodes_,
        const QueryPlan & query_plan,
        JoinRuntimeFilterPlaces & places_)
        : optimization_settings(optimization_settings_)
        , extra_settings(makeExtraSettings(optimization_settings_, query_plan))
        , root(root_)
        , nodes(nodes_)
        , places(places_)
    {
    }

    void run()
    {
        struct Join
        {
            const IQueryPlanStep * step = nullptr;
            PlacesOfJoin * stated = nullptr;
            size_t depth = 0;
            NameSet filter_keys = {};
        };
        VectorWithMemoryTracking<Join> joins;
        UnorderedMapWithMemoryTracking<const QueryPlan::Node *, size_t> depths;

        Stack stack;
        traverseQueryPlan(stack, root,
            [&](auto & node) { depths[&node] = stack.size(); },
            [&](auto & node)
            {
                if (!typeid_cast<const JoinStepLogical *>(node.step.get()))
                    return;
                const auto stated = places.places_of_joins.find(node.step.get());
                if (stated != places.places_of_joins.end())
                    joins.push_back(Join{.step = node.step.get(), .stated = &stated->second});
                else if (!places.only_below_exchanges || hasExchange(*node.children.front()))
                    joins.push_back(Join{.step = node.step.get()});
            });

        /// A filter that went to its place must not be on the way of another one, so the deepest places are first.
        for (auto & join : joins)
        {
            join.depth = join.stated ? 0 : depths.size();
            if (join.stated)
                for (const auto & place : join.stated->places)
                    if (const auto depth = depths.find(place.root); depth != depths.end())
                        join.depth = std::max(join.depth, depth->second);
        }
        std::ranges::stable_sort(joins, std::ranges::greater{}, &Join::depth);

        for (auto & join : joins)
            if (!join.stated || !join.stated->places.empty())
                join.filter_keys = addFilter(*join.step, join.stated);

        for (const auto & join : joins)
        {
            if (join.filter_keys.empty())
                continue;
            auto & node = findNodeOfStep(root, *join.step);
            if (join.stated)
                checkPlaces(node, join.filter_keys, *join.stated, places.only_below_exchanges);
            markRuntimeFiltersCheckingProbedRows(node);
        }

        for (const auto & join : joins)
            if (join.stated)
                places.places_of_joins.erase(join.step);
    }

private:
    /// Returns the keys of the new filters. No keys: the join cannot have a runtime filter.
    NameSet addFilter(const IQueryPlanStep & join, const PlacesOfJoin * stated)
    {
        auto & node = findNodeOfStep(root, join);

        auto settings_of_join = optimization_settings;
        if (stated)
            settings_of_join.join_runtime_filter_min_probe_rows = 0;
        if (!tryAddJoinRuntimeFilter(node, nodes, settings_of_join))
        {
            if (stated)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The join '{}' cannot have a runtime filter: its kind, its algorithm or the types of its keys do not allow it",
                    stated->join_name);
            return {};
        }

        NameSet filter_keys;
        for (auto * build = node.children.back();; build = build->children.front())
        {
            if (auto * build_step = typeid_cast<BuildRuntimeFilterStep *>(build->step.get()))
            {
                filter_keys.insert(build_step->getFilterKey());
                if (stated && places.only_below_exchanges)
                    build_step->setMustBeSent();
            }
            else if (!typeid_cast<const ExpressionStep *>(build->step.get()))
                break;
        }

        moveDown(*node.children.front(), filter_keys, stated);
        return filter_keys;
    }

    /// Moves only the filters with `filter_keys`. The other steps of the plan keep their places.
    void moveDown(QueryPlan::Node & filter_node, const NameSet & filter_keys, const PlacesOfJoin * stated)
    {
        const auto is_place = [&](const QueryPlan::Node * node)
        {
            return stated && std::ranges::any_of(stated->places, [&](const auto & place) { return !place.source && place.root == node; });
        };
        const auto has_come_to_place = [&](const QueryPlan::Node & node)
        {
            return stated
                && std::ranges::any_of(stated->places, [&](const auto & place) { return !place.source && isAtPlace(node, place); });
        };

        struct NodeToVisit
        {
            QueryPlan::Node * node = nullptr;
            bool is_in_task_of_join = false;
        };
        VectorWithMemoryTracking<NodeToVisit> nodes_to_visit{{.node = &filter_node, .is_in_task_of_join = places.only_below_exchanges}};
        while (!nodes_to_visit.empty())
        {
            const auto [node, is_in_task_of_join] = nodes_to_visit.back();
            nodes_to_visit.pop_back();

            /// A filter goes to both inputs of a join and to all inputs of a union. Each of these filters only removes rows that
            /// the join with the filter does not return, so the plan is correct with any part of them.
            const bool is_not_stated = stated && isRuntimeFilterOnly(*node) && usesFilter(*node, filter_keys)
                && !hasPlaceInSubtree(*node, *stated);
            if (is_not_stated && !is_in_task_of_join)
                removeFilter(*node);

            while (isRuntimeFilterOnly(*node) && usesFilter(*node, filter_keys) && !is_place(node->children.front()))
            {
                auto * child = node->children.front();
                /// Two filters at one place are one step: a read finds its key column only in the lowest filter above it.
                /// The filter of a read takes the runtime filter too, so that all conditions can go to `PREWHERE`.
                const bool can_merge_filters
                    = isRuntimeFilterOnly(*child) || (isFilterOfRead(*child) && !has_come_to_place(*node));
                /// The other uses of a shared subplan need the rows that this join does not need.
                const bool is_exchange = dynamic_cast<const LogicalExchangeStep *>(child->step.get()) != nullptr;
                const bool can_go_down = !has_come_to_place(*node) && !typeid_cast<const CommonSubplanStep *>(child->step.get())
                    && !(is_not_stated && is_exchange);
                const bool is_changed = (can_merge_filters && tryMergeFilters(node, nodes, extra_settings))
                    || (can_go_down
                        && (tryMergeExpressions(node, nodes, extra_settings) || tryPushDownFilter(node, nodes, extra_settings)
                            || (!isFilterOfRead(*child) && tryPushFilterBelowFilter(node, nodes))));
                if (!is_changed)
                    break;
                /// The rows that `child` returned come from `node` now.
                moveRootsOfPlaces(child, node);
            }

            const bool are_inputs_in_task = is_in_task_of_join && !dynamic_cast<const LogicalExchangeStep *>(node->step.get());
            for (auto * child : node->children)
                nodes_to_visit.push_back({.node = child, .is_in_task_of_join = are_inputs_in_task});
        }
    }

    void moveRootsOfPlaces(const QueryPlan::Node * from, const QueryPlan::Node * to)
    {
        for (auto & [_, places_of_join] : places.places_of_joins)
            for (auto & place : places_of_join.places)
                if (place.root == from)
                    place.root = to;
    }

    /// With `only_below_exchanges`, the filter can also work in the task of the join: the server that runs the task puts the
    /// filters of the task to their places on its own.
    static void checkPlaces(
        const QueryPlan::Node & join, const NameSet & filter_keys, const PlacesOfJoin & stated, bool only_below_exchanges)
    {
        VectorWithMemoryTracking<UInt8> has_filter(stated.places.size(), 0);
        const QueryPlan::Node * not_stated = nullptr;

        struct NodeToVisit
        {
            const QueryPlan::Node * node = nullptr;
            bool is_in_task_of_join = false;
        };
        VectorWithMemoryTracking<NodeToVisit> nodes_to_visit{{.node = join.children.front(), .is_in_task_of_join = only_below_exchanges}};
        while (!nodes_to_visit.empty())
        {
            const auto [node, is_in_task_of_join] = nodes_to_visit.back();
            nodes_to_visit.pop_back();
            const bool are_inputs_in_task = is_in_task_of_join && !dynamic_cast<const LogicalExchangeStep *>(node->step.get());
            for (const auto * child : node->children)
                nodes_to_visit.push_back({.node = child, .is_in_task_of_join = are_inputs_in_task});

            if (!usesFilter(*node, filter_keys))
                continue;
            bool is_stated = false;
            for (size_t i = 0; i < stated.places.size(); ++i)
            {
                if (isAtPlace(*node, stated.places[i]))
                {
                    has_filter[i] = 1;
                    is_stated = true;
                }
            }
            if (!is_stated && !is_in_task_of_join)
                not_stated = node->children.front();
        }

        for (size_t i = 0; i < stated.places.size(); ++i)
            if (!has_filter[i])
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The runtime filter of the join '{}' cannot get to '{}'", stated.join_name, stated.places[i].name);
        if (not_stated)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The runtime filter of the join '{}' also works above the step {} ({}), which is not one of its places",
                stated.join_name, not_stated->step->getName(), not_stated->step->getStepDescription());
    }

    const QueryPlanOptimizationSettings & optimization_settings;
    const Optimization::ExtraSettings extra_settings;
    QueryPlan::Node & root;
    QueryPlan::Nodes & nodes;
    JoinRuntimeFilterPlaces & places;
};

}

void addJoinRuntimeFilters(
    const QueryPlanOptimizationSettings & optimization_settings,
    QueryPlan::Node & root,
    QueryPlan::Nodes & nodes,
    const QueryPlan & query_plan,
    JoinRuntimeFilterPlaces & places)
{
    /// Without the second setting no exchange carries a filter to the tasks that would apply it.
    const bool is_enabled = optimization_settings.enable_join_runtime_filters
        && (!places.only_below_exchanges || optimization_settings.distributed_plan_join_runtime_filters);
    if (!is_enabled)
    {
        for (const auto & [_, places_of_join] : places.places_of_joins)
            if (!places_of_join.places.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The join '{}' states the places of its runtime filter, which needs the setting `enable_join_runtime_filters`{}",
                    places_of_join.join_name, places.only_below_exchanges ? " and the setting `distributed_plan_join_runtime_filters`" : "");
        places.places_of_joins.clear();
        return;
    }

    FilterMover(optimization_settings, root, nodes, query_plan, places).run();

    if (!places.only_below_exchanges
        && (optimization_settings.enable_join_runtime_filters_index_analysis || optimization_settings.join_seal_gated_reading))
    {
        Stack stack;
        traverseQueryPlan(stack, root, [&](auto &) { collectAppliedJoinRuntimeFilters(stack); });
    }
}

}

}
