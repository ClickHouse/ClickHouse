#include <Common/checkStackSize.h>
#include <Common/iota.h>
#include <Common/logger_useful.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/safe_cast.h>

#include <Core/Joins.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/IDataType.h>

#include <Functions/FunctionsMiscellaneous.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Interpreters/Context.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/MergeJoin.h>

#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsUtils.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/joinOrder.h>
#include <Processors/QueryPlan/Optimizations/joinOrderAlgorithms.h>
#include <Processors/QueryPlan/Optimizations/joinOrderCommon.h>
#include <Processors/QueryPlan/Optimizations/optimizeReadInOrder.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/PartsSplitter.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/SelectQueryInfo.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <ranges>
#include <stack>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <base/types.h>
#include <Common/StackWithMemoryTracking.h>

namespace ProfileEvents
{
    extern const Event JoinOptimizeMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsBool use_hash_table_stats_for_join_reordering;
}

namespace QueryPlanOptimizations
{

struct RuntimeHashStatisticsContext
{
    /// `HashTablesStatistics` keys identify a specific hash table BUILT from a subtree AND
    /// keyed by specific columns — both pieces are needed: the same right-side subtree
    /// joined on `t2.a` and joined on `t2.b` produces two physically different hash tables
    /// with different sizes/NDVs, so they must NOT share a cache entry. The key encoding is:
    ///     cache_keys[N]  =  raw_hashes[N]  XOR  <per-side contribution of N's parent join>
    /// where the contribution hashes the parent join's equi-key columns on the side N sits on.
    /// Populated for every node by `calculateHashTableCacheKeys`; mutated during join reorder
    /// to reflect the post-reorder parent of each node.
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> cache_keys;
    /// Bottom-up hash of the subtree rooted at the node — does NOT include any parent-join
    /// contribution, so it identifies "what data" but not "what hash table keyed how". Used
    /// by join-reorder code in `chooseJoinOrder` to derive cache keys for sub-join nodes
    /// built during reorder, where the post-reorder parent's contribution differs from
    /// whatever was originally stamped into `cache_keys` during the pre-reorder walk.
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UInt64> raw_hashes;
    StatsCollectingParams params;
    bool runtime_filters_enabled = false;

    RuntimeHashStatisticsContext(const QueryPlanOptimizationSettings & optimization_settings, const QueryPlan::Node & root_node)
        : params{
            /*key_=*/0,
            /*enable=*/ optimization_settings.collect_hash_table_stats_during_joins,
            optimization_settings.max_entries_for_hash_table_stats,
            optimization_settings.max_size_to_preallocate_for_joins}
        , runtime_filters_enabled(optimization_settings.enable_join_runtime_filters)
    {
        if (optimization_settings.collect_hash_table_stats_during_joins)
        {
            calculateHashTableCacheKeys(root_node, cache_keys, raw_hashes);
        }
    }

    UInt64 getCachedKey(const QueryPlan::Node * node)
    {
        /// A sub-plan without a raw hash has no `HashTablesStatistics` entry, see `calculateHashTableCacheKeys`.
        if (!getRawHash(node))
            return 0;
        if (auto it = cache_keys.find(node); it != cache_keys.end())
            return it->second;
        return 0;
    }

    UInt64 getRawHash(const QueryPlan::Node * node) const
    {
        if (auto it = raw_hashes.find(node); it != raw_hashes.end())
            return it->second;
        return 0;
    }

    /// Runtime filters of other joins reduce a build, so a query without them reads and writes its own entries.
    [[nodiscard]] UInt64 getStatisticsKey(UInt64 cache_key) const
    {
        if (!cache_key || runtime_filters_enabled)
            return cache_key;
        SipHash hash;
        hash.update(cache_key);
        hash.update(std::string_view("without join runtime filters"));
        return hash.get64();
    }

    std::optional<size_t> getCachedHint(const QueryPlan::Node * node)
    {
        if (auto cache_key = getCachedKey(node))
        {
            auto & hash_table_stats = getHashTablesStatistics<HashJoinEntry>();
            if (auto hint = hash_table_stats.getSizeHint(params.setKey(getStatisticsKey(cache_key))))
                return hint->source_rows;
        }
        return {};
    }

    /// Mirror what `calculateHashTableCacheKeys` would have produced for an equivalent join in
    /// the original tree, but for `new_node` that the join-reorder pass is emitting on top of
    /// `left_child_node` and `right_child_node` (which can themselves be original leaves or
    /// sub-joins built earlier in the same reorder loop). Returns the derived right-side key,
    /// suitable for `JoinStepLogical::setRightHashTableCacheKey`.
    ///
    /// Each child's final cache key combines its parent-independent subtree hash with the
    /// parent join's per-side contribution (see `cache_keys` doc above for why both are
    /// needed). We start from `raw_hashes[child]` rather than the previously-xored value in
    /// `cache_keys[child]`, because under reorder the new parent's contribution can differ
    /// from the original tree's parent contribution that was stamped into `cache_keys`.
    struct DerivedJoinCacheKeys
    {
        UInt64 right_key = 0;
        UInt64 output_key = 0;
    };

    DerivedJoinCacheKeys deriveCacheKeysForNewJoin(
        const QueryPlan::Node * left_child_node,
        const QueryPlan::Node * right_child_node,
        const QueryPlan::Node & new_node,
        const JoinStepLogical & join_step)
    {
        if (cache_keys.empty())
            return {};

        UInt64 raw_left = getRawHash(left_child_node);
        UInt64 raw_right = getRawHash(right_child_node);
        /// A child without a raw hash gets no key, and neither does a join above it.
        UInt64 left_key = raw_left ? raw_left ^ calculateJoinStepCacheKeyContribution(join_step, JoinTableSide::Left) : 0;
        UInt64 right_key = raw_right ? raw_right ^ calculateJoinStepCacheKeyContribution(join_step, JoinTableSide::Right) : 0;

        /// Update cache_keys to reflect the new parent for these children (in case any
        /// downstream code reads them back via getCachedKey).
        cache_keys[left_child_node] = left_key;
        cache_keys[right_child_node] = right_key;

        /// Record this join's own raw hash so any outer reorder iteration can derive its key
        /// the same way; cache_keys gets the same value initially and may later be xored when
        /// new_node becomes a child of yet another reorder-built join.
        SipHash node_hash;
        node_hash.update(left_key);
        node_hash.update(right_key);
        UInt64 raw_new = left_key && right_key ? node_hash.get64() : 0;
        raw_hashes[&new_node] = raw_new;
        cache_keys[&new_node] = raw_new;

        /// Derive a key for the join output stats that takes the kind, strictness
        /// and non-equi conditions into account, in addition to the equi conditions
        /// covered by `calculateJoinStepCacheKeyContribution`.
        SipHash output_hash;
        output_hash.update(raw_new);
        const auto & join_operator = join_step.getJoinOperator();
        output_hash.update(join_operator.kind);
        output_hash.update(join_operator.strictness);
        for (const auto & condition : join_operator.expression)
        {
            if (condition.isFunction(JoinConditionOperator::Equals) || condition.isFunction(JoinConditionOperator::NullSafeEquals))
                continue;
            condition.getNode()->updateHash(output_hash);
        }

        return {getStatisticsKey(right_key), raw_new ? output_hash.get64() : 0};
    }
};

bool convertLogicalJoinToPhysical(
    QueryPlan::Node & node,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & optimization_settings)
{
    bool keep_logical = optimization_settings.keep_logical_steps;
    /// Distributed plan keeps logical joins steps. They are converted to physical steps afterwards, when plan fragment is executed by a worker.
    keep_logical |= optimization_settings.make_distributed_plan;
    if (keep_logical)
        return false;
    if (!typeid_cast<JoinStepLogical *>(node.step.get()))
        return false;
    if (node.children.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "JoinStepLogical should have exactly 2 children, but has {}", node.children.size());

    JoinStepLogical::buildPhysicalJoin(node, optimization_settings, nodes);

    return true;
}

struct QueryGraphBuilder
{
    JoinExpressionActions expression_actions;

    VectorWithMemoryTracking<RelationStats> relation_stats;
    VectorWithMemoryTracking<QueryPlan::Node *> inputs;

    VectorWithMemoryTracking<JoinActionRef> join_edges;
    /// See QueryGraph::edge_conflict_ops
    VectorWithMemoryTracking<size_t> join_edge_ops;
    /// See QueryGraph::edge_above_conflict_op
    VectorWithMemoryTracking<UInt8> join_edge_above_op;

    /// Outer joined relation should be joined after all other relations involved in its join expressions.
    /// It is joined with specified join kind.
    /// The `join_kinds` maps (join relation index) -> (set of relations it depends on, join kind)
    UnorderedMapWithMemoryTracking<size_t, std::pair<BitSet, JoinKind>> join_kinds;
    UnorderedMapWithMemoryTracking<size_t, ActionsDAG::NodeRawConstPtrs> type_changes;
    /// ON-clause predicates of outer joins, see QueryGraph::outer_join_conditions
    UnorderedMapWithMemoryTracking<JoinActionRef, BitSet> outer_join_conditions;
    /// See QueryGraph::null_supplying_subtree_relations and QueryGraph::requires_conflict_detector
    BitSet null_supplying_subtree_relations;
    bool requires_conflict_detector = false;
    /// See QueryGraph::cross_product_links
    VectorWithMemoryTracking<std::pair<BitSet, BitSet>> cross_product_links;

    /// Whether the disjunction push-down already ran on the joins this graph was built from. Reordering
    /// rebuilds the join steps, and a fresh step would let the push-down run a second time and add the
    /// same partial predicate again - a filter the read already applies through PREWHERE. Only a plan
    /// that is optimized more than once reaches that state (the parallel-replicas plan-based path does).
    bool disjunctions_optimization_applied = false;

    /// One record per binary join operator of the original tree, captured for the optional conflict
    /// detector (CD-A/CD-C). Relation ids are local to this (sub)graph and shifted in `uniteGraphs`.
    /// See QueryGraph::conflict_ops / ConflictJoinOp.
    VectorWithMemoryTracking<ConflictJoinOp> conflict_ops;

    struct BuilderContext
    {
        const QueryPlanOptimizationSettings & optimization_settings;
        RuntimeHashStatisticsContext statistics_context;
        JoinSettings join_settings;
        SortingStep::Settings sorting_settings;
        String stats_hint;
        UInt64 effective_randomize_seed = 0;
        /// Whether the group of tables we reorder is built for DPsub with a conflict detector: semi/anti
        /// and `FULL` joins join it, and outer joins come in with both of their sides. Decided once per
        /// query in `optimizeJoinLogicalImpl`, which also counts the tables: only DPsub can plan such a
        /// group, and it turns down more tables than `DPSUB_MAX_RELATIONS`.
        bool allow_semi_anti_flattening = false;
        /// The columns that the join conditions of the plan read, the only ones the relations load the statistics of.
        /// Unset keeps the statistics of every column, for readers of the join result statistics other than its parents.
        std::optional<NameSet> join_condition_columns;

        BuilderContext(
            const QueryPlanOptimizationSettings & optimization_settings_,
            const QueryPlan::Node & root_node,
            const JoinSettings & join_settings_,
            const SortingStep::Settings & sorting_settings_)
            : optimization_settings(optimization_settings_)
            , statistics_context(optimization_settings_, root_node)
            , join_settings(join_settings_)
            , sorting_settings(sorting_settings_)
            , effective_randomize_seed(optimization_settings_.query_plan_optimize_join_order_randomize)
        {
        }
    };

    std::shared_ptr<BuilderContext> context;

    /// Whether this (sub)graph lies inside a null-supplying input of an outer, semi or anti join
    /// above it, see `isMergeableStepAboveJoin`.
    bool below_null_supplying = false;

    explicit QueryGraphBuilder(std::shared_ptr<BuilderContext> context_)
        : context(std::move(context_)) {}

    QueryGraphBuilder(const QueryPlanOptimizationSettings & optimization_settings_, const QueryPlan::Node & root_node,
                      const JoinSettings & join_settings_, const SortingStep::Settings & sorting_settings_)
        : context(std::make_shared<BuilderContext>(optimization_settings_, root_node, join_settings_, sorting_settings_))
    {}

    [[nodiscard]] bool hasCompatibleSettings(const JoinStepLogical & join_step) const
    {
        return context && join_step.getJoinSettings() == context->join_settings; // && join_step.getSortingSettings() == context->sorting_settings;
    }
};

static void uniteGraphs(QueryGraphBuilder & lhs, QueryGraphBuilder rhs)
{
    size_t shift = lhs.relation_stats.size();

    auto rhs_edges_raw = std::ranges::to<std::vector>(rhs.join_edges | std::views::transform([](const auto & e) { return e.getNode(); }));
    auto rhs_outer_conditions_raw = std::ranges::to<std::unordered_map>(rhs.outer_join_conditions | std::views::transform([](const auto & e) { return std::make_pair(e.first.getNode(), e.second); }));

    lhs.expression_actions.absorb(std::move(rhs.expression_actions), shift);

    lhs.relation_stats.append_range(std::move(rhs.relation_stats));
    lhs.inputs.append_range(std::move(rhs.inputs));

    lhs.join_edges.append_range(rhs_edges_raw | std::views::transform([&](auto p) { return JoinActionRef(p, lhs.expression_actions); }));
    /// The operators of `rhs` are appended after those of `lhs` below.
    const size_t op_shift = lhs.conflict_ops.size();
    lhs.join_edge_ops.append_range(rhs.join_edge_ops | std::views::transform([&](size_t op) { return op + op_shift; }));
    lhs.join_edge_above_op.append_range(rhs.join_edge_above_op);

    for (auto & [id, restriction] : rhs.join_kinds)
    {
        restriction.first.shift(shift);
        lhs.join_kinds[id + shift] = std::move(restriction);
    }

    /// Shift each captured CD-A operator's relation sets into the parent's numbering and append.
    for (auto & op : rhs.conflict_ops)
    {
        op.left.shift(shift);
        op.right.shift(shift);
        op.nel.shift(shift);
        op.nr_rels.shift(shift);
        lhs.conflict_ops.push_back(std::move(op));
    }

    for (auto & [sources, nodes] : rhs.type_changes)
        lhs.type_changes[sources + shift] = std::move(nodes);

    for (auto & [action, null_side] : rhs_outer_conditions_raw)
    {
        null_side.shift(shift);
        lhs.outer_join_conditions[JoinActionRef(action, lhs.expression_actions)] = std::move(null_side);
    }

    rhs.null_supplying_subtree_relations.shift(shift);
    lhs.null_supplying_subtree_relations |= rhs.null_supplying_subtree_relations;
    lhs.requires_conflict_detector = lhs.requires_conflict_detector || rhs.requires_conflict_detector;

    for (auto & [left, right] : rhs.cross_product_links)
    {
        left.shift(shift);
        right.shift(shift);
        lhs.cross_product_links.emplace_back(std::move(left), std::move(right));
    }

    /// The mark belongs to the flattened graph as a whole: reordering rebuilds every join step from it,
    /// so a mark carried by any join of the merged sub-graph has to survive the merge.
    lhs.disjunctions_optimization_applied |= rhs.disjunctions_optimization_applied;
}

void buildQueryGraph(QueryGraphBuilder & query_graph, QueryPlan::Node & node, QueryPlan::Nodes & nodes, int join_steps_limit);

/// `narrow_relation_statistics`: load the statistics only of the columns in the join conditions, not of all columns of the relations.
void optimizeJoinLogicalImpl(
    JoinStepLogical * join_step,
    QueryPlan::Node & node,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & optimization_settings,
    bool narrow_relation_statistics);

constexpr bool isInnerOrCross(JoinKind kind)
{
    return kind == JoinKind::Inner || kind == JoinKind::Cross || kind == JoinKind::Comma;
}

/// Whether DPsub is the algorithm that will plan this query. Algorithms are tried in order, so when
/// DPsub comes first it plans everything it accepts and the rest only see what it turns down.
static bool dpsubLeadsJoinOrderChain(const QueryPlanOptimizationSettings & optimization_settings)
{
    const auto & algorithms = optimization_settings.query_plan_optimize_join_order_algorithm;
    return !algorithms.empty() && algorithms.front() == JoinOrderAlgorithm::DPSUB;
}

/// Semi/anti joins can be moved around freely, rather than just swapped, only with a conflict
/// detector on and DPsub planning. Those joins do not commute, and DPsub with a detector is the
/// only combination that knows it -- any other algorithm would reorder them into a wrong plan.
/// A later algorithm in the chain is allowed: a graph that flattened them is marked and only
/// DPsub will solve it, and the relation count is checked before flattening so DPsub accepts it.
static bool conflictDetectorReordersSemiAnti(const QueryPlanOptimizationSettings & optimization_settings)
{
    return optimization_settings.query_plan_optimize_join_order_conflict_detector != JoinOrderConflictDetector::NONE
        && dpsubLeadsJoinOrderChain(optimization_settings);
}

/// An output of a merged expression named like one of its own inputs leaves a computed node over an
/// input of that name in the join graph. The rebuilt joins bind their inputs by position, but the
/// physical join still finds the columns of its inputs by `result_name`, and cannot tell the two
/// apart. So such an expression must not be merged into a join graph.
static bool hasOutputShadowingInputName(const ActionsDAG & dag)
{
    UnorderedSetWithMemoryTracking<std::string_view> input_names;
    for (const auto * input : dag.getInputs())
        input_names.insert(input->result_name);

    for (const auto * output : dag.getOutputs())
    {
        if (output->type != ActionsDAG::ActionType::INPUT && input_names.contains(output->result_name))
            return true;
    }

    return false;
}

/// An `ExpressionStep` above a join may be merged into the flattened join graph when the setting
/// allows it and no output of the expression shadows the name of one of its inputs.
///
/// Merging puts the expression into the join graph, where reordering can leave it computed twice from the
/// raw inputs - once for the join key that decides matching and once for the output column - and can also
/// evaluate it on rows the original join order would have discarded. An expression whose result or whose
/// side effects depend on how many times and on which rows it runs is therefore not safe to merge: a
/// non-deterministic function draws independently in the two places, so the returned rows can violate the
/// query's own `JOIN ON` condition, a stateful function (`aiEmbed`, `timeSeriesStoreTags`, ...) makes
/// extra external calls or mutates per-query state, and a function with observable side effects (`sleep`)
/// spends a different amount of time and accounts different profile events.
template <typename T>
requires std::is_same_v<T, FilterStep> || std::is_same_v<T, ExpressionStep>
static bool canMergeFilterIntoJoinGraph(const T & filter_step)
{
    const auto & dag = filter_step.getExpression();
    return !dag.hasArrayJoin() && !dag.hasNonDeterministic() && !dag.hasCorrelatedColumns()
        && !isSensitiveToEvaluationCount(dag) && !hasOutputShadowingInputName(dag);
}

/// Whether the actions contain an equality (`equals` or the null-safe `isNotDistinctFrom`), anywhere (also
/// inside a disjunction), that must not become a join key. A merged filter condition is indistinguishable from an `ON` condition, so the physical join
/// can turn an equality into a hash join key and drop the comparison itself. That is wrong for a key type
/// whose matching admits pairs `equals` rejects (`NULL` inside a `Variant` matches another `NULL`), and a
/// `Dynamic` key is rejected by the join unless `allow_dynamic_type_in_join_keys` is set (declined here
/// regardless of it), while the same comparison is valid in `WHERE`. Operands that `equals` can compare
/// but that have no common supertype (`DateTime` and `UInt32`) cannot form a join key either. Such a
/// filter keeps its step, see `extractActionsForJoinCondition`. The null-safe `isNotDistinctFrom` is
/// consumed as a key the same way, and its key matching differs too (a NaN matches another NaN).
static bool hasEqualityUnsafeAsJoinKey(const ActionsDAG & dag)
{
    for (const auto & node : dag.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base)
            continue;
        const auto & function_name = node.function_base->getName();
        if (function_name != "equals" && function_name != "isNotDistinctFrom")
            continue;
        for (const auto * argument : node.children)
        {
            if (JoinCommon::keyMatchesValuesEqualsRejects(argument->result_type) || hasDynamicType(argument->result_type))
                return true;
        }
        if (node.children.size() == 2)
        {
            const auto & lhs_type = node.children[0]->result_type;
            const auto & rhs_type = node.children[1]->result_type;
            if (!lhs_type->equals(*rhs_type) && !tryGetLeastSupertype(DataTypes{lhs_type, rhs_type}))
                return true;
        }
    }
    return false;
}

/// Whether the subplan contains a join with a prepared storage (a `Join` engine table). Such a table has a
/// prebuilt hash table with fixed keys and cannot take an extra key from a merged `WHERE` equality, which
/// is why `tryMergeFilterIntoJoinCondition` skips it too.
static bool hasPreparedStorageJoin(const QueryPlan::Node * node)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{node};
    while (!stack.empty())
    {
        const auto * current = stack.back();
        stack.pop_back();
        if (typeid_cast<const JoinStepLogicalLookup *>(current->step.get()))
            return true;
        stack.insert(stack.end(), current->children.begin(), current->children.end());
    }
    return false;
}

/// Whether every output of the expression is one of its inputs, possibly renamed: the projection of a
/// subquery that only selects columns.
static bool onlyRenamesColumns(const ActionsDAG & dag)
{
    for (const auto * output : dag.getOutputs())
    {
        const auto * node = output;
        while (node->type == ActionsDAG::ActionType::ALIAS)
            node = node->children.front();
        if (node->type != ActionsDAG::ActionType::INPUT)
            return false;
    }
    return true;
}

/// A legacy DAG can declare an input that its header does not have. The graph cannot connect such an input,
/// so the step stays a relation of the graph.
template <typename T>
requires std::is_same_v<T, FilterStep> || std::is_same_v<T, ExpressionStep>
static bool readsOnlyHeaderColumns(const T & step)
{
    return std::ranges::all_of(step.getInputPositions(), [](const auto & position) { return position.has_value(); });
}

/// Whether a step above a child join may be merged into the flattened join graph, so the join below it is
/// flattened too. A passthrough expression can always be looked through. Any other expression or filter is
/// merged into the join graph and evaluated after the reordered joins. Inside a null-supplying input, that
/// is after the outer join has padded the columns it reads, while the query computes it before: the padded
/// row must get the default of the computed column, not the expression applied to padded inputs (`bx + 1`
/// gives 1, not 0), and a filter applied there would drop padded rows that the query keeps. So there only
/// an expression that renames columns, which padding does not change, is merged; any other step keeps the
/// child join a single relation.
static bool isMergeableStepAboveJoin(
    const QueryPlan::Node * node, bool merge_expression_into_join, bool merge_filters_into_join, bool below_null_supplying)
{
    if (node->children.size() != 1)
        return false;
    const auto * step = node->step.get();
    if (const auto * expression_step = typeid_cast<const ExpressionStep *>(step))
    {
        const auto & dag = expression_step->getExpression();
        if (!readsOnlyHeaderColumns(*expression_step))
            return false;
        if (isPassthroughActions(dag))
            return !dag.hasArrayJoin();
        if (below_null_supplying && !onlyRenamesColumns(dag))
            return false;
        return merge_expression_into_join && canMergeFilterIntoJoinGraph(*expression_step);
    }
    if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
    {
        return merge_filters_into_join && !below_null_supplying && readsOnlyHeaderColumns(*filter_step)
            && canMergeFilterIntoJoinGraph(*filter_step)
            && !hasPreparedStorageJoin(node->children[0]);
    }
    return false;
}

/// Whether the subplan contains an equality unsafe as a join key, see `hasEqualityUnsafeAsJoinKey`, in a step
/// that can end up in the same join graph as a filter merged above it: the expressions and filters above the
/// joins, and the actions of the joins themselves. The walk does not follow the rules of `buildQueryGraph`,
/// it descends through every such step, so it covers at least what the graph absorbs. It stops at any other
/// step: what is computed below it reaches the graph only as a column of a relation.
static bool hasEqualityUnsafeAsJoinKeyInSubplan(const QueryPlan::Node * node)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{node};
    while (!stack.empty())
    {
        const auto * current = stack.back();
        stack.pop_back();
        const auto * step = current->step.get();
        const ActionsDAG * dag = nullptr;
        if (const auto * expression_step = typeid_cast<const ExpressionStep *>(step))
            dag = &expression_step->getExpression();
        else if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
            dag = &filter_step->getExpression();
        else if (const auto * join_step = typeid_cast<const JoinStepLogical *>(step))
            dag = &join_step->getActionsDAG();
        else
            continue;
        if (hasEqualityUnsafeAsJoinKey(*dag))
            return true;
        stack.insert(stack.end(), current->children.begin(), current->children.end());
    }
    return false;
}

/// Look through the chain of steps above a join that may be merged into the join graph, see
/// `isMergeableStepAboveJoin`, and return the node the chain stops at: the join to flatten, or another step.
/// A merged filter must not contain an equality unsafe as a join key, see `hasEqualityUnsafeAsJoinKey`. The
/// condition of a filter can be computed below it: by an expression step (with `query_plan_merge_expressions = 0`
/// the filter reads only the result), or below the join the chain stops at, by a step that `buildQueryGraph`
/// flattens into the same graph afterwards. In the graph the filter reads the resolved expression, so the check
/// covers the whole subplan below each filter, see `hasEqualityUnsafeAsJoinKeyInSubplan`. The chain stops at
/// the topmost filter that fails it.
static const QueryPlan::Node * peelMergeableStepsAboveJoin(
    const QueryPlan::Node * node, bool merge_expression_into_join, bool merge_filters_into_join, bool below_null_supplying)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> chain;
    while (isMergeableStepAboveJoin(node, merge_expression_into_join, merge_filters_into_join, below_null_supplying))
    {
        chain.push_back(node);
        node = node->children[0];
    }

    const bool has_filter = std::ranges::any_of(
        chain, [](const QueryPlan::Node * chain_node) { return typeid_cast<const FilterStep *>(chain_node->step.get()) != nullptr; });
    if (!has_filter)
        return node;

    bool unsafe_equality_below = hasEqualityUnsafeAsJoinKeyInSubplan(node);
    for (auto it = chain.rbegin(); it != chain.rend(); ++it)
    {
        const auto * step = (*it)->step.get();
        if (const auto * expression_step = typeid_cast<const ExpressionStep *>(step))
        {
            unsafe_equality_below = unsafe_equality_below || hasEqualityUnsafeAsJoinKey(expression_step->getExpression());
        }
        else if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
        {
            unsafe_equality_below = unsafe_equality_below || hasEqualityUnsafeAsJoinKey(filter_step->getExpression());
            if (unsafe_equality_below)
                node = *it;
        }
    }
    return node;
}

/// Whether a child join step may be flattened into the group of tables to reorder. Without a
/// conflict detector only plain inner and one-sided outer joins can. For the conflict detector,
/// which describes each operator by its two whole subtrees, semi/anti and `FULL` joins can too.
static bool isFlattenableChildJoin(const JoinOperator & join_operator, bool for_conflict_detector)
{
    /// A set-operation join must see the whole rows of its arms.
    if (join_operator.set_operation != JoinSetOperation::None)
        return false;

    const auto kind = join_operator.kind;
    const auto strictness = join_operator.strictness;
    const bool kind_allowed = isInnerOrCross(kind) || isLeft(kind) || isRight(kind) || (for_conflict_detector && isFull(kind));
    const bool strictness_allowed = strictness == JoinStrictness::All
        || (for_conflict_detector && (strictness == JoinStrictness::Semi || strictness == JoinStrictness::Anti));
    return kind_allowed && strictness_allowed;
}

/// Whether the given input of a join step may be flattened into the group of tables to reorder.
/// Without a conflict detector only the preserved side of an outer join can: `join_kinds` describes
/// a null-supplying side of a single relation only. For the conflict detector either side of an
/// outer (or semi/anti) join can.
static bool isFlattenableJoinSide(JoinKind kind, JoinTableSide side, bool for_conflict_detector)
{
    if (isInnerOrCross(kind))
        return true;
    if (for_conflict_detector && (isLeft(kind) || isRight(kind) || isFull(kind)))
        return true;
    return side == JoinTableSide::Left ? isLeft(kind) : isRight(kind);
}

/// Whether the given input of a join step is null-supplying: padded with defaults or `NULL` for the
/// rows of the other input without a match, or, for a semi/anti join, read only through its matches.
static bool isNullSupplyingSide(JoinKind kind, JoinTableSide side)
{
    return side == JoinTableSide::Left ? isRightOrFull(kind) : isLeftOrFull(kind);
}

/// Throws unless `outputs` has one node for each column of `header`, with the name of the column.
static void checkGraphOutputsMatchHeader(std::span<const ActionsDAG::Node * const> outputs, const Block & header)
{
    bool matches = outputs.size() == header.columns();
    for (size_t position = 0; matches && position < outputs.size(); ++position)
        matches = outputs[position]->result_name == header.getByPosition(position).name;

    if (!matches)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The outputs [{}] of a join graph do not match the header [{}]",
            fmt::join(outputs | std::views::transform([](const auto * output) { return output->result_name; }), ", "), header.dumpNames());
}

/// Appends the expression of a step above the top join of `graph`. An input of the expression takes the output
/// of the join at the position that the input reads. The outputs follow the header of the
/// step: the outputs of the expression, then the columns of the join that the expression does not read.
/// The output `removed_output` of the expression is not an output of the step, for example the filter column
/// that a filter removes. Returns the node in the graph of each output of the expression, in their order.
static ActionsDAG::NodeRawConstPtrs appendActionsToGraph(
    QueryGraphBuilder & graph, BoundActions actions, const Block & input_header, std::optional<size_t> removed_output)
{
    auto & dag = *graph.expression_actions.getActionsDAG();
    const auto & join_outputs = dag.getOutputs();
    checkGraphOutputsMatchHeader(join_outputs, input_header);

    const auto & inputs = actions.dag.getInputs();
    const auto header_columns = actions.headerColumns(input_header.columns());

    ActionsDAG::NodeMapping substitutions;
    auto expression_outputs = actions.dag.getOutputs();
    auto outputs = expression_outputs;
    if (removed_output)
    {
        if (*removed_output >= outputs.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The removed output {} of an expression with {} outputs", *removed_output, outputs.size());
        outputs.erase(outputs.begin() + *removed_output);
    }
    for (size_t position = 0; position < header_columns.size(); ++position)
    {
        if (header_columns.passesThrough(position))
            outputs.push_back(join_outputs[position]);
        else
            substitutions.emplace(inputs[header_columns.read_by[position]], join_outputs[position]);
    }

    /// An output of the expression can be one of its inputs, which the splice replaces.
    for (auto & output : expression_outputs)
    {
        if (auto it = substitutions.find(output); it != substitutions.end())
            output = it->second;
    }

    dag.splice(std::move(actions.dag), substitutions, std::move(outputs));
    return expression_outputs;
}

/// Merge a single peeled Expression/Filter step into the child query graph (which was built from
/// the join below the step). For a Filter step the condition becomes ordinary filter edges of the
/// graph: the optimizer applies them at any step where all their source relations are available,
/// in the ON clause of an inner join or in the residual (post-join) filter of an outer join step.
/// For the conflict detector each edge is attributed to the topmost join step of the child graph, the
/// one the filter is applied above, see `QueryGraph::edge_above_conflict_op`.
static void mergeStepIntoQueryGraph(QueryGraphBuilder & child_graph, IQueryPlanStep * step)
{
    if (auto * expression_step = typeid_cast<ExpressionStep *>(step))
    {
        const auto & input_header = *expression_step->getInputHeaders().front();
        appendActionsToGraph(child_graph, expression_step->takeExpression(), input_header, {});
        return;
    }

    auto * filter_step = typeid_cast<FilterStep *>(step);
    if (!filter_step)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected Expression or Filter step to merge into join graph, got {}", step->getName());

    const auto & input_header = *filter_step->getInputHeaders().front();
    const size_t filter_output = filter_step->getFilterOutput();
    std::optional<size_t> removed_output;
    if (filter_step->removesFilterColumn())
        removed_output = filter_output;
    const auto expression_outputs = appendActionsToGraph(child_graph, filter_step->takeExpression(), input_header, removed_output);
    const auto * condition_node = expression_outputs.at(filter_output);

    /// Flatten the condition into conjunction atoms: unwrap aliases and split nested `and`s
    /// recursively, so that each atom becomes a separate join-graph edge with its own source
    /// relations. Keeping a composite `and` as a single edge would force the solvers to wait
    /// until all its relations are joined before applying any part of it.
    /// The condition DAG can share nodes (`p1 = p0 AND p0`), so visit each atom once: walking every path
    /// would produce exponentially many identical edges.
    /// The atoms are visited in the written order, left to right, and a shared atom keeps its first
    /// occurrence: the edges applied at one join step are evaluated in this order, and a conjunct can
    /// guard the ones written after it (`notEmpty(s) AND toInt32(s) > 0`).
    VectorWithMemoryTracking<JoinActionRef> pending{JoinActionRef(condition_node, child_graph.expression_actions)};
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    while (!pending.empty())
    {
        auto condition = pending.back().resolveAliases();
        pending.pop_back();
        if (!visited.insert(condition.getNode()).second)
            continue;
        if (condition.isFunction(JoinConditionOperator::And))
        {
            /// `pending` is a stack, so push the arguments in reverse to pop them left to right.
            pending.append_range(condition.getArguments() | std::views::reverse);
        }
        else
        {
            if (child_graph.conflict_ops.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Join graph to merge filter {} into has no join steps", condition.getColumnName());
            child_graph.join_edges.push_back(condition);
            /// `buildQueryGraph` records the join step of the graph root last.
            child_graph.join_edge_ops.push_back(child_graph.conflict_ops.size() - 1);
            child_graph.join_edge_above_op.push_back(1);
        }
    }
}

static size_t addChildQueryGraph(
    QueryGraphBuilder & graph, QueryPlan::Node * node, QueryPlan::Nodes & nodes, const String & label, int join_steps_limit,
    bool below_null_supplying)
{
    bool merge_expression_into_join = graph.context->optimization_settings.merge_expression_into_join;
    bool merge_filters_into_join = graph.context->optimization_settings.merge_filters_into_join;

    /// The chain of steps between a flattened join and the join above it, from the top down.
    VectorWithMemoryTracking<QueryPlan::Node *> merge_steps;
    auto * join_node = node;
    const auto * join_candidate = peelMergeableStepsAboveJoin(node, merge_expression_into_join, merge_filters_into_join, below_null_supplying);
    while (join_node != join_candidate)
    {
        merge_steps.push_back(join_node);
        join_node = join_node->children[0];
    }

    /// Skip a trivial expression step: it changes only the order of the columns. If the join below is not
    /// flattened, the relation is the step below it, see `getLeafPositions`.
    if (const auto * expression_step = typeid_cast<const ExpressionStep *>(node->step.get());
        expression_step && node->children.size() == 1 && !expression_step->getExpression().hasArrayJoin()
        && readsOnlyHeaderColumns(*expression_step) && isPassthroughActions(expression_step->getExpression()))
    {
        node = node->children[0];
    }

    {
        auto * child_join_step = typeid_cast<JoinStepLogical *>(join_node->step.get());
        if (child_join_step && !child_join_step->isOptimized())
        {
            /// Normally only plain joins enter the group of tables we reorder. For the conflict
            /// detector semi/anti and `FULL` joins come along too, so DPsub can reorder them as well.
            bool allow_child_join_kind = isFlattenableChildJoin(
                child_join_step->getJoinOperator(), graph.context->allow_semi_anti_flattening);
            /// Do not flatten joins that have type-changing sides (e.g., LEFT JOIN
            /// with `join_use_nulls` making right-side columns Nullable). Flattening
            /// such joins allows the optimizer to reorder them, which can separate
            /// a relation from the join that causes its type change, leading to
            /// type changes being applied at the wrong step and the exception
            /// "Cannot fold actions for projection".
            allow_child_join_kind = allow_child_join_kind && child_join_step->typeChangingSides().empty();
            if (graph.hasCompatibleSettings(*child_join_step) && join_steps_limit > 1 && allow_child_join_kind)
            {
                QueryGraphBuilder child_graph(graph.context);
                child_graph.below_null_supplying = below_null_supplying;
                buildQueryGraph(child_graph, *join_node, nodes, join_steps_limit);

                /// Merge the peeled steps bottom-up (closest to the join first), so each step's
                /// inputs match the columns produced by the step below it.
                for (auto it = merge_steps.rbegin(); it != merge_steps.rend(); ++it)
                    mergeStepIntoQueryGraph(child_graph, (*it)->step.get());

                size_t count = child_graph.inputs.size();
                uniteGraphs(graph, std::move(child_graph));
                return count;
            }
            /// Optimize child subplan before continuing to get size estimation
            optimizeJoinLogicalImpl(
                child_join_step, *join_node, nodes, graph.context->optimization_settings, /*narrow_relation_statistics=*/false);
        }
    }

    /// When the leaf is a subquery with Join-s wrapped in Expression/Aggregating steps, we cannot Joins to the graph, but we want to optimize
    /// those child Join to get proper statistics to use in the parent Join reordering.
    {
        auto * child_node = node;
        while (child_node->children.size() == 1)
        {
            child_node = child_node->children[0];
        }

        auto * child_join_step = typeid_cast<JoinStepLogical *>(child_node->step.get());
        if (child_join_step && !child_join_step->isOptimized())
        {
            optimizeJoinLogicalImpl(
                child_join_step, *child_node, nodes, graph.context->optimization_settings, /*narrow_relation_statistics=*/false);
        }
    }

    graph.inputs.push_back(node);
    const auto & join_condition_columns = graph.context->join_condition_columns;
    RelationStats stats = estimateReadRowsCount(
        *node,
        RelationStatsOptions{
            .find_single_node_read = &graph.context->optimization_settings.find_single_node_read,
            .required_columns = join_condition_columns ? &*join_condition_columns : nullptr});

    std::optional<size_t> num_rows_from_cache = graph.context->statistics_context.getCachedHint(node);
    if (graph.context->join_settings.use_hash_table_stats_for_join_reordering && num_rows_from_cache
        && (!stats.estimated_rows || num_rows_from_cache.value() < stats.estimated_rows.value()))
    {
        /// A measured row count beats statistics: take the minimum and mark it a precise cache value.
        stats.estimated_rows = num_rows_from_cache;
        stats.imprecise_estimate = false;
        /// A previous run's count, not necessarily this one's.
        stats.rows_exact = false;
        stats.source = RowEstimateSource::HashTableCache;
        stats.estimate_assumes_unique_key = false;
    }

    if (!label.empty())
        stats.table_name = label;

    if (UInt64 seed = graph.context->effective_randomize_seed)
        stats = getRandomizedStats(seed, graph.relation_stats.size(), stats.table_name, *node->step->getOutputHeader());

    LOG_TRACE(getLogger("optimizeJoin"), "Estimated statistics{} for {} {}",
        stats.source == RowEstimateSource::HashTableCache ? " (from cache)" : "",
        node->step->getName(), dumpRelationStatsForLogs(stats));
    graph.relation_stats.push_back(stats);
    return 1;
}

/// Names of scalar functions that propagate NULL: if any argument is NULL, the result is NULL.
/// Only these let us conclude a wrapped column reference is null when the relation's columns are.
/// The set is intentionally small and conservative -- an unknown function is treated as opaque
/// (contributes nothing), which can only make CD-A miss a valid reordering, never admit an invalid
/// one. It excludes NULL-blocking functions on purpose (`coalesce`, `ifNull`, `assumeNotNull`, ...).
static bool isNullPropagatingFunction(const ActionsDAG::Node & node)
{
    static const UnorderedSetWithMemoryTracking<std::string_view> names = {
        /// comparisons (the atoms of equi/theta-join predicates)
        "equals", "notEquals", "less", "greater", "lessOrEquals", "greaterOrEquals",
        /// arithmetic that may wrap a column inside a comparison, e.g. `a.x + 1 = b.y`
        "plus", "minus", "multiply", "divide", "divideExact", "modulo", "negate",
        "CAST", "_CAST",
    };
    const auto & name = node.function_base->getName();
    if (!names.contains(name))
        return false;
    /// The operands of a join key comparison are brought to a common supertype only when the physical
    /// join is built (`predicateOperandsToCommonType`), after reordering. With a `Variant`/`Dynamic`/
    /// `JSON` operand that supertype is `Variant`/`Dynamic`, so a `Nullable` operand is cast to it and a
    /// NULL key then matches a NULL key: the comparison does not reject a null-extended row.
    if (std::ranges::any_of(node.children, [](const auto * child)
            { return isVariant(child->result_type) || isDynamic(child->result_type) || isObject(child->result_type); }))
        return false;
    /// A cast to a non-`Nullable` type raises `CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN` rather than
    /// returning `NULL`; a cast to `Variant`/`Dynamic` returns `NULL` but a join on such a key
    /// matches `NULL` to `NULL`. Neither shape rejects a null-extended row, so neither counts.
    if (name == "CAST" || name == "_CAST")
        return isNullableOrLowCardinalityNullable(node.result_type);
    return true;
}

/// Whether an outer join of the join graph pads a column of this type with NULL. Only a join that changes
/// no column types is flattened into the graph (see `addChildQueryGraph`), so whatever `join_use_nulls`
/// it ran with, it pads a `Nullable` column with NULL and any other column with the type default: `0`,
/// `''`, `[]`, or an internal NULL of `Variant`/`Dynamic`, which another such key matches rather than
/// rejects. A subquery's join may also have run with a `join_use_nulls` other than the query's.
static bool nullExtensionIsNull(const DataTypePtr & type)
{
    return isNullableOrLowCardinalityNullable(type);
}

/// Relations R such that `node` evaluates to NULL when all of R's columns are NULL ("strict" on R).
/// Recurses only through null-propagating functions; any other node is opaque and contributes {}.
static BitSet strictOnRelations(const ActionsDAG::Node * node, const JoinExpressionActions & actions)
{
    BitSet result;
    visitReachableNodes({node}, [&](const ActionsDAG::Node * cur)
    {
        if (cur->isArrayJoin())
            return VisitResult::SkipChildren;

        switch (cur->type)
        {
            case ActionsDAG::ActionType::INPUT:
            case ActionsDAG::ActionType::PLACEHOLDER:
                /// A leaf column reference is null exactly on its own relation.
                if (nullExtensionIsNull(cur->result_type))
                    result |= JoinActionRef(cur, actions).getSourceRelations();
                return VisitResult::SkipChildren;
            case ActionsDAG::ActionType::ALIAS:
                return VisitResult::Continue;
            case ActionsDAG::ActionType::FUNCTION:
                if (!cur->function_base || !isNullPropagatingFunction(*cur))
                    return VisitResult::SkipChildren;
                return VisitResult::Continue;
            case ActionsDAG::ActionType::COLUMN:
            case ActionsDAG::ActionType::ARRAY_JOIN:
                return VisitResult::SkipChildren;
        }
        return VisitResult::SkipChildren;
    });
    return result;
}

/// Relations R such that the boolean `node` is false or unknown when all of R's columns are NULL
/// (null-rejecting). Conservative: when unsure it returns a subset of the true answer, which only
/// tightens the reordering constraints downstream and so stays correct.
static BitSet predicateNullRejectingRelations(const ActionsDAG::Node * node, const JoinExpressionActions & actions)
{
    if (node->type == ActionsDAG::ActionType::ALIAS && !node->children.empty())
        return predicateNullRejectingRelations(node->children.front(), actions);

    if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base)
    {
        const auto & name = node->function_base->getName();
        /// AND is rejecting on R if either conjunct is (a false/unknown conjunct makes AND false/unknown).
        if (name == "and")
        {
            BitSet result;
            for (const auto * child : node->children)
                result |= predicateNullRejectingRelations(child, actions);
            return result;
        }
        /// OR is rejecting on R only if both disjuncts are.
        if (name == "or" && !node->children.empty())
        {
            BitSet result = predicateNullRejectingRelations(node->children.front(), actions);
            for (size_t i = 1; i < node->children.size(); ++i)
                result = result & predicateNullRejectingRelations(node->children[i], actions);
            return result;
        }
    }

    /// Otherwise the predicate is rejecting wherever it becomes NULL (its false path is ignored,
    /// which is the safe under-approximation). Covers comparisons and bare nullable-bool columns.
    return strictOnRelations(node, actions);
}

/// For each position of the header that a join reads from `side_plan`, the position in the header of `leaf`.
/// The headers differ when `addChildQueryGraph` skipped an expression that only passes its input, in another order.
static VectorWithMemoryTracking<size_t> getLeafPositions(const QueryPlan::Node & side_plan, const QueryPlan::Node & leaf)
{
    const auto & leaf_header = *leaf.step->getOutputHeader();
    VectorWithMemoryTracking<size_t> positions(leaf_header.columns());

    if (&side_plan == &leaf)
    {
        iota(positions.data(), positions.size(), size_t(0));
        return positions;
    }

    const auto * expression_step = typeid_cast<const ExpressionStep *>(side_plan.step.get());
    if (!expression_step || side_plan.children.size() != 1 || side_plan.children.front() != &leaf
        || side_plan.step->getOutputHeader()->columns() != leaf_header.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Relation {} of a join graph is not the input of its join", leaf.step->getName());

    /// The expression returns its inputs first, then the other columns of the header.
    const auto & inputs = expression_step->getExpression().getInputs();
    const auto header_columns = expression_step->getBoundExpression().headerColumns(leaf_header.columns());
    size_t next_passing_position = inputs.size();
    for (size_t position = 0; position < leaf_header.columns(); ++position)
    {
        if (header_columns.passesThrough(position))
        {
            positions[next_passing_position] = position;
            ++next_passing_position;
        }
        else
            positions[header_columns.read_by[position]] = position;
    }

    return positions;
}

/// The reordering does not support two relations with a column of the same name, see `joinGraphHasOverlappingColumnNames`.
/// That check reads the headers of the relations. A flattened right side hides its own output of such a name from
/// the check, so it is not flattened when the left side stays one relation.
static bool inputHeadersShareColumnName(const JoinStepLogical & join_step)
{
    return JoinStepLogical::headersShareColumnName(*join_step.getInputHeaders().front(), *join_step.getInputHeaders().back());
}

void buildQueryGraph(QueryGraphBuilder & query_graph, QueryPlan::Node & node, QueryPlan::Nodes & nodes, int join_steps_limit)
{
    /// Recurses through `addChildQueryGraph` and `optimizeJoinLogicalImpl` once per JOIN of a chain.
    checkStackSize();

    auto * join_step = typeid_cast<JoinStepLogical *>(node.step.get());
    if (!join_step)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "JoinStepLogical expected");
    query_graph.disjunctions_optimization_applied |= join_step->isDisjunctionsOptimizationApplied();
    if (node.children.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "JoinStepLogical should have exactly 2 children, but has {}", node.children.size());

    QueryPlan::Node * lhs_plan = node.children[0];
    QueryPlan::Node * rhs_plan = node.children[1];
    auto [lhs_label, rhs_label] = join_step->getInputLabels();
    auto join_kind = join_step->getJoinOperator().kind;

    const bool for_conflict_detector = query_graph.context->allow_semi_anti_flattening;
    auto type_changing_sides = join_step->typeChangingSides();
    bool allow_left_subgraph = !type_changing_sides.contains(JoinTableSide::Left)
        && isFlattenableJoinSide(join_kind, JoinTableSide::Left, for_conflict_detector);
    bool allow_right_subgraph = !type_changing_sides.contains(JoinTableSide::Right)
        && isFlattenableJoinSide(join_kind, JoinTableSide::Right, for_conflict_detector);
    const bool lhs_below_null_supplying = query_graph.below_null_supplying || isNullSupplyingSide(join_kind, JoinTableSide::Left);
    const bool rhs_below_null_supplying = query_graph.below_null_supplying || isNullSupplyingSide(join_kind, JoinTableSide::Right);

    /// Check if flattening children would cause column name clashes between sides.
    if (allow_left_subgraph || allow_right_subgraph)
    {
        auto get_exposed_columns = [&](QueryPlan::Node * plan, bool allow_flatten, bool below_null_supplying) -> NameSet
        {
            NameSet names;
            if (allow_flatten)
            {
                bool merge_expression_into_join = query_graph.context->optimization_settings.merge_expression_into_join;
                bool merge_filters_into_join = query_graph.context->optimization_settings.merge_filters_into_join;
                const auto * check = peelMergeableStepsAboveJoin(plan, merge_expression_into_join, merge_filters_into_join, below_null_supplying);
                const auto * js = typeid_cast<const JoinStepLogical *>(check->step.get());
                if (js && !js->isOptimized() && check->children.size() == 2)
                {
                    for (const auto * child : check->children)
                        for (const auto & col : *child->step->getOutputHeader())
                            names.insert(col.name);
                    return names;
                }
            }
            for (const auto & col : *plan->step->getOutputHeader())
                names.insert(col.name);
            return names;
        };

        auto lhs_cols = get_exposed_columns(lhs_plan, allow_left_subgraph, lhs_below_null_supplying);
        auto rhs_cols = get_exposed_columns(rhs_plan, allow_right_subgraph, rhs_below_null_supplying);

        if (std::ranges::any_of(lhs_cols, [&](const auto & name) { return rhs_cols.contains(name); }))
        {
            LOG_DEBUG(getLogger("optimizeJoin"), "Column name clash detected between join sides, disabling subgraph flattening");
            allow_left_subgraph = false;
            allow_right_subgraph = false;
        }
    }

    size_t lhs_count = addChildQueryGraph(
        query_graph, lhs_plan, nodes, lhs_label, allow_left_subgraph ? join_steps_limit - 1 : 0, lhs_below_null_supplying);
    const size_t lhs_outputs_count = query_graph.expression_actions.getActionsDAG()->getOutputs().size();

    if (lhs_count == 1 && inputHeadersShareColumnName(*join_step))
        allow_right_subgraph = false;

    size_t rhs_count = addChildQueryGraph(
        query_graph, rhs_plan, nodes, rhs_label, allow_right_subgraph ? static_cast<int>(join_steps_limit - lhs_count) : 0, rhs_below_null_supplying);

    size_t total_inputs = query_graph.inputs.size();

    chassert(lhs_count && rhs_count && lhs_count + rhs_count == total_inputs && query_graph.relation_stats.size() == total_inputs);

    auto [expression_actions, join_operator] = join_step->detachExpressions();

    auto get_raw_nodes = std::views::transform([](const auto & ref) { return ref.getNode(); });
    auto join_expression = std::ranges::to<std::vector>(join_operator.expression | get_raw_nodes);
    auto residual_filter = std::ranges::to<std::vector>(join_operator.residual_filter | get_raw_nodes);

    auto detached = expression_actions.detach();

    auto & graph_dag = *query_graph.expression_actions.getActionsDAG();
    auto existing_outputs = std::ranges::to<std::unordered_set>(graph_dag.getOutputs());

    /// A flattened side has one output in the graph for each column of its header, in the order of the header.
    /// A side that is one relation of the graph has no nodes in it.
    const std::array side_counts{lhs_count, rhs_count};
    const std::array side_relations{size_t(0), total_inputs - 1};
    const std::array side_plans{lhs_plan, rhs_plan};
    const std::span<const ActionsDAG::Node * const> graph_outputs(graph_dag.getOutputs());
    const std::array side_outputs{graph_outputs.first(lhs_outputs_count), graph_outputs.subspan(lhs_outputs_count)};
    for (size_t side = 0; side < 2; ++side)
        if (side_counts[side] != 1)
            checkGraphOutputsMatchHeader(side_outputs[side], *join_step->getInputHeaders()[side]);

    /// An input of the join takes the output of its flattened side at its position.
    /// An input for a side that is one relation stays an input of the graph and reads the relation.
    ActionsDAG::NodeMapping node_mapping;
    auto input_slots = query_graph.expression_actions.getInputSlots();
    std::array<VectorWithMemoryTracking<size_t>, 2> leaf_positions;
    for (const auto & [input, slot] : detached.input_slots)
    {
        if (slot.relation > 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Input {} is not of a binary join: relation {}", input->result_name, slot.relation);

        if (side_counts[slot.relation] != 1)
        {
            if (slot.position >= side_outputs[slot.relation].size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Input {} of a join reads position {} of a side with {} columns",
                    input->result_name, slot.position, side_outputs[slot.relation].size());
            node_mapping.emplace(input, side_outputs[slot.relation][slot.position]);
            continue;
        }

        const size_t relation = side_relations[slot.relation];
        auto & positions = leaf_positions[slot.relation];
        if (positions.empty())
            positions = getLeafPositions(*side_plans[slot.relation], *query_graph.inputs[relation]);
        input_slots[input] = {relation, positions.at(slot.position)};
    }

    auto join_outputs = detached.actions_dag.getOutputs();
    graph_dag.splice(std::move(detached.actions_dag), node_mapping, std::move(join_outputs));
    join_outputs = graph_dag.getOutputs();

    query_graph.expression_actions.rebindInputs(std::move(input_slots));

    /// An assignment moves with its node only when the side is one relation.
    JoinExpressionActions::NodeToSourceMapping moved_assignments;
    for (const auto & [assigned_node, sources] : detached.explicit_sources)
    {
        if (BitSet(sources).set(0, false).set(1, false))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expression node {} is not a binary join: {}", assigned_node->result_name, toString(sources));
        for (size_t side = 0; side < 2; ++side)
            if (side_counts[side] == 1 && sources.count() == 1 && sources.test(side))
                moved_assignments[assigned_node] = BitSet().set(side_relations[side]);
    }
    query_graph.expression_actions.addSourceAssignments(std::move(moved_assignments));

    BitSet left_mask = BitSet::allSet(lhs_count);
    BitSet right_mask = BitSet::allSet(rhs_count);
    right_mask.shift(lhs_count);

    ActionsDAG::NodeRawConstPtrs left_changes_types;
    ActionsDAG::NodeRawConstPtrs right_changes_types;
    for (const auto * out_node : join_outputs)
    {
        if (out_node->type == ActionsDAG::ActionType::INPUT ||
            out_node->type == ActionsDAG::ActionType::COLUMN ||
            existing_outputs.contains(out_node))
            continue;

        auto source = JoinActionRef(out_node, query_graph.expression_actions).getSourceRelations();
        auto rel_id = source.getSingleBit();
        if (!rel_id.has_value())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot determine source relations for node {}", out_node->result_name);

        if (rel_id == 0)
            left_changes_types.push_back(out_node);
        else
            right_changes_types.push_back(out_node);
    }

    if (!left_changes_types.empty())
        query_graph.type_changes[0] = std::move(left_changes_types);
    if (!right_changes_types.empty())
        query_graph.type_changes[total_inputs - 1] = std::move(right_changes_types);

    BitSet join_expression_sources;
    /// Relations on which the whole ON clause rejects nulls, for the conflict detectors. The ON
    /// clause is the conjunction of the `join_expression` conjuncts, so a relation is rejecting for
    /// the operator as soon as any conjunct rejects on it -- hence the union.
    ///
    /// Null-rejection only counts on columns that an outer join pads with a real SQL NULL, the
    /// `Nullable` ones (see `nullExtensionIsNull`). Any other column is padded with a type default
    /// (`0`/`''`), which a "null-rejecting" predicate like `t2.id = t3.id` still matches; trusting it
    /// would unlock unsound assoc/asscom reorderings, e.g. `(t1 LEFT JOIN t2) LEFT JOIN t3` becoming
    /// `t1 LEFT JOIN (t2 LEFT JOIN t3)`, which changes the result.
    BitSet cda_nr_rels;
    for (const auto * old_node : join_expression)
    {
        const auto & new_node_entry = node_mapping.try_emplace(old_node, old_node);
        const auto * new_node = new_node_entry.first->second;
        auto & edge = query_graph.join_edges.emplace_back(new_node, query_graph.expression_actions);
        /// The operator of this join step, pushed to `conflict_ops` below.
        query_graph.join_edge_ops.push_back(query_graph.conflict_ops.size());
        query_graph.join_edge_above_op.push_back(0);

        /// Collect all sources from join expressions
        join_expression_sources |= edge.getSourceRelations();
        cda_nr_rels |= predicateNullRejectingRelations(new_node, query_graph.expression_actions);

        /// ON-clause predicates of an outer join must be applied exactly at the step
        /// that joins the null-supplying side, in its ON clause.
        /// Predicates of inner joins are filters: the optimizer may apply them at any
        /// step where all their source relations are available (as a post-join filter
        /// when that step is an outer join).
        if (isFull(join_kind))
            query_graph.outer_join_conditions[edge] = left_mask | right_mask;
        else if (isRight(join_kind))
            query_graph.outer_join_conditions[edge] = left_mask;
        else if (isLeft(join_kind))
            query_graph.outer_join_conditions[edge] = right_mask;
    }

    /// Capture this operator for the CD-A conflict detector before `join_expression_sources` is
    /// stripped of the null-supplying singleton below. `left_mask`/`right_mask` are this
    /// operator's two input subtrees in the current (sub)graph's local numbering; `nel` is the
    /// full set of relations the ON clause references. Records are shifted into global numbering
    /// by `uniteGraphs`.
    query_graph.conflict_ops.push_back(ConflictJoinOp{left_mask, right_mask, join_expression_sources, cda_nr_rels, join_kind, join_operator.strictness});

    /// A cross product, or an inner join whose condition does not reference both sides (`ON 1`,
    /// `ON t2.x = 5`, which is a cross product followed by a filter), links its two sides; see
    /// `QueryGraph::cross_product_links`.
    const bool condition_spans_sides = areIntersecting(join_expression_sources, left_mask) && areIntersecting(join_expression_sources, right_mask);
    if (isCrossOrComma(join_kind) || (isInner(join_kind) && !condition_spans_sides))
        query_graph.cross_product_links.emplace_back(left_mask, right_mask);

    /// `join_kinds` describes a null-supplying side of a single relation. Only the conflict detector
    /// flattens a larger one (see `isFlattenableJoinSide`), and it goes by `conflict_ops` instead; the
    /// relations of such a side are only kept out of column equivalences, and the graph is left to
    /// DPsub. So is a `FULL` join among more than two relations, which the other algorithms can only
    /// swap.
    auto add_null_supplying_side = [&](size_t count, size_t relation, const BitSet & side)
    {
        if (count == 1)
        {
            join_expression_sources.set(relation, false);
            query_graph.join_kinds[relation] = std::make_pair(join_expression_sources, join_kind);
            return;
        }
        if (!for_conflict_detector)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "JoinStepLogical with {} join must have exactly one input on its null-supplying side, but has {}",
                toString(join_kind), count);
        query_graph.null_supplying_subtree_relations |= side;
        query_graph.requires_conflict_detector = true;
    };
    if (isRightOrFull(join_kind))
        add_null_supplying_side(lhs_count, 0, left_mask);
    if (isLeftOrFull(join_kind))
        add_null_supplying_side(rhs_count, total_inputs - 1, right_mask);
    if (isFull(join_kind) && total_inputs > 2)
        query_graph.requires_conflict_detector = true;

    if (!residual_filter.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Residual filter is not supported in join reorder");
}

static VectorWithMemoryTracking<DPJoinEntry *> getJoinTreePostOrderSequence(DPJoinEntryPtr root)
{
    VectorWithMemoryTracking<DPJoinEntry *> result;
    result.reserve(root->relations.count() * 2);

    VectorWithMemoryTracking<DPJoinEntry *> stack;
    stack.push_back(root.get());

    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();

        if (!node->isLeaf())
        {
            if (!node->left || !node->right)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Join node should have both left and right children");

            /// In post-order, we want LEFT -> RIGHT -> NODE
            /// Since we're using a stack (LIFO), we push RIGHT then LEFT
            stack.push_back(node->right.get());
            stack.push_back(node->left.get());
        }

        result.push_back(node);
    }

    /// Reverse the order to get post-order traversal
    std::reverse(result.begin(), result.end());

    return result;
}

/// Find single input node that is parent of the node
/// Only aliases and cast/toNullable functions are allowed in the path, otherwise an logical error is thrown
static const ActionsDAG::Node * trackInputColumn(const ActionsDAG::Node * node)
{
    while (!node->children.empty())
    {

        if (node->type == ActionsDAG::ActionType::FUNCTION)
        {
            const auto & function_name = node->function_base->getName();
            if (function_name != "toNullable" && function_name != "_CAST" && function_name != "CAST")
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Node {} is a function '{}', expected toNullable or CAST",
                    node->result_name, function_name);
        }

        size_t non_const_children = 0;
        for (const auto * child_node : node->children)
        {
            if (child_node->type == ActionsDAG::ActionType::COLUMN)
                continue;
            node = child_node;
            non_const_children++;
        }

        if (non_const_children != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Node {} has {} non const children, expected 1", node->result_name, non_const_children);
    }
    return node;
}

constexpr bool isSwapOnlyJoinKind(JoinKind kind)
{
    return kind == JoinKind::Full;
}

constexpr bool isSwapOnlyJoinStrictness(JoinStrictness strictness)
{
    return strictness == JoinStrictness::Any || strictness == JoinStrictness::Semi || strictness == JoinStrictness::Anti;
}

/// The first node at or below `node` that is not an expression or filter, renaming `name` along; nullptr if the column is computed.
static const QueryPlan::Node * findColumnThroughRenames(const QueryPlan::Node & node, String & name)
{
    const auto * current = &node;
    while (true)
    {
        const ActionsDAG * dag = nullptr;
        if (const auto * expression = typeid_cast<const ExpressionStep *>(current->step.get()))
            dag = &expression->getExpression();
        else if (const auto * filter = typeid_cast<const FilterStep *>(current->step.get()))
            dag = &filter->getExpression();
        else
            return current;
        if (current->children.size() != 1)
            return nullptr;

        const auto * output = dag->tryFindInOutputs(name);
        if (!output)
            return nullptr;
        while (output->type == ActionsDAG::ActionType::ALIAS)
            output = output->children.front();
        if (output->type != ActionsDAG::ActionType::INPUT)
            return nullptr;
        name = output->result_name;
        current = current->children.front();
    }
}

/// Whether the column `name` of `node` is the column `column` of the read below, only renamed by expressions and filters: a
/// key `optimizeJoinByShards` can split by, which matches it to the primary key exactly, not through a monotonic function.
static bool isReadColumn(const QueryPlan::Node & node, const QueryPlan::Node & reading, String name, const String & column)
{
    return findColumnThroughRenames(node, name) == &reading && name == column;
}

/// Whether `columns` of `node` include all the columns of the sorting key of the `MergeTree` table it reads.
static bool coversSortingKey(const QueryPlan::Node & node, const NameSet & columns)
{
    const QueryPlan::Node * reading_node = nullptr;
    NameSet read_columns;
    for (String name : columns)
    {
        const auto * current = findColumnThroughRenames(node, name);
        if (!current || !typeid_cast<const ReadFromMergeTree *>(current->step.get()))
            continue;
        reading_node = current;
        read_columns.insert(name);
    }
    if (!reading_node)
        return false;
    const auto & sorting_key = typeid_cast<const ReadFromMergeTree &>(*reading_node->step).getStorageMetadata()->getSortingKey();
    return !sorting_key.column_names.empty()
        && std::ranges::all_of(sorting_key.column_names, [&](const auto & name) { return read_columns.contains(name); });
}

/// For each input, the longest sequence of its `candidates` columns that `optimizeReadInOrder` could read it in order of.
static VectorWithMemoryTracking<QueryGraph::ReadInOrder> findReadInOrderPrefixes(
    const VectorWithMemoryTracking<QueryPlan::Node *> & inputs, const SortingStep::Settings & sorting_settings, const VectorWithMemoryTracking<NameSet> & candidates)
{
    /// A longer sequence only matters for a join on all of its columns, and joins on more keys are rare.
    constexpr size_t max_prefix_size = 8;

    VectorWithMemoryTracking<QueryGraph::ReadInOrder> prefixes(inputs.size());
    for (size_t i = 0; i < inputs.size() && i < candidates.size(); ++i)
    {
        const auto & header = inputs[i]->step->getOutputHeader();
        Names columns;
        for (const auto & column : candidates[i])
            if (header->has(column))
                columns.push_back(column);
        if (columns.empty())
            continue;
        auto * reading_node = findReadingStepForReadInOrder(*inputs[i], /*read_in_order_through_join=*/ false);
        if (!reading_node)
        {
            std::ranges::sort(columns);
            for (const auto & column : columns)
            {
                String name = column;
                const auto * join_node = findColumnThroughRenames(*inputs[i], name);
                const auto * join = join_node ? typeid_cast<const JoinStepLogical *>(join_node->step.get()) : nullptr;
                if (!join || !join->getPlannedMergeOrder() || join->getPlannedMergeOrder()->column != name)
                    continue;
                const auto & order = *join->getPlannedMergeOrder();
                prefixes[i] = {.prefix = {column}, .primary_key_prefix = static_cast<size_t>(order.sharded), .from_join = true};
                break;
            }
            continue;
        }
        auto * reading = typeid_cast<ReadFromMergeTree *>(reading_node->step.get());
        if (!reading || reading->isParallelReadingFromReplicas())
            continue;

        /// Whether the input can be read in order of all of `names`: storage key columns fixed by a filter do not count.
        auto is_read_in_order = [&](const Names & names)
        {
            SortDescription sort_description;
            for (const auto & name : names)
                sort_description.emplace_back(name);
            SortingStep sorting(header, sort_description, 0, sorting_settings);
            auto order = getInputOrderIfReadInOrderIsUseful(sorting, reading->getStorageMetadata()->getSortingKey(), *inputs[i]);
            return order && order->direction == 1 && order->sort_description_for_merging.size() >= names.size();
        };

        const auto & primary_key = reading->getStorageMetadata()->getPrimaryKey();

        std::ranges::sort(columns);
        auto & prefix = prefixes[i].prefix;
        for (const auto & first : columns)
        {
            if (!is_read_in_order({first}))
                continue;
            prefix = {first};
            /// Extend by the next column of the storage order among the candidates.
            for (bool extended = true; extended && prefix.size() < max_prefix_size;)
            {
                extended = false;
                for (const auto & next : columns)
                {
                    if (std::ranges::contains(prefix, next))
                        continue;
                    prefix.push_back(next);
                    extended = is_read_in_order(prefix);
                    if (extended)
                        break;
                    prefix.pop_back();
                }
            }
            /// The range split uses the leading primary key columns themselves, of types it supports.
            auto & usable = prefixes[i].primary_key_prefix;
            while (!reading->isQueryWithFinal() && usable < prefix.size() && usable < primary_key.column_names.size()
                && isSafePrimaryDataKeyType(*primary_key.data_types[usable])
                && isReadColumn(*inputs[i], *reading_node, prefix[usable], primary_key.column_names[usable]))
                ++usable;
            break;
        }
    }
    return prefixes;
}

static QueryPlan::Node chooseJoinOrder(QueryGraphBuilder query_graph_builder, QueryPlan::Nodes & nodes, JoinStrictness join_strictness, JoinSetOperation set_operation, bool keep_sides)
{
    const bool disjunctions_optimization_applied = query_graph_builder.disjunctions_optimization_applied;

    QueryGraph query_graph;
    query_graph.relation_stats = std::move(query_graph_builder.relation_stats);
    query_graph.edges = std::move(query_graph_builder.join_edges);
    query_graph.edge_conflict_ops = std::move(query_graph_builder.join_edge_ops);
    query_graph.edge_above_conflict_op = std::move(query_graph_builder.join_edge_above_op);
    BitSet null_supplying_relations;
    for (const auto & [relation, restriction] : query_graph_builder.join_kinds)
        if (restriction.second != JoinKind::Inner)
            null_supplying_relations.set(relation);
    query_graph.join_kinds = std::move(query_graph_builder.join_kinds);
    query_graph.outer_join_conditions = std::move(query_graph_builder.outer_join_conditions);
    query_graph.conflict_ops = std::move(query_graph_builder.conflict_ops);
    query_graph.semi_anti_flattened = query_graph_builder.context->allow_semi_anti_flattening;
    query_graph.join_strictness = join_strictness;
    query_graph.null_supplying_subtree_relations = std::move(query_graph_builder.null_supplying_subtree_relations);
    query_graph.cross_product_links = std::move(query_graph_builder.cross_product_links);
    query_graph.requires_conflict_detector = query_graph_builder.requires_conflict_detector
        || (query_graph.semi_anti_flattened
            && std::ranges::any_of(query_graph.conflict_ops, [](const auto & op) { return op.strictness != JoinStrictness::All; }));
    for (size_t i = 0; i < query_graph_builder.inputs.size(); ++i)
    {
        if (typeid_cast<const JoinStepLogicalLookup *>(query_graph_builder.inputs[i]->step.get()))
            query_graph.prepared_storage_relations.set(i);
    }

    query_graph.covers_sorting_key = [inputs = query_graph_builder.inputs](size_t relation, const NameSet & columns)
    {
        return relation < inputs.size() && coversSortingKey(*inputs[relation], columns);
    };

    /// The joins of this graph may become sort-merge joins unless their own `join_algorithm` is explicit without it.
    if (const auto & context = *query_graph_builder.context; context.optimization_settings.query_plan_join_order_use_interesting_orders)
    {
        const auto & join_settings = context.join_settings;
        /// An explicit `join_algorithm` is a priority list: the optimizer does not choose another algorithm over it.
        query_graph.use_interesting_orders = join_settings.hasDefaultJoinAlgorithms();
        /// `CreateSetAndFilterOnTheFlyStep` (`max_rows_in_set_to_optimize_join`) prevents reading in order.
        if (query_graph.use_interesting_orders && context.optimization_settings.read_in_order && join_settings.max_rows_in_set_to_optimize_join == 0)
            query_graph.find_read_in_order_prefixes = [inputs = query_graph_builder.inputs, sorting_settings = context.sorting_settings](
                const VectorWithMemoryTracking<NameSet> & candidates) { return findReadInOrderPrefixes(inputs, sorting_settings, candidates); };
    }

    LOG_DEBUG(&Poco::Logger::get("QueryPlanOptimizations"), "Optimizing join order for query graph with {} relations", query_graph.relation_stats.size());

    UnorderedMapWithMemoryTracking<BitSet, RelationEstimateInfo> relation_infos;
    Strings relations_without_statistics;
    Strings relations_estimated_from_data_lake_metadata;
    VectorWithMemoryTracking<UInt8> leaf_imprecise(query_graph.relation_stats.size());
    VectorWithMemoryTracking<UInt8> leaf_without_statistics(query_graph.relation_stats.size());
    for (size_t i = 0; i < query_graph.relation_stats.size(); ++i)
    {
        const auto & rel = query_graph.relation_stats[i];
        leaf_imprecise[i] = rel.imprecise_estimate;
        leaf_without_statistics[i] = isMissingStatisticsSource(rel.source);

        relation_infos[BitSet().set(i)] = RelationEstimateInfo{
            .name = rel.table_name.empty() ? fmt::format("R{}", i) : rel.table_name,
            .estimated_rows = rel.estimated_rows,
            .source = rel.source,
            .imprecise_estimate = rel.imprecise_estimate,
            .rows_exact = rel.rows_exact,
            .composite = rel.composite,
            .column_stats = rel.column_stats,
            .estimate_assumes_unique_key = rel.estimate_assumes_unique_key};

        if (isMissingStatisticsSource(rel.source))
            relations_without_statistics.push_back(rel.table_name.empty() ? fmt::format("table{}", i) : rel.table_name);
        else if (rel.source == RowEstimateSource::DataLakeMetadata && rel.imprecise_estimate && rel.column_stats.empty())
            relations_estimated_from_data_lake_metadata.push_back(rel.table_name.empty() ? fmt::format("table{}", i) : rel.table_name);
    }

    /// `ALTER TABLE ... MATERIALIZE STATISTICS` does not apply to data lake tables, so they get their own message.
    if (!relations_estimated_from_data_lake_metadata.empty())
        LOG_DEBUG(
            getLogger("optimizeJoin"),
            "Join order optimization uses imprecise row count estimates derived from data lake metadata "
            "(for example Iceberg manifest files) for the following relation(s): {}. They have no column statistics "
            "for join reordering, so the chosen join order may be suboptimal",
            fmt::join(relations_estimated_from_data_lake_metadata, ", "));

    /// The listed names can be aliases or subquery labels, so no concrete `ALTER` command is suggested.
    if (!relations_without_statistics.empty())
        LOG_DEBUG(
            getLogger("optimizeJoin"),
            "Join order optimization uses imprecise row count estimates derived from the primary index "
            "because the following relation(s) have no column statistics available for join reordering: {}. "
            "The chosen join order may be suboptimal. Consider creating column statistics for the joined tables "
            "(for example, `ALTER TABLE <table> MATERIALIZE STATISTICS ALL`) and enabling the 'use_statistics' setting",
            fmt::join(relations_without_statistics, ", "));

    auto global_expression_actions = std::move(query_graph_builder.expression_actions);
    auto global_actions_dag = global_expression_actions.getActionsDAG();
    if (!global_actions_dag)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Global expression actions DAG is not set");

#ifndef NDEBUG
    {
        /// Each input of the graph reads a column of its relation.
        SharedHeaders relation_headers;
        for (const auto * input_node : query_graph_builder.inputs)
            relation_headers.push_back(input_node->step->getOutputHeader());
        std::ignore = global_expression_actions.inputsByRelation(relation_headers);
    }
#endif

    const auto & optimization_settings = query_graph_builder.context->optimization_settings;
    ++optimization_settings.join_reorder_next_cluster_id;
    const UInt64 cluster_id = optimization_settings.join_reorder_next_cluster_id;

    std::optional<bool> join_swap_table = optimization_settings.join_swap_table;
    if (!join_swap_table && query_graph.relation_stats.size() == 2
        && std::ranges::any_of(query_graph.relation_stats, [](const RelationStats & relation) { return relation.estimate_assumes_unique_key; }))
        join_swap_table = false;
    query_graph.join_swap_table = join_swap_table;

    auto optimized = optimizeJoinOrder(std::move(query_graph), optimization_settings);
    auto sequence = getJoinTreePostOrderSequence(optimized);

    if (sequence.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join tree is empty");

    /// Mapping from node to maximal step position where it is used
    /// It's used to drop unused expressions
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> usage_level_map;
    {
        DequeWithMemoryTracking<std::pair<const ActionsDAG::Node *, size_t>> stack;

        /// Join expressions used by i-th join step
        for (size_t i = 0; i < sequence.size(); ++i)
        {
            const auto & entry = sequence[i];
            for (const auto & action : entry->join_operator.expression)
                stack.emplace_back(action.getNode(), i);
            for (const auto & action : entry->join_operator.residual_filter)
                stack.emplace_back(action.getNode(), i);
        }
        /// Outputs at the end
        for (const auto & out : global_actions_dag->getOutputs())
            stack.emplace_back(out, sequence.size());

        while (!stack.empty())
        {
            auto [node, level] = stack.back();
            stack.pop_back();

            /// Stack is sorted with respect to level
            /// If we processed node it means that it and its children used by higher level
            auto [_, inserted] = usage_level_map.try_emplace(node, level);
            if (!inserted)
                continue;

            for (const auto * child : node->children)
                stack.push_back(std::make_pair(child, level));
        }
    }

    StackWithMemoryTracking<QueryPlan::Node *> node_stack;
    auto & input_nodes = query_graph_builder.inputs;

    /// For each join built here: the position in its header of each node of `current_input_nodes` that it returns.
    UnorderedMapWithMemoryTracking<const QueryPlan::Node *, UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t>> rebuilt_output_positions;

    if (!query_graph_builder.context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "QueryGraphBuilder context is not set");

    auto join_settings = std::move(query_graph_builder.context->join_settings);
    auto sorting_settings = std::move(query_graph_builder.context->sorting_settings);

    /// A hash join row store reads `avg_bytes` of its right `String` columns, which joins do not change and narrowed relations lack.
    const bool add_right_string_column_stats
        = query_graph_builder.context->join_condition_columns.has_value() && join_settings.enable_hash_join_row_store;
    UnorderedMapWithMemoryTracking<size_t, UnorderedMapWithMemoryTracking<String, ColumnStats>> string_column_stats_of_relations;
    auto get_right_relation_info = [&](const BitSet & right_rels)
    {
        RelationEstimateInfo info = relation_infos[right_rels];
        if (!add_right_string_column_stats)
            return info;

        for (const size_t relation : right_rels)
        {
            auto [string_column_stats, inserted] = string_column_stats_of_relations.try_emplace(relation);
            const auto & relation_info = relation_infos.at(BitSet().set(relation));
            /// Statistics from a hint or randomized ones are not estimated from the read.
            if (inserted
                && (relation_info.source == RowEstimateSource::Statistics || relation_info.source == RowEstimateSource::HashTableCache))
            {
                NameSet missing_columns = getStringColumnNames(*input_nodes[relation]->step->getOutputHeader());
                std::erase_if(missing_columns, [&](const String & name) { return relation_info.column_stats.contains(name); });
                if (!missing_columns.empty())
                    string_column_stats->second = estimateReadRowsCount(
                        *input_nodes[relation],
                        RelationStatsOptions{
                            .find_single_node_read = &optimization_settings.find_single_node_read,
                            .required_columns = &missing_columns,
                            .only_avg_bytes = true})
                        .column_stats;
            }
            for (const auto & [name, stats] : string_column_stats->second)
                info.column_stats.try_emplace(name, stats);
        }
        return info;
    };

    /// After applying OUTER joins some columns may change their types (in case of join_use_nulls or JOIN USING)
    /// We need to track this change, this map tracks input columns and how they are transformed
    /// Each next step uses mapped columns as inputs

    /// Input in global dag -> it's position
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> input_node_map;

    /// input_position -> (relation no, input)
    VectorWithMemoryTracking<std::pair<size_t, const ActionsDAG::Node *>> current_input_nodes;

    const auto & global_inputs = global_actions_dag->getInputs();
    for (size_t input_idx = 0; input_idx < global_inputs.size(); ++input_idx)
    {
        const auto * input = global_inputs[input_idx];
        auto src_rels = JoinActionRef(input, global_expression_actions).getSourceRelations();
        auto rel_idx = src_rels.getSingleBit();
        if (!rel_idx.has_value())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Input node {} has {} source relations, expected 1", input->result_name, toString(src_rels));

        current_input_nodes.emplace_back(rel_idx.value(), input);
        input_node_map[input] = input_idx;
    }

    /// Decide once whether this graph's per-entry strictnesses are authoritative. `buildPhysicalPlan`
    /// leaves every DP entry `All` except a semi/anti join that a conflict detector (CD-A/CD-C)
    /// admitted while reordering, which carries its own strictness. If any entry carries a specific
    /// (non-`All`) strictness the graph is mixed -- inner joins around a reordered semi/anti join,
    /// which may be nested anywhere, even under an inner top join -- and each entry's own strictness
    /// must be kept. Otherwise the graph is uniform and its single `join_strictness` must be stamped
    /// onto the reconstructed joins (e.g. an ANY/SEMI/ANTI join that was only swapped, or the whole
    /// graph under the default greedy algorithm, which never populates per-entry strictness).
    bool graph_has_mixed_strictness = false;
    for (const auto * seq_entry : sequence)
        if (!seq_entry->isLeaf() && seq_entry->join_operator.strictness != JoinStrictness::All)
            graph_has_mixed_strictness = true;

    for (size_t entry_idx = 0; entry_idx < sequence.size(); ++entry_idx)
    {
        auto * entry = sequence[entry_idx];
        if (entry->isLeaf())
        {
            /// Base relation, use this step as input node
            size_t relation_id = safe_cast<size_t>(entry->relation_id);
            if (relation_id >= input_nodes.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid relation id: {}, input nodes size: {}", relation_id, input_nodes.size());
            node_stack.push(input_nodes[relation_id]);
        }
        else
        {
            /// Combine two nodes from the stack into a single join operation
            auto * left_child_node = node_stack.top();
            node_stack.pop();
            auto * right_child_node = node_stack.top();
            node_stack.pop();

            auto join_operator = std::move(entry->join_operator);
            /// The join operator is rebuilt, and a set-operation join is always the only join of its graph.
            join_operator.set_operation = set_operation;
            /// See `graph_has_mixed_strictness` above: keep each entry's own strictness in a mixed
            /// graph, otherwise stamp the graph's single strictness.
            if (!graph_has_mixed_strictness)
                join_operator.strictness = join_strictness;

            /// The optimizer reconstructs an unconnected Inner pair (e.g. `INNER JOIN ... ON 1`,
            /// which produces no join edges) as Cross. That is equivalent only for ALL strictness:
            /// a Cross join ignores strictness, so `ANY INNER JOIN ... ON 1` would degrade to a full
            /// cartesian product. Restore Inner so that the physical join falls back to the
            /// constant-key join (`__lhs_const = __rhs_const`) that preserves strictness semantics.
            /// Goes by this join's own strictness: in a graph of mixed strictness (a reordered
            /// semi/anti join) a cross product among its plain joins is `All` and stays `Cross`.
            if (join_operator.strictness != JoinStrictness::All && join_operator.kind == JoinKind::Cross)
                join_operator.kind = JoinKind::Inner;
            auto left_rels = entry->left->relations;
            auto right_rels = entry->right->relations;

            bool has_prepared_storage_at_right = bool(typeid_cast<const JoinStepLogicalLookup *>(right_child_node->step.get()));
            bool has_prepared_storage_at_left = bool(typeid_cast<const JoinStepLogicalLookup *>(left_child_node->step.get()));

            auto lhs_estimation = entry->left->estimated_rows;
            auto rhs_estimation = entry->right->estimated_rows;

            bool swap_on_sizes = join_swap_table.has_value()
                ? join_swap_table.value()
                : entry->join_method == JoinMethod::Hash && lhs_estimation && rhs_estimation
                    && lhs_estimation.value() < rhs_estimation.value();

            bool flip_join = has_prepared_storage_at_left || (!has_prepared_storage_at_right && swap_on_sizes);
            /// A merge join keeps the sides the optimizer chose, the later joins rely on the order of its left input.
            if (entry->join_method == JoinMethod::Merge)
                flip_join = false;

            /// At the time of writing, we're not able to swap inputs for ANY or SEMI partial merge join, because it only supports inner or left joins, but not right
            /// ANTI partial merge join is not supported for any join kind
            const bool partial_merge_join_can_be_selected = std::ranges::any_of(
                join_settings.join_algorithms,
                [](JoinAlgorithm alg)
                { return alg == JoinAlgorithm::PARTIAL_MERGE || alg == JoinAlgorithm::PREFER_PARTIAL_MERGE || alg == JoinAlgorithm::AUTO; });
            const bool should_worry_about_partial_merge_join = partial_merge_join_can_be_selected
                && (!MergeJoin::isSupported(join_operator.kind, join_operator.strictness)
                    || !MergeJoin::isSupported(reverseJoinKind(join_operator.kind), join_operator.strictness));
            bool skip_flip_any_join = join_settings.join_any_take_last_row && join_operator.strictness == JoinStrictness::Any;
            const bool suitable_swap_only_join = isSwapOnlyJoinStrictness(join_operator.strictness)
                && !should_worry_about_partial_merge_join
                && !skip_flip_any_join;
            if (join_operator.strictness != JoinStrictness::All && !suitable_swap_only_join)
                flip_join = false;

            /// A set-operation graph has only its two arms, and relation 0 is the first arm: put it on the left.
            if (keep_sides)
                flip_join = !left_rels.test(0);

            if (flip_join)
            {
                /// For hash joins, we want to keep the smaller side on the right
                std::swap(left_rels, right_rels);
                std::swap(left_child_node, right_child_node);
                join_operator.kind = reverseJoinKind(join_operator.kind);
            }

            const bool estimate_assumes_unique_key = joinEstimateAssumesUniqueKey(
                entry->selectivity_assumes_unique_key, join_operator.kind, join_operator.strictness,
                relation_infos[left_rels].estimate_assumes_unique_key, relation_infos[right_rels].estimate_assumes_unique_key);

            auto left_header_ptr = left_child_node->step->getOutputHeader();
            auto right_header_ptr = right_child_node->step->getOutputHeader();

            ActionsDAG::NodeRawConstPtrs required_output_nodes;

            /// input pos -> new input node
            UnorderedMapWithMemoryTracking<size_t, const ActionsDAG::Node *> current_step_type_changes;

            /// NULL padding applies where the relation is joined alone; other type changes only after all predicates on original columns.
            const bool is_last_step = entry_idx + 1 == sequence.size();
            for (const auto & [relation, new_inputs] : query_graph_builder.type_changes)
            {
                const bool joined_alone = left_rels.getSingleBit() == relation || right_rels.getSingleBit() == relation;
                if (!(null_supplying_relations.test(relation) ? joined_alone : is_last_step))
                    continue;
                for (const auto * new_input : new_inputs)
                {
                    const auto * input_node = trackInputColumn(new_input);
                    auto it = input_node_map.find(input_node);
                    if (it == input_node_map.end())
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} not found in inputs of dag {}", input_node->result_name, global_actions_dag->dumpDAG());
                    current_step_type_changes[it->second] = new_input;
                }
            }

            /// A relation reads the columns of its header at the slots of the graph inputs.
            /// A join built here returns the nodes at the positions that it recorded.
            const std::array child_nodes{left_child_node, right_child_node};
            const auto get_child_slot = [&](size_t rel_idx, const ActionsDAG::Node * input_node) -> JoinInputSlot
            {
                const size_t side = left_rels.test(rel_idx) ? 0 : 1;
                auto rebuilt_it = rebuilt_output_positions.find(child_nodes[side]);
                if (rebuilt_it == rebuilt_output_positions.end())
                    return {side, global_expression_actions.getInputSlot(input_node).position};

                auto position_it = rebuilt_it->second.find(input_node);
                if (position_it == rebuilt_it->second.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Column {} is not returned by the {} input of a reordered join", input_node->result_name, side == 0 ? "left" : "right");
                return {side, position_it->second};
            };

            auto joined_mask = entry->relations;
            ActionsDAG::NodeMapping current_inputs;
            JoinExpressionActions::InputSlots current_input_slots;
            for (size_t input_pos = 0; input_pos < current_input_nodes.size(); ++input_pos)
            {
                auto [rel_idx, input_node] = current_input_nodes[input_pos];
                if (!joined_mask.test(rel_idx) || !input_node)
                    continue;

                current_inputs[input_node] = input_node;
                current_input_slots[input_node] = get_child_slot(rel_idx, input_node);

                const auto * out_node = input_node;
                if (auto it2 = current_step_type_changes.find(input_pos); it2 != current_step_type_changes.end())
                    out_node = it2->second;
                /// add input (possibly which changed type) to required output
                required_output_nodes.push_back(out_node);
            }

            /// Only this join reads the outputs of its two inputs.
            for (const auto * child_node : child_nodes)
                rebuilt_output_positions.erase(child_node);

            for (const auto & action : join_operator.expression)
                required_output_nodes.push_back(action.getNode());
            for (const auto & action : join_operator.residual_filter)
                required_output_nodes.push_back(action.getNode());

            if (entry_idx == sequence.size() - 1)
            {
                for (const auto * output_node : global_actions_dag->getOutputs())
                    required_output_nodes.push_back(output_node);
            }

            /// Each input of the folded DAG reads one of `current_inputs`, so it gets the slot of that node.
            ActionsDAG::NodeMapping folded_inputs;
            auto folded_dag = ActionsDAG::foldActionsByProjection(current_inputs, required_output_nodes, /*substitutions=*/ {}, &folded_inputs);
            JoinExpressionActions::InputSlots folded_input_slots;
            for (const auto & [folded_input, current_input] : folded_inputs)
                folded_input_slots.emplace(folded_input, current_input_slots.at(current_input));

            JoinExpressionActions current_expression_actions(std::move(folded_dag), std::move(folded_input_slots));

            auto current_dag = current_expression_actions.getActionsDAG();
            auto & dag_outputs = current_dag->getOutputs();
            if (required_output_nodes.size() != dag_outputs.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Required output nodes size {} does not match current output nodes size in dag {}", required_output_nodes.size(), current_dag->dumpDAG());

            auto join_expression_map = std::ranges::to<ActionsDAG::NodeMapping>(std::views::zip(required_output_nodes, dag_outputs));
            auto remap_action = [&](JoinActionRef & action)
            {
                const auto * mapped_node = join_expression_map[action.getNode()];
                if (!mapped_node)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Node {} not found in current dag {}", action.getNode()->result_name, current_dag->dumpDAG());
                action = JoinActionRef(mapped_node, current_expression_actions);
            };
            for (auto & action : join_operator.expression)
                remap_action(action);
            for (auto & action : join_operator.residual_filter)
                remap_action(action);

            /// Setup outputs after join
            dag_outputs.clear();
            for (auto [input_pos, new_input] : current_step_type_changes)
            {
                current_input_nodes.at(input_pos).second = new_input;
            }

            UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> output_positions;

            const ActionsDAG::Node * first_dropped_node = nullptr;
            size_t first_dropped_node_pos = 0;
            /// Columns returned from JOIN is input with possibly corrected type
            for (size_t input_pos = 0; input_pos < current_input_nodes.size(); ++input_pos)
            {
                auto & [rel_idx, input_node] = current_input_nodes[input_pos];
                if (!joined_mask.test(rel_idx) || !input_node)
                    continue;

                if (usage_level_map[input_node] <= entry_idx)
                {
                    if (!first_dropped_node)
                    {
                        auto mapped_it = join_expression_map.find(input_node);
                        if (mapped_it == join_expression_map.end())
                            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column '{}' not found in join expression map", input_node->result_name);
                        first_dropped_node = mapped_it->second;
                        first_dropped_node_pos = input_pos;
                    }
                    input_node = nullptr;
                    continue;
                }

                auto mapped_it = join_expression_map.find(input_node);
                if (mapped_it == join_expression_map.end())
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Column '{}' not found in join expression map", input_node->result_name);
                output_positions.emplace(input_node, dag_outputs.size());
                dag_outputs.push_back(mapped_it->second);
            }
            auto actions_after_join = dag_outputs;

            /// Last step, output should correspond to the global actions DAG
            if (entry_idx == sequence.size() - 1)
            {
                dag_outputs.clear();
                for (const auto * output_node : global_actions_dag->getOutputs())
                {
                    auto mapped_it = join_expression_map.find(output_node);
                    if (mapped_it == join_expression_map.end())
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column '{}' not found in join expression map", output_node->result_name);
                    dag_outputs.push_back(mapped_it->second);
                    /// The join returns only the dummy constant (it keeps the row count of its blocks); other constants are
                    /// computed after the join, which pads a returned column with defaults for the rows without a match.
                    if (mapped_it->second->type == ActionsDAG::ActionType::COLUMN
                        && JoinStepLogical::isDummyResultColumn(*mapped_it->second))
                        actions_after_join.push_back(mapped_it->second);
                }
            }

            if (actions_after_join.empty())
            {
                if (!first_dropped_node)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "No columns returned from join: {}", current_dag->dumpDAG());
                actions_after_join.push_back(first_dropped_node);
            }

            if (dag_outputs.empty())
            {
                if (!first_dropped_node)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "No columns returned from join: {}", current_dag->dumpDAG());
                output_positions.emplace(first_dropped_node, dag_outputs.size());
                dag_outputs.push_back(first_dropped_node);
                current_input_nodes.at(first_dropped_node_pos).second = first_dropped_node;
            }

            auto join_step = std::make_unique<JoinStepLogical>(
                left_header_ptr,
                right_header_ptr,
                std::move(join_operator),
                std::move(current_expression_actions),
                actions_after_join,
                join_settings,
                sorting_settings);

            join_step->setDisjunctionsOptimizationApplied(disjunctions_optimization_applied);
            /// The physical join runs it, with the user's `join_algorithm` list as its fallback.
            if (entry->join_method == JoinMethod::Merge)
            {
                join_step->setPlannedAlgorithm(JoinAlgorithm::FULL_SORTING_MERGE);
                join_step->setPlannedMergeOrder({entry->merge_order_column, entry->sharded});
            }

            /// Diagnostic only: a join is imprecise if any of its leaves was (see `leaf_imprecise` above).
            bool imprecise_estimate = false;
            bool estimated_without_statistics = false;
            for (size_t i = 0; i < leaf_imprecise.size(); ++i)
            {
                if (entry->relations.test(i))
                {
                    imprecise_estimate |= leaf_imprecise[i];
                    estimated_without_statistics |= leaf_without_statistics[i];
                }
            }

            join_step->setInputRelations(relation_infos[left_rels], get_right_relation_info(right_rels));
            relation_infos[entry->relations] = RelationEstimateInfo{
                .name = join_step->getReadableRelationName(),
                .estimated_rows = entry->estimated_rows,
                .imprecise_estimate = imprecise_estimate,
                .composite = true,
                .column_stats = entry->column_stats,
                .estimate_assumes_unique_key = estimate_assumes_unique_key};

            join_step->setOptimized(
                entry->estimated_rows, entry->column_stats, imprecise_estimate, entry->cost, entry->selectivity, cluster_id,
                estimate_assumes_unique_key);
            join_step->setEstimatedWithoutStatistics(estimated_without_statistics);

            auto & new_node = nodes.emplace_back();
            if (!is_last_step)
                rebuilt_output_positions.emplace(&new_node, std::move(output_positions));

            auto join_cache_keys = query_graph_builder.context->statistics_context
                .deriveCacheKeysForNewJoin(left_child_node, right_child_node, new_node, *join_step);
            if (join_cache_keys.right_key)
                join_step->setRightHashTableCacheKey(join_cache_keys.right_key);
            if (join_cache_keys.output_key)
                join_step->setJoinOutputCacheKey(join_cache_keys.output_key);

            new_node.step = std::move(join_step);
            new_node.children = {left_child_node, right_child_node};
            node_stack.push(&new_node);
        }
    }

    if (node_stack.size() != 1 || node_stack.top() != &nodes.back())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Illegal join sequence produced: [{}]",
            fmt::join(sequence | std::views::transform([](const auto * e) { return e ? e->dump() : "null"; }), ", "));

    /// Return the current node by value and remove it from the nodes list
    /// Caller may put the node back into the list if needed or replace existing node
    auto result = std::move(nodes.back());
    nodes.pop_back();
    return result;
}

/// The columns of a join graph as the join order optimizer would see them.
struct JoinGraphColumns
{
    /// The output headers of the relations.
    VectorWithMemoryTracking<SharedHeader> relation_headers;
    /// The columns the graph computes from those of its relations: the outputs of its joins and of the
    /// expressions merged into it that are not just their inputs.
    ActionsDAG::NodeRawConstPtrs computed_columns;
    /// The names that the chains of expressions and filters merged over flattened child joins add to the
    /// columns of those joins: kept filter columns, aliases, computed expressions.
    Names chain_introduced_names;
};

static void collectJoinGraphRelationHeaders(
    const QueryPlan::Node * node,
    int join_steps_limit,
    const JoinSettings & join_settings,
    bool merge_expression_into_join,
    bool merge_filters_into_join,
    JoinGraphColumns & columns,
    bool allow_semi_anti_children,
    bool below_null_supplying);

/// Appends the outputs of a join or an expression that are computed, not passed through from its inputs.
static void addComputedColumns(const ActionsDAG::NodeRawConstPtrs & outputs, JoinGraphColumns & columns)
{
    for (const auto * output : outputs)
    {
        if (output->type != ActionsDAG::ActionType::INPUT && output->type != ActionsDAG::ActionType::COLUMN)
            columns.computed_columns.push_back(output);
    }
}

/// Mirrors `buildQueryGraph` for a single join node: collects the `JoinGraphColumns` of the relations
/// that the join order optimizer would produce for it (descending into flattenable child joins).
/// `allow_semi_anti_children` must match `addChildQueryGraph`'s flatten gate so this header shadow
/// stays in sync when CD-A semi/anti reordering is enabled.
static void collectJoinGraphRelationHeadersForJoin(
    const QueryPlan::Node & join_node,
    int join_steps_limit,
    const JoinSettings & join_settings,
    bool merge_expression_into_join,
    bool merge_filters_into_join,
    JoinGraphColumns & columns,
    bool allow_semi_anti_children,
    bool below_null_supplying = false)
{
    const auto * join_step = typeid_cast<const JoinStepLogical *>(join_node.step.get());
    if (!join_step || join_node.children.size() != 2)
    {
        columns.relation_headers.push_back(join_node.step->getOutputHeader());
        return;
    }

    /// Only the top join of the graph has such outputs: a child join with them is not flattened.
    addComputedColumns(join_step->getActionsAfterJoin(), columns);

    const auto join_kind = join_step->getJoinOperator().kind;
    const auto type_changing_sides = join_step->typeChangingSides();

    const bool allow_left_subgraph = !type_changing_sides.contains(JoinTableSide::Left)
        && isFlattenableJoinSide(join_kind, JoinTableSide::Left, allow_semi_anti_children);
    const size_t lhs_before = columns.relation_headers.size();
    collectJoinGraphRelationHeaders(
        join_node.children[0], allow_left_subgraph ? join_steps_limit - 1 : 0, join_settings, merge_expression_into_join,
        merge_filters_into_join, columns, allow_semi_anti_children,
        below_null_supplying || isNullSupplyingSide(join_kind, JoinTableSide::Left));
    const size_t lhs_count = columns.relation_headers.size() - lhs_before;

    const bool allow_right_subgraph = !type_changing_sides.contains(JoinTableSide::Right)
        && isFlattenableJoinSide(join_kind, JoinTableSide::Right, allow_semi_anti_children)
        && !(lhs_count == 1 && inputHeadersShareColumnName(*join_step));
    collectJoinGraphRelationHeaders(
        join_node.children[1], allow_right_subgraph ? static_cast<int>(join_steps_limit - lhs_count) : 0, join_settings,
        merge_expression_into_join, merge_filters_into_join, columns, allow_semi_anti_children,
        below_null_supplying || isNullSupplyingSide(join_kind, JoinTableSide::Right));
}

/// Mirrors `addChildQueryGraph`: either flattens a child join into multiple relations, or treats
/// the (possibly expression/filter-step-peeled) node as a single relation and records its output header.
static void collectJoinGraphRelationHeaders(
    const QueryPlan::Node * node,
    int join_steps_limit,
    const JoinSettings & join_settings,
    bool merge_expression_into_join,
    bool merge_filters_into_join,
    JoinGraphColumns & columns,
    bool allow_semi_anti_children,
    bool below_null_supplying)
{
    /// Look through a chain of mergeable Expression/Filter steps to find a flattenable join below,
    /// the same way `addChildQueryGraph` does, see `isMergeableStepAboveJoin`. The header of the
    /// original node is used when the node below is not a flattenable join.
    const QueryPlan::Node * join_candidate
        = peelMergeableStepsAboveJoin(node, merge_expression_into_join, merge_filters_into_join, below_null_supplying);

    if (const auto * child_join_step = typeid_cast<const JoinStepLogical *>(join_candidate->step.get());
        child_join_step && !child_join_step->isOptimized())
    {
        /// Keep in sync with `addChildQueryGraph`.
        const bool allow_child_join_kind = isFlattenableChildJoin(child_join_step->getJoinOperator(), allow_semi_anti_children)
            && child_join_step->typeChangingSides().empty();

        if (child_join_step->getJoinSettings() == join_settings && join_steps_limit > 1 && allow_child_join_kind)
        {
            /// The expressions and filters of the chain are merged into the graph, over the flattened child join.
            for (const auto * chain_node = node; chain_node != join_candidate; chain_node = chain_node->children[0])
            {
                if (const auto * expression_step = typeid_cast<const ExpressionStep *>(chain_node->step.get()))
                    addComputedColumns(expression_step->getExpression().getOutputs(), columns);
                else if (const auto * filter_step = typeid_cast<const FilterStep *>(chain_node->step.get()))
                    addComputedColumns(filter_step->getExpression().getOutputs(), columns);
            }
            collectJoinGraphRelationHeadersForJoin(
                *join_candidate, join_steps_limit, join_settings, merge_expression_into_join, merge_filters_into_join,
                columns, allow_semi_anti_children, below_null_supplying);

            /// The surviving outputs of the peeled chain (kept filter columns, aliases, computed
            /// expressions) are merged into the flattened graph too, and the parent join's inputs
            /// are matched against them by name. Record the names the chain introduces on top of
            /// the child join's own columns, so a collision with any relation's column is detected.
            const auto & chain_top_header = node->step->getOutputHeader();
            const auto & child_join_header = join_candidate->step->getOutputHeader();
            if (node != join_candidate && chain_top_header)
            {
                UnorderedMapWithMemoryTracking<std::string_view, size_t> child_name_counts;
                if (child_join_header)
                    for (const auto & column : *child_join_header)
                        ++child_name_counts[column.name];

                for (const auto & column : *chain_top_header)
                {
                    if (auto it = child_name_counts.find(column.name); it != child_name_counts.end() && it->second > 0)
                        --it->second;
                    else
                        columns.chain_introduced_names.push_back(column.name);
                }
            }
            return;
        }
    }

    columns.relation_headers.push_back(node->step->getOutputHeader());
}

/// Whether the column only changes the type of an input of the same name, like `toNullable` does for
/// `join_use_nulls`. Reordering replaces that input with it, so the two never meet in one join.
static bool keepsNameOfItsInput(const ActionsDAG::Node & column)
{
    const auto * node = &column;
    while (node->type != ActionsDAG::ActionType::INPUT)
    {
        const ActionsDAG::Node * argument = nullptr;
        for (const auto * child : node->children)
        {
            if (child->type == ActionsDAG::ActionType::COLUMN)
                continue;
            if (argument)
                return false;
            argument = child;
        }
        if (!argument)
            return false;
        node = argument;
    }
    return node->result_name == column.result_name;
}

/// The physical join and the readers of a serialized plan find the columns of a reconstructed join by
/// name, so the names must be unique across the two sides of every reconstructed join. When two
/// relations in the join graph share a column name, reordering can place them on opposite sides of a
/// reconstructed join and hit a `LOGICAL_ERROR`. This can happen, for example, when parallel replicas or
/// distributed query rewriting reuses table identifiers (e.g. both relations produce `__table1`), or when
/// scalar subquery results collide with join table aliases. The unoptimized join handles such names
/// correctly, so detect this up front and skip the reordering in that case.
/// A computed column must not take another's name either: a view numbers its tables on its own, so an outer
/// rename can produce the name of a column inside it, and a reordered join returning both confuses its parent.
static bool joinGraphHasOverlappingColumnNames(
    const QueryPlan::Node & join_node,
    int join_steps_limit,
    const JoinSettings & join_settings,
    bool merge_expression_into_join,
    bool merge_filters_into_join,
    bool allow_semi_anti_children)
{
    JoinGraphColumns columns;
    collectJoinGraphRelationHeadersForJoin(
        join_node, join_steps_limit, join_settings, merge_expression_into_join, merge_filters_into_join, columns,
        allow_semi_anti_children);

    UnorderedSetWithMemoryTracking<std::string_view> seen_names;
    for (const auto & header : columns.relation_headers)
    {
        if (!header)
            continue;
        for (const auto & column : *header)
        {
            if (!seen_names.insert(column.name).second)
                return true;
        }
    }

    UnorderedSetWithMemoryTracking<std::string_view> computed_names;
    for (const auto * column : columns.computed_columns)
    {
        computed_names.insert(column->result_name);
        if (!keepsNameOfItsInput(*column) && !seen_names.insert(column->result_name).second)
            return true;
    }
    /// A computed column is also introduced by its chain: check such a name only once.
    for (const auto & name : columns.chain_introduced_names)
    {
        if (!computed_names.contains(name) && !seen_names.insert(name).second)
            return true;
    }
    return false;
}

void markJoinInputsSortedByKey(QueryPlan::Node & node)
{
    auto * join_step = typeid_cast<JoinStepLogical *>(node.step.get());
    if (!join_step || node.children.size() != 2)
        return;

    /// Whether the input can be read in the order of its column: the sorting key of its table starts with it, possibly after
    /// columns that a filter fixes.
    auto is_sorted_by = [&](QueryPlan::Node & input, const String & column)
    {
        auto * reading_node = findReadingStepForReadInOrder(input, /*read_in_order_through_join=*/ false);
        auto * reading = reading_node ? typeid_cast<ReadFromMergeTree *>(reading_node->step.get()) : nullptr;
        if (!reading)
            return false;
        SortDescription sort_description;
        sort_description.emplace_back(column);
        SortingStep sorting(input.step->getOutputHeader(), sort_description, 0, join_step->getSortingSettings());
        auto order = getInputOrderIfReadInOrderIsUseful(sorting, reading->getStorageMetadata()->getSortingKey(), input);
        return order && !order->sort_description_for_merging.empty();
    };

    for (const auto & condition : join_step->getJoinOperator().expression)
    {
        auto [op, lhs, rhs] = condition.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals)
            continue;
        if (lhs.fromRight())
            std::swap(lhs, rhs);
        lhs = lhs.resolveAliases();
        rhs = rhs.resolveAliases();
        if (lhs.fromLeft() && rhs.fromRight() && lhs.getNode()->type == ActionsDAG::ActionType::INPUT
            && rhs.getNode()->type == ActionsDAG::ActionType::INPUT
            && is_sorted_by(*node.children[0], lhs.getColumnName()) && is_sorted_by(*node.children[1], rhs.getColumnName()))
        {
            join_step->setInputsSortedByKey(true);
            return;
        }
    }
}

/// The inputs that the join conditions under `root` read, and the columns that a projection merged into the join graph
/// traces them to (see `traceActionsDAGLineage`): a join graph looks up the statistics of a relation by these names only.
static NameSet collectJoinConditionColumns(const QueryPlan::Node & root)
{
    NameSet columns;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    StackWithMemoryTracking<const ActionsDAG::Node *> actions_to_visit;
    StackWithMemoryTracking<const QueryPlan::Node *> plan_nodes_to_visit;
    plan_nodes_to_visit.push(&root);
    while (!plan_nodes_to_visit.empty())
    {
        const auto * plan_node = plan_nodes_to_visit.top();
        plan_nodes_to_visit.pop();
        for (const auto * child : plan_node->children)
            plan_nodes_to_visit.push(child);

        if (const auto * expression_step = typeid_cast<const ExpressionStep *>(plan_node->step.get()))
        {
            for (const auto * output : expression_step->getExpression().getOutputs())
            {
                if (!columns.contains(output->result_name))
                    continue;
                const ActionsDAG::Node * node = output;
                while (node->type != ActionsDAG::ActionType::INPUT && describeActionsDAGLineageHop(*node))
                    node = node->children.front();
                if (node->type == ActionsDAG::ActionType::INPUT)
                    columns.insert(node->result_name);
            }
            continue;
        }

        const auto * join_step = typeid_cast<const JoinStepLogical *>(plan_node->step.get());
        if (!join_step)
            continue;

        for (const auto & condition : join_step->getJoinOperator().expression)
            actions_to_visit.push(condition.getNode());
        while (!actions_to_visit.empty())
        {
            const auto * action = actions_to_visit.top();
            actions_to_visit.pop();
            if (!visited.insert(action).second)
                continue;
            if (action->type == ActionsDAG::ActionType::INPUT)
                columns.insert(action->result_name);
            for (const auto * child : action->children)
                actions_to_visit.push(child);
        }
    }
    return columns;
}

void optimizeJoinLogical(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    auto * join_step = typeid_cast<JoinStepLogical *>(node.step.get());
    if (!join_step || join_step->isOptimized())
        return;

    if (node.children.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "JoinStepLogical should have exactly 2 children, but has {}", node.children.size());

    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::JoinOptimizeMicroseconds);
    optimizeJoinLogicalImpl(join_step, node, nodes, optimization_settings, /*narrow_relation_statistics=*/true);
}

/// The planner casts the second arm of `INTERSECT` to the types of the first arm only if `IDataType::equals` says that
/// they are different, and `equals` ignores the time zone of `DateTime`, `Bool` vs `UInt8` and the parameters of
/// aggregate functions. A swapped join returns the columns of the second arm, so with such keys it keeps its sides.
static bool keysHaveSameTypes(const JoinOperator & join_operator)
{
    return std::ranges::all_of(join_operator.expression, [](const JoinActionRef & key)
    {
        auto [op, left, right] = key.asBinaryPredicate();
        return isSameType(*left.getNode()->result_type, *right.getNode()->result_type);
    });
}

void optimizeJoinLogicalImpl(
    JoinStepLogical * join_step,
    QueryPlan::Node & node,
    QueryPlan::Nodes & nodes,
    const QueryPlanOptimizationSettings & optimization_settings,
    bool narrow_relation_statistics)
{
    for (auto * child : node.children)
    {
        if (auto * lookup_step = typeid_cast<JoinStepLogicalLookup *>(child->step.get()))
            lookup_step->optimize(optimization_settings);
    }

    const auto & join_operator = join_step->getJoinOperator();
    auto strictness = join_operator.strictness;
    auto kind = join_operator.kind;
    auto locality = join_operator.locality;
    const auto set_operation = join_operator.set_operation;
    if (!optimization_settings.query_plan_optimize_join_order_limit
        || (strictness != JoinStrictness::All && !isSwapOnlyJoinStrictness(strictness))
        || locality != JoinLocality::Unspecified
        || kind == JoinKind::Paste
        || !join_operator.residual_filter.empty()
    )
    {
        join_step->setOptimized();
        return;
    }

    int query_graph_size_limit = safe_cast<int>(optimization_settings.query_plan_optimize_join_order_limit);

    /// With a conflict detector (CD) the group of tables is built for DPsub: semi/anti and outer joins
    /// come in with both of their sides (see `isFlattenableJoinSide`). Only DPsub can plan such a
    /// group, and it turns down more tables than `DPSUB_MAX_RELATIONS`. So count the tables the group
    /// would end up with, and build it the ordinary way when there are too many: greedy can then take
    /// it over, whole, instead of it being cut down to a size DPsub accepts.
    /// A set-operation join must see the whole rows of its arms, so it is not flattened together with the joins inside
    /// the arms: with ANY and ANTI strictness it can only be swapped.
    bool reorder_semi_anti = set_operation == JoinSetOperation::None && conflictDetectorReordersSemiAnti(optimization_settings);
    if (reorder_semi_anti)
    {
        JoinGraphColumns flattened;
        collectJoinGraphRelationHeadersForJoin(
            node, query_graph_size_limit, join_step->getJoinSettings(),
            optimization_settings.merge_expression_into_join, optimization_settings.merge_filters_into_join, flattened,
            /*allow_semi_anti_children=*/ true);
        reorder_semi_anti = flattened.relation_headers.size() <= DPSUB_MAX_RELATIONS;
    }

    /// For CD, semi/anti and `FULL` joins are fully reorderable rather than swap-only, so they keep the
    /// full graph size limit. The `ANY` strictness stays capped, as CD does not model it.
    const bool cd_reorders_top = reorder_semi_anti
        && (strictness == JoinStrictness::Semi || strictness == JoinStrictness::Anti || isFull(kind));
    if ((set_operation != JoinSetOperation::None || isSwapOnlyJoinStrictness(strictness) || isSwapOnlyJoinKind(kind))
        && query_graph_size_limit > 2 && !cd_reorders_top)
        /// Do not reorder joins, only allow swap
        query_graph_size_limit = 2;

    /// Skip join order optimization when the join graph contains relations with overlapping column
    /// names, which the readers by name of a reconstructed join do not support. See the comment
    /// on `joinGraphHasOverlappingColumnNames`. This generalizes a check over the immediate children to
    /// the whole flattened relation set, so it also covers overlaps that only appear after flattening.
    if (joinGraphHasOverlappingColumnNames(
            node, query_graph_size_limit, join_step->getJoinSettings(),
            optimization_settings.merge_expression_into_join, optimization_settings.merge_filters_into_join, reorder_semi_anti))
    {
        join_step->setOptimized();
        return;
    }

    QueryGraphBuilder query_graph_builder(optimization_settings, node, join_step->getJoinSettings(), join_step->getSortingSettings());
    query_graph_builder.context->stats_hint = join_step->getTableStatsHint();
    query_graph_builder.context->allow_semi_anti_flattening = reorder_semi_anti;
    /// The distributed planner reads the statistics of any column of a join result.
    if (narrow_relation_statistics && !optimization_settings.make_distributed_plan)
        query_graph_builder.context->join_condition_columns = collectJoinConditionColumns(node);

    /// The step above `node` keeps the input header it took from this join.
    auto replaced_header = node.step->getOutputHeader();

    const bool keep_sides = set_operation == JoinSetOperation::IntersectDistinct && !keysHaveSameTypes(join_operator);
    buildQueryGraph(query_graph_builder, node, nodes, query_graph_size_limit);
    node = chooseJoinOrder(std::move(query_graph_builder), nodes, strictness, set_operation, keep_sides);

    auto reordered_header = node.step->getOutputHeader();
    if (!blocksHaveEqualStructure(*replaced_header, *reordered_header))
    {
        auto converting_dag = ActionsDAG::makeConvertingActions(
            reordered_header->getColumnsWithTypeAndName(),
            replaced_header->getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            nullptr);
        makeExpressionNodeOnTopOf(node, std::move(converting_dag), nodes, makeDescription("Convert reordered join output"));
    }
}

}

}
