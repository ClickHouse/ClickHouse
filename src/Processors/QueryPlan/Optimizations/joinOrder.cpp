#include <Processors/QueryPlan/Optimizations/joinOrder.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/joinOrderAlgorithms.h>
#include <Processors/QueryPlan/Optimizations/joinOrderBitSet.h>
#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <Common/CurrentThread.h>

#include <algorithm>
#include <functional>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#include <Core/Joins.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/ProcessList.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <base/defines.h>


namespace ProfileEvents
{
    extern const Event JoinReorderMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int EXPERIMENTAL_FEATURE_ERROR;
}

LoggerPtr getJoinOrderOptimizerLogger()
{
    static LoggerPtr log = getLogger("JoinOrderOptimizer");
    return log;
}

DPJoinEntry::DPJoinEntry(size_t id, std::optional<UInt64> rows, UnorderedMapWithMemoryTracking<String, ColumnStats> column_stats_)
    : relations()
    , cost(0.0)
    , estimated_rows(rows)
    , column_stats(std::move(column_stats_))
    , relation_id(static_cast<int>(id))
{
    relations.set(id);
}

DPJoinEntry::DPJoinEntry(DPJoinEntryPtr lhs,
        DPJoinEntryPtr rhs,
        double cost_,
        double selectivity_,
        std::optional<UInt64> cardinality_,
        JoinOperator join_operator_,
        JoinMethod join_method_)
    : relations(lhs->relations | rhs->relations)
    , left(std::move(lhs))
    , right(std::move(rhs))
    , cost(cost_)
    , selectivity(selectivity_)
    , estimated_rows(cardinality_)
    , join_operator(std::move(join_operator_))
    , join_method(join_method_)
{
    /// Merge column stats from both children, then update NDVs for equi-join key columns.
    column_stats = left->column_stats;
    column_stats.insert(right->column_stats.begin(), right->column_stats.end());

    for (const auto & predicate : join_operator.expression)
    {
        auto [op, left_node, right_node] = predicate.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals)
            continue;

        if (left_node.fromRight() && right_node.fromLeft())
            std::swap(left_node, right_node);
        if (!left_node.fromLeft() || !right_node.fromRight())
            continue;

        const auto & left_col = left_node.getColumnName();
        const auto & right_col = right_node.getColumnName();
        auto left_it = column_stats.find(left_col);
        auto right_it = column_stats.find(right_col);

        if (left_it != column_stats.end() && right_it != column_stats.end())
        {
            QueryPlanOptimizations::updateJoinKeyDistinctCounts(
                left_it->second,
                right_it->second,
                join_operator.kind,
                join_operator.strictness);
        }
    }

    /// Cap all NDVs at the estimated output rows. The estimate is not a proven row-count upper bound,
    /// so an NDV reduced by it is no longer a proven upper bound either.
    if (cardinality_)
    {
        for (auto & [_, stats] : column_stats)
        {
            if (stats.num_distinct_values > *cardinality_)
            {
                stats.num_distinct_values = *cardinality_;
                stats.ndv_provenance.add(EstimatedRowCountClamp);
            }
        }
    }
}

bool DPJoinEntry::isLeaf() const { return !left && !right; }

/// Resolve a JoinActionRef to an INPUT node suitable for equivalence tracking.
/// Returns nullopt if the ref is not a simple single-relation INPUT column.
static std::optional<JoinActionRef> resolveInput(const JoinActionRef & ref)
{
    auto resolved = ref.resolveAliases();
    if (resolved.getNode()->type != ActionsDAG::ActionType::INPUT)
        return std::nullopt;
    if (!resolved.getSourceRelations().getSingleBit())
        return std::nullopt;
    return resolved;
}

void QueryGraph::buildColumnEquivalences()
{
    for (const auto & edge : edges)
    {
        if (!edge)
            continue;

        auto [op, lhs, rhs] = edge.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals)
            continue;

        auto lhs_resolved = resolveInput(lhs);
        auto rhs_resolved = resolveInput(rhs);
        if (!lhs_resolved || !rhs_resolved)
            continue;

        /// Only an exact equality is transitive: for `FixedString` x and `String` y, z, `x = y AND x = z` does not imply `y = z`.
        if (!JoinCommon::isExactJoinKeyEquality(lhs_resolved->getType(), rhs_resolved->getType()))
            continue;

        auto lhs_rel = lhs_resolved->getSourceRelations().getSingleBit();
        auto rhs_rel = rhs_resolved->getSourceRelations().getSingleBit();

        /// Skip predicates involving outer-joined relations: when a LEFT/RIGHT/FULL JOIN
        /// doesn't match, the outer side produces NULLs, so the equality doesn't hold
        /// for all rows and the transitive equivalence would be invalid.
        auto lhs_it = join_kinds.find(*lhs_rel);
        auto rhs_it = join_kinds.find(*rhs_rel);
        if ((lhs_it != join_kinds.end() && !isInner(lhs_it->second.second))
            || (rhs_it != join_kinds.end() && !isInner(rhs_it->second.second)))
            continue;
        if (null_supplying_subtree_relations.test(*lhs_rel) || null_supplying_subtree_relations.test(*rhs_rel))
            continue;

        if (outer_join_conditions.contains(edge))
            continue;

        column_equivalences.add(*lhs_resolved, *rhs_resolved);

        LOG_TRACE(&Poco::Logger::get("JoinOrderOptimizer"),
            "Column equivalence: relation {} `{}` = relation {} `{}`",
            *lhs_rel, lhs_resolved->getColumnName(), *rhs_rel, rhs_resolved->getColumnName());
    }
}

bool QueryGraph::areTransitivelyConnected(const BitSet & left, const BitSet & right) const
{
    for (const auto & [member, equiv_class] : column_equivalences.getMembersInOrder())
    {
        auto member_rel = member.getSourceRelations().getSingleBit();

        if (!member_rel || !left.test(*member_rel))
            continue;

        if (!equiv_class)
            continue;

        for (const auto & other : *equiv_class)
        {
            auto other_rel = other.getSourceRelations().getSingleBit();
            if (other_rel && right.test(*other_rel))
                return true;
        }
    }
    return false;
}

/// Post-process the join tree to remove redundant predicates and synthesize missing ones.
///
/// Walks bottom-up building equivalence classes from each join step's predicates.
/// At each step:
///   1. Remove predicates whose endpoints are already equivalent from child joins.
///      Non-redundant predicates are added to the equivalence classes immediately,
///      so later predicates at the same step can also be detected as redundant.
///   2. At an inner join, synthesize one predicate per equivalence class spanning the left
///      and right subtrees that the remaining predicates do not connect. If predicates remain,
///      only for classes whose members have one type up to Nullable and LowCardinality
///      (equality across types is not transitive), and not when a side is a prepared storage.
static void cleanupJoinPredicates(
    const DPJoinEntryPtr & root,
    const EquivalenceClasses<JoinActionRef> & column_equivalences,
    const BitSet & prepared_storage_relations)
{
    using EquivClasses = EquivalenceClasses<JoinActionRef>;

    auto is_prepared_storage = [&](const DPJoinEntryPtr & side)
    {
        auto relation = side->relations.getSingleBit();
        return relation && prepared_storage_relations.test(*relation);
    };

    auto has_single_type = [](const EquivClasses::Class & members)
    {
        auto type = removeLowCardinalityAndNullable(members.front().getType());
        return std::ranges::all_of(members, [&](const JoinActionRef & member)
        {
            return removeLowCardinalityAndNullable(member.getType())->equals(*type);
        });
    };

    std::function<EquivClasses(const DPJoinEntryPtr &)> process =
        [&](const DPJoinEntryPtr & entry) -> EquivClasses
    {
        if (entry->isLeaf())
            return {};

        /// Merge equivalence classes from both children.
        auto equiv = process(entry->left);
        equiv.merge(process(entry->right));

        /// Phase 1: Remove redundant predicates.
        auto & expressions = entry->join_operator.expression;
        bool is_inner = isInner(entry->join_operator.kind);

        std::erase_if(expressions, [&](const JoinActionRef & predicate)
        {
            auto [op, lhs, rhs] = predicate.asBinaryPredicate();
            if (op != JoinConditionOperator::Equals)
                return false;

            auto lhs_resolved = resolveInput(lhs);
            auto rhs_resolved = resolveInput(rhs);
            if (!lhs_resolved || !rhs_resolved)
                return false;

            /// Same rule as in `buildColumnEquivalences`: such a predicate is neither redundant nor a source of equivalences.
            if (!JoinCommon::isExactJoinKeyEquality(lhs_resolved->getType(), rhs_resolved->getType()))
                return false;

            auto lhs_class = equiv.getClass(*lhs_resolved);
            auto rhs_class = equiv.getClass(*rhs_resolved);
            if (lhs_class && rhs_class && lhs_class == rhs_class)
            {
                auto lhs_rel = lhs_resolved->getSourceRelations().getSingleBit();
                auto rhs_rel = rhs_resolved->getSourceRelations().getSingleBit();
                LOG_TRACE(&Poco::Logger::get("JoinOrderOptimizer"),
                    "Removed redundant join predicate: relation {} `{}` = relation {} `{}`",
                    lhs_rel ? *lhs_rel : 0, lhs_resolved->getColumnName(),
                    rhs_rel ? *rhs_rel : 0, rhs_resolved->getColumnName());
                return true;
            }

            /// Only propagate equivalences from inner joins to the parent;
            /// outer join equality holds only for matching rows
            /// and would be invalid for NULL-padded non-matching rows.
            if (is_inner)
                equiv.add(*lhs_resolved, *rhs_resolved);
            return false;
        });

        /// Phase 2: Synthesize predicates for equivalence classes spanning both subtrees.
        const bool has_predicates = !expressions.empty();
        if (is_inner && !(has_predicates && (is_prepared_storage(entry->left) || is_prepared_storage(entry->right))))
        {
            const auto & left_rels = entry->left->relations;
            const auto & right_rels = entry->right->relations;

            auto is_from = [](const BitSet & rels, const JoinActionRef & member)
            {
                auto rel = member.getSourceRelations().getSingleBit();
                return rel && rels.test(*rel);
            };

            auto is_connected = [&](const EquivClasses::Class & members)
            {
                for (const auto & lhs : members)
                {
                    auto lhs_class = is_from(left_rels, lhs) ? equiv.getClass(lhs) : nullptr;
                    if (!lhs_class)
                        continue;
                    for (const auto & rhs : members)
                        if (is_from(right_rels, rhs) && equiv.getClass(rhs) == lhs_class)
                            return true;
                }
                return false;
            };

            using ConstClassPtr = EquivClasses::ConstClassPtr;
            UnorderedSetWithMemoryTracking<ConstClassPtr> visited;

            for (const auto & [member, equiv_class] : column_equivalences.getMembersInOrder())
            {
                auto member_rel = member.getSourceRelations().getSingleBit();
                if (!member_rel || !left_rels.test(*member_rel))
                    continue;

                if (!equiv_class || !visited.insert(equiv_class).second)
                    continue;

                if (has_predicates && (is_connected(*equiv_class) || !has_single_type(*equiv_class)))
                    continue;

                for (const auto & other : *equiv_class)
                {
                    auto other_rel = other.getSourceRelations().getSingleBit();
                    if (!other_rel || !right_rels.test(*other_rel))
                        continue;

                    expressions.push_back(JoinActionRef::transform(
                        {member, other},
                        JoinActionRef::AddFunction(JoinConditionOperator::Equals)));
                    equiv.add(member, other);

                    LOG_TRACE(&Poco::Logger::get("JoinOrderOptimizer"),
                        "Synthesized transitive predicate: relation {} `{}` = relation {} `{}`",
                        *member_rel, member.getColumnName(), *other_rel, other.getColumnName());
                    /// One predicate per equivalence class is enough for connectivity.
                    break;
                }
            }
        }

        return equiv;
    };

    process(root);
}

String DPJoinEntry::dump() const
{
    if (isLeaf())
        return fmt::format("Leaf({})", relation_id);
    return fmt::format("Join({})", fmt::join(relations, ","));
}

class JoinOrderOptimizer
{
public:
    JoinOrderOptimizer(QueryGraph query_graph_, const std::vector<JoinOrderAlgorithm> & enabled_algorithms_, UInt64 max_searched_plans_) // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `QueryPlanOptimizationSettings::query_plan_optimize_join_order_algorithm` is std::vector
        : query_graph(std::move(query_graph_))
        , max_searched_plans(max_searched_plans_)
        , enabled_algorithms(enabled_algorithms_)
    {
        auto context = CurrentThread::tryGetQueryContext();
        if (context)
        {
            query_status = context->getProcessListElementSafe();
            interactive_cancel_callback = context->getInteractiveCancelCallback();
        }
    }

    std::shared_ptr<DPJoinEntry> solve();

private:
    QueryGraph query_graph;
    const UInt64 max_searched_plans;
    const std::vector<JoinOrderAlgorithm> enabled_algorithms; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `QueryPlanOptimizationSettings::query_plan_optimize_join_order_algorithm` is std::vector
    LoggerPtr log = DB::getJoinOrderOptimizerLogger();
    QueryStatusPtr query_status;
    std::function<bool()> interactive_cancel_callback;
};

/// The tables of a join graph and the joins of its original tree, for an exception message.
static String dumpJoinGraph(const QueryGraph & query_graph)
{
    WriteBufferFromOwnString out;
    out << "relations:";
    for (size_t i = 0; i < query_graph.relation_stats.size(); ++i)
        out << (i ? ", " : " ") << i << " " << query_graph.relation_stats[i].table_name;
    out << "; joins:";
    for (size_t i = 0; i < query_graph.conflict_ops.size(); ++i)
    {
        const auto & op = query_graph.conflict_ops[i];
        out << (i ? ", " : " ") << toString(op.strictness) << " " << toString(op.kind)
            << " " << toString(op.left) << " x " << toString(op.right);
    }
    return out.str();
}

std::shared_ptr<DPJoinEntry> JoinOrderOptimizer::solve()
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::JoinReorderMicroseconds);

    std::shared_ptr<DPJoinEntry> best_plan;

    /// Only DPsub with a conflict detector may plan a graph that `join_kinds` does not describe (see
    /// `requires_conflict_detector`); another algorithm would reorder its semi/anti and outer joins
    /// as if they were inner joins and quietly change the answer. It should never come to that, but
    /// the damage would be wrong rows, so fail loudly rather than silently.
    for (const auto & algorithm : enabled_algorithms)
    {
        if (query_graph.requires_conflict_detector && algorithm != JoinOrderAlgorithm::DPSUB)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Join order algorithm {} cannot plan a join graph that only DPsub with a conflict detector can reorder. "
                "This graph should not have reached it. Join graph: {}", toString(algorithm), dumpJoinGraph(query_graph));

        LOG_TRACE(log, "Solving join order using {} algorithm", toString(algorithm));
        switch (algorithm)
        {
            case JoinOrderAlgorithm::DPSUB:
                best_plan = solveDPSubJoinOrder(query_graph);
                break;
            case JoinOrderAlgorithm::DPSIZE:
                best_plan = solveDPSizeJoinOrder(query_graph, max_searched_plans, query_status, interactive_cancel_callback);
                break;
            case JoinOrderAlgorithm::DPHYP:
                best_plan = solveDPHypJoinOrder(query_graph, max_searched_plans, query_status, interactive_cancel_callback);
                break;
            case JoinOrderAlgorithm::GREEDY:
                best_plan = solveGreedyJoinOrder(query_graph);
                if (!best_plan)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to find a valid join order with greedy algorithm");
                break;
        }

        if (best_plan)
            break;
    }

    if (!best_plan)
        throw Exception(ErrorCodes::EXPERIMENTAL_FEATURE_ERROR,
            "Failed to find a valid join order, try adding 'greedy' algorithm as fallback to query_plan_optimize_join_order_algorithm setting.");

    LOG_TRACE(log, "Optimized join order in {:.2f} ms, best plan cost: {}, estimated cardinality: {}",
        static_cast<double>(watch.elapsed()) / 1000.0, best_plan->cost, best_plan->estimated_rows ? toString(*best_plan->estimated_rows) : "unknown");

    return best_plan;
}

/// Whether the conditions of all the joins connect `left` and `right`, directly or through other relations.
static bool areConnectedByPredicates(const QueryGraph & query_graph, const BitSet & left, const BitSet & right)
{
    BitSet reached = left;
    for (bool grown = true; grown;)
    {
        grown = false;
        for (const auto & edge : query_graph.edges)
        {
            if (!edge)
                continue;
            const auto & relations = edge.getSourceRelations();
            if (areIntersecting(relations, reached) && !isSubsetOf(relations, reached))
            {
                reached = reached | relations;
                grown = true;
            }
        }
    }
    return areIntersecting(reached, right);
}

static bool hasMergeJoin(const DPJoinEntry & entry)
{
    return !entry.isLeaf() && (entry.join_method == JoinMethod::Merge || hasMergeJoin(*entry.left) || hasMergeJoin(*entry.right));
}

/// Replaces subtrees of the written join tree `root` by the plans DPsub has for the same joins, where they use a sort-merge
/// join. Only subtrees of inner joins over relations with a row count: DPsub plans a merge join for nothing else.
static void chooseWrittenJoinMethods(QueryGraph & query_graph, DPJoinEntryPtr & root, const BitSet & relations_without_statistics)
{
    VectorWithMemoryTracking<BitSet> subtrees;
    std::function<bool(const DPJoinEntry &)> collect_subtrees = [&](const DPJoinEntry & entry)
    {
        if (entry.isLeaf())
            return entry.estimated_rows.has_value();
        const bool left = collect_subtrees(*entry.left);
        const bool right = collect_subtrees(*entry.right);
        const auto & join = entry.join_operator;
        if (!left || !right || !(isInner(join.kind) || isCrossOrComma(join.kind)) || join.strictness != JoinStrictness::All)
            return false;
        subtrees.push_back(entry.relations);
        return true;
    };
    collect_subtrees(*root);
    if (subtrees.empty())
        return;

    PlanMemo merge_plans;
    const auto plans = solveDPSubWrittenJoinOrder(query_graph, subtrees);
    for (size_t i = 0; i < plans.size(); ++i)
    {
        if (plans[i] && hasMergeJoin(*plans[i]))
            merge_plans.emplace(subtrees[i], plans[i]);
    }
    if (merge_plans.empty())
        return;

    /// As in `buildWrittenJoinOrder`: no row count for a join over tables without column statistics.
    std::function<void(DPJoinEntry &)> drop_guessed_rows = [&](DPJoinEntry & entry)
    {
        if (entry.isLeaf())
            return;
        if (areIntersecting(entry.relations, relations_without_statistics))
            entry.estimated_rows.reset();
        drop_guessed_rows(*entry.left);
        drop_guessed_rows(*entry.right);
    };

    /// From the root, so that the largest subtree is replaced as a whole.
    std::function<void(DPJoinEntryPtr &)> replace = [&](DPJoinEntryPtr & entry)
    {
        if (entry->isLeaf())
            return;
        if (auto it = merge_plans.find(entry->relations); it != merge_plans.end())
        {
            entry = it->second;
            drop_guessed_rows(*entry);
            return;
        }
        replace(entry->left);
        replace(entry->right);
    };
    replace(root);
}

/// The join tree as the query wrote it: `conflict_ops` lists its joins in post-order, and each join takes the predicates of
/// its own ON clause (`edge_conflict_ops`). With `choose_join_methods` DPsub chooses the methods of the joins, otherwise all
/// are hash joins. Returns nullptr if the written order has a cross product that another order avoids.
static DPJoinEntryPtr buildWrittenJoinOrder(QueryGraph & query_graph, bool choose_join_methods)
{
    if (query_graph.edge_conflict_ops.size() != query_graph.edges.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join graph has {} predicates, but the joins of {} predicates are known",
            query_graph.edges.size(), query_graph.edge_conflict_ops.size());

    PlanMemo entries;
    BitSet relations_without_statistics;
    for (size_t i = 0; i < query_graph.relation_stats.size(); ++i)
    {
        const auto & relation = query_graph.relation_stats[i];
        auto leaf = std::make_shared<DPJoinEntry>(i, relation.estimated_rows, relation.column_stats);
        entries.emplace(leaf->relations, leaf);
        if (isMissingStatisticsSource(relation.source))
            relations_without_statistics.set(i);
    }

    SelectivityCache expression_selectivity;
    DPJoinEntryPtr root;
    for (size_t op_index = 0; op_index < query_graph.conflict_ops.size(); ++op_index)
    {
        const auto & op = query_graph.conflict_ops[op_index];
        const auto left_it = entries.find(op.left);
        const auto right_it = entries.find(op.right);
        if (left_it == entries.end() || right_it == entries.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "An input of join {} of the written join tree is not built yet. Join graph: {}",
                op_index, dumpJoinGraph(query_graph));
        auto left = left_it->second;
        auto right = right_it->second;

        VectorWithMemoryTracking<JoinActionRef *> edges;
        for (size_t i = 0; i < query_graph.edges.size(); ++i)
            if (query_graph.edge_conflict_ops[i] == op_index && query_graph.edges[i])
                edges.push_back(&query_graph.edges[i]);
        const auto selectivity = computeSelectivity(query_graph, entries, expression_selectivity, edges, op.left, op.right);

        JoinKind kind = op.kind;
        if (isInner(kind) || isCrossOrComma(kind))
        {
            /// `cleanupJoinPredicates` gives an inner join between transitively connected sides its condition, so
            /// `a CROSS JOIN b JOIN c ON c.x = a.x AND c.x = b.x` joins `a` and `b` on `a.x = b.x`.
            const bool connected = query_graph.areTransitivelyConnected(op.left, op.right)
                || std::ranges::any_of(edges, [&](const auto * edge)
                {
                    const auto & relations = edge->getSourceRelations();
                    return areIntersecting(relations, op.left) && areIntersecting(relations, op.right);
                });
            /// A cross product is the most expensive join there is, whatever the row counts are.
            if (!connected && areConnectedByPredicates(query_graph, op.left, op.right))
                return nullptr;
            kind = connected || !edges.empty() ? JoinKind::Inner : JoinKind::Cross;
        }

        const double cost = computeJoinCost(left, right, selectivity);
        /// The count of a join over tables without column statistics is a guess, so the join above must not choose its
        /// build side by it. The same holds for a join that is optimized on its own, see `isEstimatedWithoutStatistics`.
        std::optional<UInt64> rows;
        if (!areIntersecting(op.left | op.right, relations_without_statistics))
            rows = estimateJoinCardinality(left->estimated_rows, right->estimated_rows, selectivity, kind, op.strictness);

        JoinOperator join_operator(kind, op.strictness, JoinLocality::Unspecified);
        for (const auto * edge : edges)
            join_operator.expression.push_back(*edge);

        root = std::make_shared<DPJoinEntry>(left, right, cost, selectivity.reported_value, rows, std::move(join_operator));
        entries[root->relations] = root;
    }

    if (!root || root->relations.count() != query_graph.relation_stats.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The written join tree does not join all the relations. Join graph: {}",
            dumpJoinGraph(query_graph));

    if (choose_join_methods)
        chooseWrittenJoinMethods(query_graph, root, relations_without_statistics);
    return root;
}

DPJoinEntryPtr optimizeJoinOrder(QueryGraph query_graph, const QueryPlanOptimizationSettings & optimization_settings)
{
    if (query_graph.relation_stats.size() <= 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "JoinOrderOptimizer: number of relations must be greater than 1");

    EquivalenceClasses<JoinActionRef> column_equivalences;
    if (optimization_settings.enable_join_transitive_predicates)
    {
        query_graph.buildColumnEquivalences();
        column_equivalences = query_graph.column_equivalences;
    }
    auto prepared_storage_relations = query_graph.prepared_storage_relations;

    /// Carry the conflict-detector setting on the graph so DPsub (which only receives the
    /// `QueryGraph`) can decide whether to build its reordering constraints from CD-A/CD-C.
    query_graph.conflict_detector = optimization_settings.query_plan_optimize_join_order_conflict_detector;
    query_graph.join_swap_table = optimization_settings.join_swap_table;
    query_graph.use_interesting_orders = query_graph.use_interesting_orders && optimization_settings.enable_join_transitive_predicates;
    query_graph.reuse_join_output_order = optimization_settings.optimize_sorting_by_input_stream_properties;
    /// The runtime filter skips granules at read time only with `use_skip_indexes_on_data_read`, taken as the query runs it.
    query_graph.runtime_filter_prunes_probe = optimization_settings.enable_join_runtime_filters
        && optimization_settings.enable_join_runtime_filters_index_analysis
        && optimization_settings.use_skip_indexes_on_data_read_at_execution;
    query_graph.shard_merge_by_pk_ranges = optimization_settings.query_plan_join_shard_by_pk_ranges;

    DPJoinEntryPtr best_plan;
    if (query_graph.keep_written_order)
    {
        /// As in a search for the order, only DPsub plans sort-merge joins, and only when it is the algorithm that plans the graph.
        const auto & algorithms = optimization_settings.query_plan_optimize_join_order_algorithm;
        const bool choose_join_methods = query_graph.use_interesting_orders && query_graph.join_strictness == JoinStrictness::All
            && !algorithms.empty() && algorithms.front() == JoinOrderAlgorithm::DPSUB;
        best_plan = buildWrittenJoinOrder(query_graph, choose_join_methods);
        LOG_DEBUG(getJoinOrderOptimizerLogger(),
            "The row count of some of the {} joined relations is unknown without column statistics: {}", query_graph.relation_stats.size(),
            best_plan ? "keeping the written join order" : "but the written join order has an avoidable cross product, reordering");
    }
    if (!best_plan)
    {
        JoinOrderOptimizer reorderer(
            std::move(query_graph),
            optimization_settings.query_plan_optimize_join_order_algorithm,
            optimization_settings.query_plan_optimize_join_order_max_searched_plans);
        best_plan = reorderer.solve();
    }
    if (!best_plan)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to find a valid join order");

    if (optimization_settings.enable_join_transitive_predicates)
        cleanupJoinPredicates(best_plan, column_equivalences, prepared_storage_relations);
    return best_plan;
}

}
