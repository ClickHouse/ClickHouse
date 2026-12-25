#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/WindowFunctionsUtils.h>
#include <Core/Settings.h>
#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Planner/PlannerJoinTree.h>
#include <Planner/PlannerUncorrelatedSubqueries.h>
#include <Planner/Utils.h>
#include <Planner/findQueryForParallelReplicas.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageView.h>
#include <Storages/buildQueryTreeForShard.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <TableFunctions/ITableFunction.h>

namespace DB
{
namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool parallel_replicas_allow_in_with_subquery;
    extern const SettingsBool parallel_replicas_for_non_replicated_merge_tree;
    extern const SettingsBool parallel_replicas_for_queries_with_multiple_tables;
    extern const SettingsBool parallel_replicas_allow_materialized_views;
    extern const SettingsBool serialize_query_plan;
    extern const SettingsBool parallel_replicas_allow_view_over_mergetree;
    extern const SettingsBool parallel_replicas_plan_based;
    extern const SettingsBool query_plan_enable_optimizations;
    extern const SettingsBool query_plan_remove_redundant_sorting;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int UNSUPPORTED_METHOD;
}

static bool isStorageEligibleForParallelReplicas(const StoragePtr & storage, bool has_final, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();

    if (!storage->isMergeTree() && !typeid_cast<const StorageDummy *>(storage.get()))
        return false;

    /// TODO(unique-key): support parallel replicas; this misses a UNIQUE KEY table on a JOIN's non-driving side.
    if (storage->hasUniqueKey())
        return false;

    if (!storage->supportsReplication() && !settings[Setting::parallel_replicas_for_non_replicated_merge_tree])
        return false;

    /// Parallel replicas not supported with FINAL.
    if (has_final)
        return false;

    return true;
}

static bool isTableExpressionNameStillBound(const IQueryTreeNode & table_expression, const ContextPtr & context)
{
    StorageID storage_id = StorageID::createEmpty();
    StoragePtr storage;
    if (const auto * table_node = table_expression.as<TableNode>())
    {
        storage_id = table_node->getStorageID();
        storage = table_node->getStorage();
    }
    else if (const auto * table_function_node = table_expression.as<TableFunctionNode>();
             table_function_node && table_function_node->isResolved() && table_function_node->getParallelReplicasReadID())
    {
        /// The name of the storage that the call resolved to is captured from the storage after the lookup, so it can already
        /// be the name of a rebound table. Look the call up again instead, as a replica does, and compare the storages.
        const auto & resolved_storage = table_function_node->getStorage();
        if (!resolved_storage || typeid_cast<const StorageDummy *>(resolved_storage.get()))
            return true;
        const auto & table_function = table_function_node->getTableFunction();
        return table_function && table_function->tryGetParallelReplicasReadStorage(context) == resolved_storage;
    }

    /// A `StorageDummy` stands for a table of the original query tree, which is the one checked.
    if (!storage || typeid_cast<const StorageDummy *>(storage.get()) || storage_id.database_name.empty()
        || storage_id.database_name == DatabaseCatalog::TEMPORARY_DATABASE)
        return true;

    return ClusterProxy::isTableNameBoundToStorage(storage_id, *storage, context);
}

bool areTableNamesStillBound(const IQueryTreeNode & node, const ContextPtr & context)
{
    std::vector<const IQueryTreeNode *> nodes{&node};
    while (!nodes.empty())
    {
        const auto * current = nodes.back();
        nodes.pop_back();

        if (!isTableExpressionNameStillBound(*current, context))
            return false;

        for (const auto & child : current->getChildren())
        {
            if (child)
                nodes.push_back(child.get());
        }
    }
    return true;
}

/// Not checked on a follower, which would then read the whole table outside of the coordination.
static bool isNameRebound(const IQueryTreeNode & table_expression, const ContextPtr & context)
{
    return !context->getClientInfo().collaborate_with_initiator && !isTableExpressionNameStillBound(table_expression, context);
}

bool isTableNodeEligibleForParallelReplicas(const TableNode & table_node, const StoragePtr & storage, const ContextPtr & context)
{
    const bool has_final = table_node.hasTableExpressionModifiers() && table_node.getTableExpressionModifiers()->hasFinal();
    return isStorageEligibleForParallelReplicas(storage, has_final, context) && !isNameRebound(table_node, context);
}

/// A table function that denotes the same source on every replica (`ITableFunction::getParallelReplicasReadID`)
/// can anchor a parallel-replicas read just like a `TableNode`: every replica resolves the call locally and
/// reads its own copy. A table function that builds a storage of its own cannot - it is not the same table on
/// every replica - so it is not enough for the resolved storage to look like a `MergeTree`.
bool queryTreeSetsAdditionalTableFilters(const IQueryTreeNode * query_tree_node)
{
    std::vector<const IQueryTreeNode *> nodes{query_tree_node};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();

        ContextPtr node_context;
        if (const auto * query_node = node->as<QueryNode>())
            node_context = query_node->getContext();
        else if (const auto * union_node = node->as<UnionNode>())
            node_context = union_node->getContext();
        if (node_context && !node_context->getSettingsRef()[Setting::additional_table_filters].value.empty())
            return true;

        for (const auto & child : node->getChildren())
        {
            if (child)
                nodes.push_back(child.get());
        }
    }
    return false;
}

bool tableFunctionCanDriveParallelReplicasRead(const TableFunctionNode & table_function_node, bool query_sets_additional_table_filters)
{
    if (!table_function_node.getParallelReplicasReadID())
        return false;

    /// A read through a table function is sent to the replicas as query text even with `serialize_query_plan`,
    /// and a replica matches `additional_table_filters` against its own current database, which is not the
    /// initiator's. The filters could match here and not there, so the combination is not distributed. The
    /// text is the whole query, so filters set in any of its subqueries count, not only around this read.
    return !query_sets_additional_table_filters;
}

static bool canUseTableFunctionForParallelReplicas(
    const TableFunctionNode & table_function_node, const IQueryTreeNode * query_tree_root, const ContextPtr & context)
{
    if (!tableFunctionCanDriveParallelReplicasRead(table_function_node, queryTreeSetsAdditionalTableFilters(query_tree_root)))
        return false;

    const bool has_final
        = table_function_node.hasTableExpressionModifiers() && table_function_node.getTableExpressionModifiers()->hasFinal();
    return isStorageEligibleForParallelReplicas(table_function_node.getStorage(), has_final, context)
        && !isNameRebound(table_function_node, context);
}

bool canRunQueryOnEachReplicaShare(const QueryNode & query_node)
{
    return !(query_node.hasGroupBy() || query_node.hasHaving()
        || query_node.hasWindow() || query_node.hasQualify()
        || query_node.hasOrderBy() || query_node.isShuffle() || query_node.isDistinct()
        || query_node.hasLimitByLimit() || query_node.hasLimitByOffset()
        || query_node.hasLimitBy()
        || query_node.hasLimit() || query_node.hasOffset()
        || query_node.hasLimitAfter() || query_node.hasLimitUntil()
        || hasWindowFunctionNodes(query_node.getProjectionNode())
        || hasAggregateFunctionNodes(query_node.getProjectionNode()));
}

bool canUseTableForParallelReplicas(const TableNode & table_node, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    auto storage = table_node.getStorage();

    if (settings[Setting::parallel_replicas_allow_view_over_mergetree])
    {
        const auto * view = typeid_cast<const StorageView *>(storage.get());
        if (view)
        {
            auto underlying_storage = view->getUnderlyingMergeTreeStorageForParallelReplicas(context);
            if (!underlying_storage)
                return false;

            /// The eligibility of the inner table node is checked while unwrapping, but the modifiers of
            /// the outer node - a FINAL on the view itself - are only visible here.
            return isTableNodeEligibleForParallelReplicas(table_node, underlying_storage, context);
        }
    }

    const auto * mv = typeid_cast<const StorageMaterializedView *>(storage.get());
    if (mv)
    {
        if (!settings[Setting::parallel_replicas_allow_materialized_views])
            return false;

        /// Address refreshable MVs separately, currently leads to logical error.
        if (mv->isRefreshable())
            return false;

        storage = mv->getTargetTable();
    }

    return isTableNodeEligibleForParallelReplicas(table_node, storage, context);
}

/// Returns a list of (sub)queries (candidates) which may support parallel replicas.
/// The rule is :
/// subquery has only LEFT / RIGHT / ALL INNER JOIN (or none), and left / right part is MergeTree table or subquery candidate as well.
///
/// Additional checks are required, so we return many candidates. The innermost subquery is on top.
static std::vector<const QueryNode *> getSupportingParallelReplicasQueries(const IQueryTreeNode * query_tree_node, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    const IQueryTreeNode * const query_tree_root = query_tree_node;

    std::vector<const QueryNode *> res;

    /// Context of the enclosing (sub)query: per-subquery SETTINGS can change table eligibility.
    ContextPtr current_context = context;

    while (query_tree_node)
    {
        auto join_tree_node_type = query_tree_node->getNodeType();

        switch (join_tree_node_type)
        {
            case QueryTreeNodeType::TABLE:
            {
                const auto & table_node = query_tree_node->as<TableNode &>();
                if (canUseTableForParallelReplicas(table_node, current_context))
                    return res;

                return {};
            }
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                /// Kept in step with the `TABLE_FUNCTION` case of `findTableForParallelReplicas` below: a node
                /// that can anchor the read there must be able to reach this traversal too, otherwise the
                /// initiator picks an anchor for a query this one has already refused to distribute.
                const auto & table_function_node = query_tree_node->as<TableFunctionNode &>();
                if (canUseTableFunctionForParallelReplicas(table_function_node, query_tree_root, current_context))
                    return res;

                return {};
            }
            case QueryTreeNodeType::QUERY:
            {
                const auto & query_node_to_process = query_tree_node->as<QueryNode &>();
                /// Like a `JOIN`, an `IN` that a step may evaluate with a join.
                if (!settings[Setting::parallel_replicas_for_queries_with_multiple_tables]
                    && mayEvaluateInWithJoin(query_node_to_process))
                    return {};

                current_context = query_node_to_process.getContext();
                query_tree_node = query_node_to_process.getJoinTreeNode().get();
                res.push_back(&query_node_to_process);
                break;
            }
            case QueryTreeNodeType::UNION:
            {
                const auto & union_node = query_tree_node->as<UnionNode &>();
                const auto & union_queries = union_node.getQueries().getNodes();

                if (union_queries.empty())
                    return {};

                current_context = union_node.getContext();
                query_tree_node = union_queries.front().get();
                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                const auto & array_join_node = query_tree_node->as<ArrayJoinNode &>();
                query_tree_node = array_join_node.getTableExpressionNode().get();
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                /// TODO: We can parallelize one table
                return {};
            }
            case QueryTreeNodeType::JOIN:
            {
                if (!settings[Setting::parallel_replicas_for_queries_with_multiple_tables])
                    return {};

                const auto & join_node = query_tree_node->as<JoinNode &>();
                const auto join_kind = join_node.getKind();
                const auto join_strictness = join_node.getStrictness();

                /// Do not apply for non-leftmost RIGHT JOIN
                std::unordered_set<QueryTreeNodeType> supported_table_expression_types = {QueryTreeNodeType::TABLE, QueryTreeNodeType::QUERY, QueryTreeNodeType::UNION};

                if (join_kind == JoinKind::Left || (join_kind == JoinKind::Inner && join_strictness == JoinStrictness::All))
                    query_tree_node = join_node.getLeftTableExpressionNode().get();
                else if (join_kind == JoinKind::Right && join_strictness != JoinStrictness::RightAny
                    && supported_table_expression_types.contains(join_node.getLeftTableExpressionNode()->getNodeType()))
                    /// For RIGHT JOIN the left side is materialized into a temporary table by
                    /// buildQueryTreeForShard, so only the right side survives to be read with replicas.
                    query_tree_node = join_node.getRightTableExpressionNode().get();
                else
                    return {};

                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Unexpected node type for table expression. "
                                "Expected table, table function, query, union, join or array join. Actual {}",
                                query_tree_node->getNodeTypeName());
            }
        }
    }

    return res;
}

class ReplaceTableNodeToDummyVisitor : public InDepthQueryTreeVisitorWithContext<ReplaceTableNodeToDummyVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<ReplaceTableNodeToDummyVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto * table_node = node->as<TableNode>();
        auto * table_function_node = node->as<TableFunctionNode>();

        if (table_node || table_function_node)
        {
            const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
            const auto & storage = storage_snapshot->storage;

            auto storage_dummy = std::make_shared<StorageDummy>(
                storage.getStorageID(),
                /// To preserve information about alias columns, column description must be extracted directly from storage metadata.
                storage_snapshot->metadata->getColumns(),
                storage_snapshot,
                storage.supportsReplication());

            auto dummy_table_node = std::make_shared<TableNode>(std::move(storage_dummy), getContext());
            if (table_node && table_node->hasTableExpressionModifiers())
                dummy_table_node->getTableExpressionModifiers() = table_node->getTableExpressionModifiers();

            dummy_table_node->setAlias(node->getAlias());
            replacement_map.emplace(static_cast<const ITableExpressionNode *>(node.get()), std::move(dummy_table_node));
        }
    }

    IQueryTreeNode::ReplacementMap replacement_map;
};

static QueryTreeNodePtr replaceTablesWithDummyTables(QueryTreeNodePtr query, const ContextPtr & context)
{
    ReplaceTableNodeToDummyVisitor visitor(context);
    visitor.visit(query);

    return query->cloneAndReplace(visitor.replacement_map);
}

/// Does the tree hold anything the walk below cannot answer for, evaluating the whole tree against
/// one context and one branch of every `UNION`?
///
/// - A `UNION`: the walk descends into its first branch and stops, so it says nothing about the
///   others, and the planner does read a later branch with replicas when the first one is not
///   readable - `SELECT a FROM log_table UNION ALL SELECT a FROM mt_table` plans a
///   `ReadFromRemoteParallelReplicas` under its second arm.
/// - A `SETTINGS` clause on a subquery: that subquery is planned with its own context, so it can
///   re-enable what the outer query turned off, and the read below it is then made with replicas
///   although the outer context forbids it. The root's own clause is not a problem - it is in the
///   context the walk is handed.
/// - A table, or a table function such as `view(...)`, whose own storage is not what gets read. A `View` plans its body with its own
///   interpreter, and `getViewContext` clears `enable_parallel_replicas` for it only when
///   `parallel_replicas_allow_view_over_mergetree` let the walk unwrap the view, so with that setting
///   at its default `SELECT sum(a) FROM view_over_mergetree` reads the body with replicas while the
///   walk stopped at the view. An `Alias` forwards reading to its target with the same context and is
///   the same story one step removed, whatever that target turns out to be. A `StorageProxy`, which is
///   how a table of a `lazy_load_tables` database is attached, hides even a plain `MergeTree`: it
///   forwards `supportsReplication` but not `isMergeTree`, so the walk would call such a table
///   ineligible. `StorageTableFunctionProxy`, which is how `CREATE TABLE t AS view(...)` is attached,
///   is worse still: it answers `isView() == false` outright. A `MaterializedView` is included by the
///   same `isView`: the walk does unwrap one to its target, but keyed on the concrete storage, so it
///   misses a target that is itself wrapped.
///
/// The test is the one `validateCorrelatedSubqueries` uses for the same question, for the same reason.
static bool walkCannotAnswerFor(const IQueryTreeNode * root)
{
    std::vector<const IQueryTreeNode *> stack{root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();

        if (node->getNodeType() == QueryTreeNodeType::UNION)
            return true;

        if (node != root)
            if (const auto * query_node = node->as<QueryNode>(); query_node && query_node->hasSettingsChanges())
                return true;

        const auto * table_node = node->as<TableNode>();
        const auto * table_function_node = node->as<TableFunctionNode>();
        if (table_node || table_function_node)
        {
            /// An unresolved table function is unknown too, for want of a storage to ask.
            const auto & storage = table_node ? table_node->getStorage() : table_function_node->getStorage();
            const auto nested_storage = storage ? unwrapStorageProxy(storage) : nullptr;
            if (!nested_storage || nested_storage != storage)
                return true;

            if (nested_storage->isView() || nested_storage->readsFromOtherTables())
                return true;
        }

        for (const auto & child : node->getChildren())
            if (child)
                stack.push_back(child.get());
    }
    return false;
}

bool canQueryPossiblyUseParallelReplicas(const QueryTreeNodePtr & query_tree_node, const ContextPtr & context)
{
    /// The walk below reports the `QUERY` nodes it descended through, so a tree that is a bare table
    /// expression comes back empty however readable that table is, and would be reported ineligible.
    /// The root of a query tree is always a query or a union - `findQueryForParallelReplicas`, the
    /// planner's own entry into the same walk, rejects anything else outright - so state that here
    /// rather than have the answer quietly depend on it.
    chassert(query_tree_node->as<QueryNode>() || query_tree_node->as<UnionNode>());

    /// The plan-based implementation decides where to read with replicas by analyzing the query plan
    /// rather than the query tree, so the walk below does not describe what it will do. Report every
    /// query as possibly eligible there instead of risking a rejection of one it could parallelize.
    if (context->getSettingsRef()[Setting::parallel_replicas_plan_based])
        return true;

    /// Everything below reads one context, so it can only answer for a tree that is planned against
    /// one. Report the rest as possibly eligible - including against the settings check right after,
    /// which a subquery's own `SETTINGS` clause defeats just as well.
    if (walkCannotAnswerFor(query_tree_node.get()))
        return true;

    /// The walk returns an empty stack when nothing in the join tree can be read with replicas: a
    /// non-MergeTree storage, a table function, a `FINAL` modifier, a view that does not resolve to a
    /// MergeTree table, a refreshable materialized view, a non-replicated MergeTree without
    /// `parallel_replicas_for_non_replicated_merge_tree`, or a join the walk cannot descend one side
    /// of - `CROSS`, `FULL`, an `INNER` that is not `ALL`, a `RIGHT` with `RightAny` strictness, and a
    /// `RIGHT` whose left side is not a table, query or union. Note that `RIGHT ANY JOIN` is none of
    /// those: it carries strictness `Any`, not `RightAny` (the old ANY JOIN, see `JoinStrictness`), so
    /// it is admitted here and rejected later, if at all.
    ///
    /// In practice the storage-shaped cases above rarely reach this function: a plan that reads from
    /// them fails `plan_is_simple_enough` in `considerEnablingParallelReplicas` first. What this check
    /// actually saves a candidate plan on is the join-kind and settings cases.
    ///
    /// It is deliberately only the query-tree half of the eligibility rules. The planner disables
    /// parallel replicas for a few more reasons that are not visible here - a correlated subquery
    /// (`DisableParallelReplicasPass`), `IN` with a subquery under
    /// `parallel_replicas_allow_in_with_subquery = 0`, `additional_table_filters` without
    /// `serialize_query_plan`, a `STREAM` modifier - and each of those only costs a missed skip, never a
    /// wrong one.
    return !getSupportingParallelReplicasQueries(query_tree_node.get(), context).empty();
}

#ifdef DUMP_PARALLEL_REPLICAS_QUERY_CANDIDATES
#include <ranges>

static void dumpStack(const std::vector<const QueryNode *> & stack)
{
    std::ranges::reverse_view rv{stack};
    for (const auto * node : rv)
        LOG_DEBUG(getLogger(__PRETTY_FUNCTION__), "{}\n{}", CityHash_v1_0_2::Hash128to64(node->getTreeHash()), node->dumpTree());
}
#endif

/// Find the best candidate for parallel replicas execution by verifying query plan.
/// If query plan has only Expression, Filter or Join steps, we can execute it fully remotely and check the next query.
/// Otherwise we can execute current query up to WithMergableStage only.
static const QueryNode * findQueryForParallelReplicas(
    std::vector<const QueryNode *> stack,
    const std::unordered_map<const QueryNode *, const QueryPlan::Node *> & mapping,
    const Settings & settings)
{
#ifdef DUMP_PARALLEL_REPLICAS_QUERY_CANDIDATES
    dumpStack(stack);
#endif

    struct Frame
    {
        const QueryPlan::Node * node = nullptr;
        /// Below we will check subqueries from `stack` to find outermost subquery that could be executed remotely.
        /// Currently traversal algorithm considers only steps with 0 or 1 children and JOIN specifically.
        /// When we found some step that requires finalization on the initiator (e.g. GROUP BY) there are two options:
        /// 1. If plan looks like a single path (e.g. AggregatingStep -> ExpressionStep -> Reading) we can execute
        /// current subquery as a whole with replicas.
        /// 2. If we were inside JOIN we cannot offload the whole subquery to replicas because at least one side
        /// of the JOIN needs to be finalized on the initiator.
        /// So this flag is used to track what subquery to return once we hit a step that needs finalization.
        bool inside_join = false;
    };

    const QueryNode * res = nullptr;

    while (!stack.empty())
    {
        const QueryNode * const subquery_node = stack.back();
        stack.pop_back();

        auto it = mapping.find(subquery_node);
        /// This should not happen ideally.
        if (it == mapping.end())
            break;

        std::stack<Frame> nodes_to_check;
        nodes_to_check.push({.node = it->second, .inside_join = false});
        bool can_distribute_full_node = true;
        bool currently_inside_join = false;

        while (!nodes_to_check.empty())
        {
            /// Copy to avoid container overflow (we call pop() in the next line).
            const auto [next_node_to_check, inside_join] = nodes_to_check.top();
            nodes_to_check.pop();
            const auto & children = next_node_to_check->children;
            auto * step = next_node_to_check->step.get();

            if (children.empty())
            {
                /// Found a source step.
            }
            else if (children.size() == 1)
            {
                const auto * expression = typeid_cast<ExpressionStep *>(step);
                const auto * filter = typeid_cast<FilterStep *>(step);

                const auto * creating_sets = typeid_cast<DelayedCreatingSetsStep *>(step);
                /// A subquery is planned on the replicas with its own `SETTINGS`.
                const bool allowed_creating_sets = settings[Setting::parallel_replicas_allow_in_with_subquery]
                    && subquery_node->getContext()->getSettingsRef()[Setting::parallel_replicas_allow_in_with_subquery]
                    && creating_sets;

                const auto * sorting = typeid_cast<SortingStep *>(step);
                /// Sorting for merge join is supposed to be done locally before join itself, so it doesn't need finalization.
                const bool allowed_sorting = sorting && sorting->isSortingForMergeJoin();

                if (!expression && !filter && !allowed_creating_sets && !allowed_sorting)
                {
                    can_distribute_full_node = false;
                    currently_inside_join = inside_join;
                }

                nodes_to_check.push({.node = children.front(), .inside_join = inside_join});
            }
            else
            {
                const auto * join = typeid_cast<JoinStep *>(step);
                const auto * join_logical = typeid_cast<JoinStepLogical *>(step);
                if (join_logical && typeid_cast<JoinStepLogicalLookup *>(children.back()->step.get()))
                    /// JoinStepLogical with prepared storage is converted to FilledJoinStep, not regular JoinStep.
                    join_logical = nullptr;

                /// We've checked that JOIN is INNER/LEFT/RIGHT on query tree level before.
                /// Don't distribute UNION node.
                if (!join && !join_logical)
                    return res;

                /// Don't distribute a join that executes `INTERSECT` or `EXCEPT`: it removes duplicates only among the rows it sees.
                if (join_logical && join_logical->getJoinOperator().set_operation != JoinSetOperation::None)
                    return res;

                for (const auto & child : children)
                    nodes_to_check.push({.node = child, .inside_join = true});
            }
        }

        if (!can_distribute_full_node)
        {
            /// Current query node does not contain subqueries.
            /// We can execute parallel replicas over storage::read.
            if (!res)
                return nullptr;

            return currently_inside_join ? res : subquery_node;
        }

        /// Query is simple enough to be fully distributed.
        res = subquery_node;
    }

    return res;
}

const QueryNode * findQueryForParallelReplicas(const QueryTreeNodePtr & query_tree_node, const SelectQueryOptions & select_query_options)
{
    if (select_query_options.only_analyze)
        return nullptr;

    auto * query_node = query_tree_node->as<QueryNode>();
    auto * union_node = query_tree_node->as<UnionNode>();

    if (!query_node && !union_node)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Expected QUERY or UNION node. Actual {}",
            query_tree_node->formatASTForErrorMessage());

    auto context = query_node ? query_node->getContext() : union_node->getContext();

    if (!context->canUseParallelReplicasOnInitiator())
        return nullptr;

    if (ClusterProxy::queryUsesTimeSeriesTags(context))
        return nullptr;

    /// Plan-based chooses what to read with replicas while optimizing the plan, so the costly analysis
    /// below (cloning the tree and building a throwaway plan) is not needed.
    if (context->getSettingsRef()[Setting::parallel_replicas_plan_based])
        return nullptr;

    /// A shard number shipped for a different cluster cannot scope this read.
    if (ClusterProxy::hasForeignShardScope(context))
        return nullptr;

    auto stack = getSupportingParallelReplicasQueries(query_tree_node.get(), context);
    /// Empty stack means that storage does not support parallel replicas.
    if (stack.empty())
        return nullptr;

    /// We don't have any subquery and storage can process parallel replicas by itself.
    if (stack.back() == query_tree_node.get())
        return nullptr;

    /// This is needed to avoid infinite recursion.
    auto mutable_context = Context::createCopy(context);
    mutable_context->setSetting("allow_experimental_parallel_reading_from_replicas", Field(0));

    /// Here we replace tables to dummy, in order to build a temporary query plan for parallel replicas analysis.
    ResultReplacementMap replacement_map;
    auto updated_query_tree = replaceTablesWithDummyTables(query_tree_node, mutable_context);

    SelectQueryOptions options;
    Planner planner(updated_query_tree, options, std::make_shared<GlobalPlannerContext>(nullptr, nullptr, nullptr, FiltersForTableExpressionMap{}));
    planner.buildQueryPlanIfNeeded();

    /// A sorting the query plan optimization removes does not have to be finished on the initiator, so it must not
    /// stop the whole subquery from going to the replicas: an `ORDER BY` in a subquery whose order nobody uses would
    /// otherwise leave the replicas sorting what the initiator then aggregates.
    const auto & settings = context->getSettingsRef();
    if (settings[Setting::query_plan_enable_optimizations] && settings[Setting::query_plan_remove_redundant_sorting])
        QueryPlanOptimizations::tryRemoveRedundantSorting(planner.getQueryPlan().getRootNode());

    /// This part is a bit clumsy.
    /// We updated a query_tree with dummy storages, and mapping is using updated_query_tree now.
    /// But QueryNode result should be taken from initial query tree.
    /// So that we build a list of candidates again, and call findQueryForParallelReplicas for it.
    auto new_stack = getSupportingParallelReplicasQueries(updated_query_tree.get(), context);
    const auto & mapping = planner.getQueryNodeToPlanStepMapping();
    const auto * res = findQueryForParallelReplicas(new_stack, mapping, settings);

    if (res)
    {
        // find query in initial stack
        while (!new_stack.empty())
        {
            if (res == new_stack.back())
            {
                res = stack.back();
                break;
            }

            stack.pop_back();
            new_stack.pop_back();
        }
    }

    if (res && !areTableNamesStillBound(*res, context))
        return nullptr;

    return res;
}

static const ITableExpressionNode * findTableForParallelReplicas(const IQueryTreeNode * query_tree_node, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    const IQueryTreeNode * const query_tree_root = query_tree_node;
    std::stack<const IQueryTreeNode *> join_nodes;
    /// Enclosing (sub)query context per pending join branch: must match the one
    /// getSupportingParallelReplicasQueries used, or no eligible table is found here.
    std::stack<ContextPtr> join_contexts;
    ContextPtr current_context = context;
    while (query_tree_node || !join_nodes.empty())
    {
        if (!query_tree_node)
        {
            query_tree_node = join_nodes.top();
            join_nodes.pop();
            current_context = join_contexts.top();
            join_contexts.pop();
        }

        auto join_tree_node_type = query_tree_node->getNodeType();

        switch (join_tree_node_type)
        {
            case QueryTreeNodeType::TABLE:
            {
                const auto & table_node = query_tree_node->as<TableNode &>();
                if (canUseTableForParallelReplicas(table_node, current_context))
                    return &table_node;

                query_tree_node = nullptr;
                break;
            }
            case QueryTreeNodeType::TABLE_FUNCTION:
            {
                const auto & table_function_node = query_tree_node->as<TableFunctionNode &>();
                if (canUseTableFunctionForParallelReplicas(table_function_node, query_tree_root, current_context))
                    return &table_function_node;

                query_tree_node = nullptr;
                break;
            }
            case QueryTreeNodeType::QUERY:
            {
                const auto & query_node_to_process = query_tree_node->as<QueryNode &>();
                /// Like a `JOIN`, an `IN` that a step may evaluate with a join.
                if (!settings[Setting::parallel_replicas_for_queries_with_multiple_tables]
                    && mayEvaluateInWithJoin(query_node_to_process))
                    return nullptr;

                current_context = query_node_to_process.getContext();
                query_tree_node = query_node_to_process.getJoinTreeNode().get();
                break;
            }
            case QueryTreeNodeType::UNION:
            {
                const auto & union_node = query_tree_node->as<UnionNode &>();
                const auto & union_queries = union_node.getQueries().getNodes();

                query_tree_node = nullptr;
                if (!union_queries.empty())
                {
                    current_context = union_node.getContext();
                    query_tree_node = union_queries.front().get();
                }

                break;
            }
            case QueryTreeNodeType::ARRAY_JOIN:
            {
                const auto & array_join_node = query_tree_node->as<ArrayJoinNode &>();
                query_tree_node = array_join_node.getTableExpressionNode().get();
                break;
            }
            case QueryTreeNodeType::CROSS_JOIN:
            {
                /// TODO: We can parallelize one table
                return nullptr;
            }
            case QueryTreeNodeType::JOIN:
            {
                if (!settings[Setting::parallel_replicas_for_queries_with_multiple_tables])
                    return nullptr;

                const auto & join_node = query_tree_node->as<JoinNode &>();
                const auto join_kind = join_node.getKind();
                const auto join_strictness = join_node.getStrictness();

                if (join_kind == JoinKind::Left || (join_kind == JoinKind::Inner && join_strictness == JoinStrictness::All))
                {
                    query_tree_node = join_node.getLeftTableExpressionNode().get();
                    join_nodes.push(join_node.getRightTableExpressionNode().get());
                    join_contexts.push(current_context);
                }
                else if (join_kind == JoinKind::Right)
                {
                    query_tree_node = join_node.getRightTableExpressionNode().get();
                    join_nodes.push(join_node.getLeftTableExpressionNode().get());
                    join_contexts.push(current_context);
                }
                else
                {
                    return nullptr;
                }
                break;
            }
            default:
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Unexpected node type for table expression. "
                                "Expected table, table function, query, union, join or array join. Actual {}",
                                query_tree_node->getNodeTypeName());
            }
        }
    }

    return nullptr;
}

StorageID getStorageIDForParallelReplicas(const ITableExpressionNode & table_expression_node)
{
    if (const auto * table_node = table_expression_node.as<TableNode>())
        return table_node->getStorageID();

    const auto * table_function_node = table_expression_node.as<TableFunctionNode>();
    chassert(table_function_node);
    return table_function_node->getStorageID();
}

const ITableExpressionNode * findTableForParallelReplicas(const QueryTreeNodePtr & query_tree_node, const SelectQueryOptions & select_query_options)
{
    if (select_query_options.only_analyze)
        return nullptr;

    auto * query_node = query_tree_node->as<QueryNode>();
    auto * union_node = query_tree_node->as<UnionNode>();

    if (!query_node && !union_node)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Expected QUERY or UNION node. Actual {}",
            query_tree_node->formatASTForErrorMessage());

    auto context = query_node ? query_node->getContext() : union_node->getContext();

    if (!context->getSettingsRef()[Setting::serialize_query_plan] && !context->canUseParallelReplicasOnFollower())
        return nullptr;

    return findTableForParallelReplicas(query_tree_node.get(), context);
}

/// Walk the query tree looking for a UNION node whose every child query
/// ultimately reads from a table eligible for parallel replicas.
/// Returns the first such UNION node, or nullptr if none found.
static const UnionNode * findTableUnionForParallelReplicas(const IQueryTreeNode * query_tree_node, const ContextPtr & context)
{
    while (query_tree_node)
    {
        switch (query_tree_node->getNodeType())
        {
            case QueryTreeNodeType::QUERY:
            {
                const auto & query_node = query_tree_node->as<QueryNode &>();
                query_tree_node = query_node.getJoinTreeNode().get();
                break;
            }
            case QueryTreeNodeType::UNION:
            {
                const auto & union_node = query_tree_node->as<UnionNode &>();
                if (union_node.getUnionMode() != SelectUnionMode::UNION_ALL)
                    return nullptr;

                const auto & union_queries = union_node.getQueries().getNodes();

                if (union_queries.empty())
                    return nullptr;

                /// Check that every child query in the UNION has an eligible table.
                bool all_children_support_parallel_replicas = true;
                for (const auto & child : union_queries)
                {
                    if (!findTableForParallelReplicas(child.get(), context))
                    {
                        all_children_support_parallel_replicas = false;
                        break;
                    }
                }

                if (all_children_support_parallel_replicas)
                    return &union_node;

                return nullptr;
            }
            case QueryTreeNodeType::TABLE:
            {
                /// Single table, not a UNION — no UNION node to return.
                return nullptr;
            }
            default:
                return nullptr;
        }
    }
    return nullptr;
}

const UnionNode * findTableUnionForParallelReplicas(const QueryTreeNodePtr & query_tree_node, const SelectQueryOptions & select_query_options)
{
    if (select_query_options.only_analyze)
        return nullptr;

    auto * query_node = query_tree_node->as<QueryNode>();
    auto * union_node = query_tree_node->as<UnionNode>();

    if (!query_node && !union_node)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Expected QUERY or UNION node. Actual {}",
            query_tree_node->formatASTForErrorMessage());

    auto context = query_node ? query_node->getContext() : union_node->getContext();

    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::parallel_replicas_allow_view_over_mergetree])
        return nullptr;

    if (!settings[Setting::serialize_query_plan] && !context->canUseParallelReplicasOnFollower())
        return nullptr;

    return findTableUnionForParallelReplicas(query_tree_node.get(), context);
}

JoinTreeQueryPlan buildQueryPlanForParallelReplicas(
    const QueryNode & query_node,
    const PlannerContextPtr & planner_context,
    std::shared_ptr<const StorageLimitsList> storage_limits)
{
    const auto processed_stage = QueryProcessingStage::WithMergeableState;
    auto context = planner_context->getQueryContext();

    QueryTreeNodePtr modified_query_tree = query_node.clone();

    auto initial_header = InterpreterSelectQueryAnalyzer::getSampleBlock(
        modified_query_tree, context, SelectQueryOptions(processed_stage).analyze());

    /// Inline ALIAS columns before shipping the query, mirroring the Distributed/remote() path.
    /// buildQueryTreeForShard below rebuilds a shipped table expression from names and types only, which
    /// would drop an ALIAS column's expression and make the replica read it as physical.
    /// initial_header above is taken from the un-inlined tree, which is what the converting step matches.
    inlineAliasColumns(modified_query_tree);
    rewriteJoinToGlobalJoin(modified_query_tree, context);
    modified_query_tree = buildQueryTreeForShard(planner_context, modified_query_tree, /*allow_global_join_for_right_table*/ true);

    auto [header, new_planner_context] = InterpreterSelectQueryAnalyzer::getSampleBlockAndPlannerContext(
        modified_query_tree, context, SelectQueryOptions(processed_stage).analyze());

    auto modified_query_tree_for_ast = modified_query_tree->clone();
    removeGroupingFunctionSpecializations(modified_query_tree_for_ast);
    ASTPtr modified_query_ast = queryNodeToDistributedSelectQuery(modified_query_tree_for_ast);

    const auto * table_expression_node = findTableForParallelReplicas(modified_query_tree.get(), context);
    if (!table_expression_node)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't determine table for parallel replicas");

    QueryPlan query_plan;
    ClusterProxy::executeQueryWithParallelReplicas(
        query_plan,
        getStorageIDForParallelReplicas(*table_expression_node),
        header,
        processed_stage,
        modified_query_ast,
        std::move(modified_query_tree),
        std::move(new_planner_context),
        context,
        storage_limits,
        nullptr);

    auto converting = ActionsDAG::makeConvertingActions(
        header->getColumnsWithTypeAndName(),
        initial_header->getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Position,
        context,
        false /*ignore_constant_values*/,
        false /*add_cast_columns*/,
        nullptr /*new_names*/);

    /// initial_header is a header expected by initial query.
    /// header is a header which is returned by the follower.
    /// They are different because tables will have different aliases (e.g. _table1 or _table5).
    /// Here we just rename columns by position, with the hope the types would match.
    auto step = std::make_unique<ExpressionStep>(query_plan.getCurrentHeader(), std::move(converting));
    step->setStepDescription("Convert distributed names");
    query_plan.addStep(std::move(step));

    return {std::move(query_plan), processed_stage, {}, {}, {}};
}

}
