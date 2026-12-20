#include <Planner/CollectTableExpressionData.h>

#include <unordered_map>
#include <unordered_set>

#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/StorageView.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/Passes/FunctionToSubcolumnsPass.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Access/Common/RowPolicyDefs.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Planner/CollectSets.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerContext.h>
#include <Planner/PlannerCorrelatedSubqueries.h>
#include <Planner/Utils.h>

#include <Interpreters/Streaming/Utils.h>


namespace DB
{

namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool final;
    extern const SettingsBool optimize_functions_to_subcolumns;
    extern const SettingsBool optimize_use_projections;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_PREWHERE;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// On Distributed shards (both remote `SECONDARY_QUERY` and local shard plans), `FunctionToSubcolumnsPass`
/// is skipped so that shard output headers keep the initiator's logical `arrayElement(m, const_key)` names.
/// When the shard's local MergeTree table uses bucketed `Map` serialization, substitute the physical read
/// with `m.key_<k>` in the planner while preserving the original logical action name, result type, and
/// column access checks.
void collectShardMapKeyExpressions(const QueryNode & query, PlannerContext & planner_context, const SelectQueryOptions & options)
{
    const auto context = planner_context.getQueryContext();
    const bool is_remote_shard = context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY;
    const bool is_local_shard = options.shard_num && options.is_local_plan_for_distributed_query;
    if (!is_remote_shard && !is_local_shard)
        return;

    /// This is a shard-local physical read substitution, not an analyzer rewrite.
    /// Gate options, settings, query flags, and modifiers before probing storage eligibility so a
    /// deferred table is never loaded when the optimization is disabled or inapplicable.
    if (options.only_analyze || options.build_logical_plan || planner_context.mayBeSerializedForRemoteExecution()
        || options.is_create_view || options.is_create_parameterized_view
        || options.ignore_setting_constraints || options.to_stage == QueryProcessingStage::FetchColumns
        || context->getViewSource())
        return;

    const auto table = query.getJoinTreeNodeTyped();
    const auto * table_node = table ? table->as<TableNode>() : nullptr;
    if (!table_node || table_node->getMaterializedCTESubquery())
        return;

    const auto & modifiers = table_node->getTableExpressionModifiers();
    if (modifiers && (modifiers->hasFinal() || modifiers->hasStream()))
        return;

    const auto & settings = context->getSettingsRef();
    const auto & global = *planner_context.getGlobalPlannerContext();
    const auto & storage_id = table_node->getStorageID();
    if (!settings[Setting::optimize_functions_to_subcolumns] || settings[Setting::final]
        || !settings[Setting::additional_table_filters].value.empty()
        || context->getRowPolicyFilter(storage_id.database_name, storage_id.table_name, RowPolicyFilterType::SELECT_FILTER)
        || context->canUseParallelReplicasOnInitiator() || context->canUseParallelReplicasOnFollower()
        || context->canUseParallelReplicasCustomKey()
        || global.parallel_replicas_table || !global.filters_for_table_expressions.empty()
        || query.isGroupByWithRollup() || query.isGroupByWithCube() || query.isGroupByWithGroupingSets()
        || query.hasInterpolate() || query.isCorrelated())
        return;

    if (!isShardBucketedMapReadEligible(*table_node))
        return;

    const auto & snapshot = *table_node->getStorageSnapshot();
    const bool use_projections = settings[Setting::optimize_use_projections];
    bool has_aggregation = query.hasGroupBy() || query.hasHaving();
    auto eligible = getShardBucketedMapEligibleColumns(*snapshot.metadata, use_projections, has_aggregation);
    if (eligible.empty())
        return;

    /// First pass: collect candidate `arrayElement(m, const_key)` lookups and all other reads of eligible columns.
    /// Inside lambdas and `ALIAS` column expressions we do not substitute lookups, but still scan for references
    /// to eligible `Map` columns so we never double-read both the full `Map` and a key subcolumn.
    std::vector<std::pair<QueryTreeNodePtr, ShardMapKeyRewrite>> candidates;
    struct PendingNode
    {
        QueryTreeNodePtr node;
        bool inside_lambda = false;
        bool can_rewrite = true;
    };
    std::unordered_map<const IQueryTreeNode *, UInt8> visited;
    NameSet other_column_reads;
    const auto physical_columns = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();
    std::vector<PendingNode> pending;
    pending.reserve(query.getChildren().size());
    for (const auto & child : query.getChildren())
        pending.push_back(PendingNode{child, /*inside_lambda=*/false, /*can_rewrite=*/true});

    while (!pending.empty())
    {
        auto [node, inside_lambda, can_rewrite] = std::move(pending.back());
        pending.pop_back();
        if (!node || node.get() == table.get())
            continue;

        const UInt8 visit_mask = static_cast<UInt8>((inside_lambda ? 2 : 1) << (can_rewrite ? 0 : 2));
        auto & seen = visited[node.get()];
        if (seen & visit_mask)
            continue;
        seen |= visit_mask;

        const auto type = node->getNodeType();
        if (type == QueryTreeNodeType::QUERY || type == QueryTreeNodeType::UNION)
        {
            if (isCorrelatedQueryOrUnionNode(node))
                return;
            continue;
        }
        if (type == QueryTreeNodeType::LAMBDA)
        {
            /// Do not rewrite lookups inside a lambda body: `PlannerActionsVisitor` captures outer columns
            /// for the lambda scope and `CollectPrewhereTableExpressionVisitor` skips lambdas.
            if (const auto * lambda = node->as<LambdaNode>(); lambda && lambda->getExpression())
                pending.push_back(PendingNode{lambda->getExpression(), /*inside_lambda=*/true, /*can_rewrite=*/false});
            continue;
        }
        if (const auto * column = node->as<ColumnNode>())
        {
            const auto column_source = column->getColumnSourceOrNull();
            if (inside_lambda && column_source && column_source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS)
                continue;
            if (column_source.get() != table.get())
                return;
            if (column->hasExpression())
            {
                /// Scan `ALIAS` column expressions to detect full-Map reads without rewriting inside them.
                pending.push_back(PendingNode{column->getExpression(), inside_lambda, /*can_rewrite=*/false});
                continue;
            }
            auto resolved = snapshot.tryGetColumn(physical_columns, column->getColumnName());
            if (resolved && eligible.contains(resolved->getNameInStorage()))
                other_column_reads.insert(column->getColumnName());
            continue;
        }
        if (const auto * function = node->as<FunctionNode>())
        {
            has_aggregation |= function->isAggregationCall();
            const auto & name = function->getFunctionName();
            /// At partial stages the initiator still needs the window's original inputs.
            if ((function->isWindowCall() && options.to_stage != QueryProcessingStage::Complete)
                || name == "indexHint" || name == "arrayJoin")
                return;
            if (can_rewrite)
            {
                if (auto rewrite = tryBuildShardMapKeyExpression(*function, table, eligible))
                {
                    candidates.emplace_back(std::move(node), std::move(*rewrite));
                    continue;
                }
            }
        }
        for (const auto & child : node->getChildren())
            pending.push_back(PendingNode{child, inside_lambda, can_rewrite});
    }

    if (candidates.empty())
        return;

    /// If an aggregate function appeared in SELECT/ORDER BY without GROUP BY, also respect aggregate projections.
    if (has_aggregation && use_projections && !snapshot.metadata->getProjections().empty())
        eligible = getShardBucketedMapEligibleColumns(*snapshot.metadata, use_projections, /*has_aggregation=*/true);

    /// Second pass: if the shard already reads the whole `Map` or an enclosing container, the lookup
    /// can use that data without a second physical read. Stop at the storage root, which may contain dots.
    const auto full_map_already_read = [&](const ShardMapKeyRewrite & rewrite)
    {
        if (other_column_reads.empty())
            return false;
        if (other_column_reads.contains(rewrite.logical_leaf_name))
            return true;
        if (rewrite.logical_leaf_name.size() <= rewrite.root_column_name.size())
            return false;
        String path = rewrite.logical_leaf_name;
        while (path.size() > rewrite.root_column_name.size())
        {
            const auto dot = path.rfind('.');
            if (dot == String::npos || dot < rewrite.root_column_name.size())
                break;
            path.resize(dot);
            if (other_column_reads.contains(path))
                return true;
        }
        return false;
    };

    auto & data = planner_context.getOrCreateTableExpressionData(table);
    for (auto & [logical, rewrite] : candidates)
    {
        if (!eligible.contains(rewrite.root_column_name) || full_map_already_read(rewrite))
            continue;
        const auto & column = rewrite.logical_column->getColumn();
        /// Authorize the original reference and keep its logical action name, while only reading the subcolumn.
        data.markColumnForAccessCheck(column.name);
        data.addLogicalMapColumnIdentifier(column.name, GlobalPlannerContext::buildColumnIdentifier(column, table));
        planner_context.addShardMapKeyExpression(logical, std::move(rewrite.physical));
    }
}

class CollectSourceColumnsVisitor : public InDepthQueryTreeVisitorWithContext<CollectSourceColumnsVisitor>
{
public:
    explicit CollectSourceColumnsVisitor(PlannerContextPtr & planner_context_, bool keep_alias_columns_ = true)
        : InDepthQueryTreeVisitorWithContext(planner_context_->getQueryContext())
        , planner_context(planner_context_)
        , keep_alias_columns(keep_alias_columns_)
    {
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (auto physical = planner_context->getShardMapKeyExpression(node))
        {
            const auto & column_node = physical->as<ColumnNode &>();
            auto & data = planner_context->getOrCreateTableExpressionData(column_node.getColumnSource());
            const auto & column = column_node.getColumn();
            if (!data.hasColumn(column.name))
                data.addColumn(
                    column,
                    planner_context->getGlobalPlannerContext()->createColumnIdentifierOrGet(column, column_node.getColumnSource()),
                    /*is_selected_column=*/false);
            return;
        }

        if (isIndexHintFunction(node))
        {
            is_inside_index_hint_function = true;
            return;
        }

        auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        if (column_node->getColumnName() == "__grouping_set")
            return;

        /// A special case for the "indexHint" function. We don't need its arguments for execution if column's source table is MergeTree.
        /// Instead, we prepare an ActionsDAG for its arguments and store it inside a function (see ActionsDAG::buildFilterActionsDAG).
        /// So this optimization allows not to read arguments of "indexHint" (if not needed in other contexts) but only to use index analysis for them.
        if (is_inside_index_hint_function && isColumnSourceMergeTree(*column_node))
        {
            /// The column is not read, but index analysis over it prunes granules, and which granules
            /// survive is observable in the result. Keep enforcing column grants for it.
            if (select_added_columns)
            {
                auto & index_hint_table_expression_data = planner_context->getOrCreateTableExpressionData(column_node->getColumnSource());
                index_hint_table_expression_data.markColumnForAccessCheck(column_node->getColumnName());
            }
            return;
        }

        auto column_source_node = column_node->getColumnSource();
        auto column_source_node_type = column_source_node->getNodeType();

        if (column_source_node_type == QueryTreeNodeType::LAMBDA_ARGS || column_source_node_type == QueryTreeNodeType::INTERPOLATE)
            return;

        /// JOIN using expression
        if (column_node->hasExpression() && column_source_node_type == QueryTreeNodeType::JOIN)
        {
            if (auto * list_node = column_node->getExpression()->as<ListNode>())
            {
                auto & columns_from_subtrees = list_node->getNodes();
                visit(columns_from_subtrees[0]);
                visit(columns_from_subtrees[1]);
            }
            return;
        }

        if (column_source_node_type == QueryTreeNodeType::CROSS_JOIN)
            return;

        auto & table_expression_data = planner_context->getOrCreateTableExpressionData(column_source_node);

        if (isAliasColumn(node))
        {
            /// Column is an ALIAS column with expression
            bool column_already_exists = table_expression_data.hasColumn(column_node->getColumnName());
            if (!column_already_exists)
            {
                CollectSourceColumnsVisitor visitor_for_alias_column(planner_context);
                /// While we are processing expression of ALIAS columns we should not add source columns to selected.
                /// See also comment for `select_added_columns`
                visitor_for_alias_column.select_added_columns = false;
                visitor_for_alias_column.keep_alias_columns = keep_alias_columns;
                visitor_for_alias_column.visit(column_node->getExpression());

                if (!keep_alias_columns)
                {
                    /// For PREWHERE we can just replace ALIAS column with it's expression,
                    /// because ActionsDAG for PREWHERE applied right on top of table expression
                    /// and cannot affect subqueries or other table expressions.
                    node = column_node->getExpression();
                    /// The visitor above has registered the expression's source columns as read but not selected, and the
                    /// children walk that follows must not select them either: a grant on the ALIAS name is sufficient.
                    inlined_alias_expressions.insert(node.get());
                    return;
                }

                auto column_identifier = planner_context->getGlobalPlannerContext()->createColumnIdentifier(node);

                /// The ALIAS column may be referenced from inside a subquery, which collectSets
                /// never descends into (it skips QUERY and UNION children), so register the sets
                /// of the ALIAS expression here before building actions over it.
                collectSets(column_node->getExpression(), *planner_context);

                ActionsDAG alias_column_actions_dag;
                ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
                PlannerActionsVisitor actions_visitor(planner_context, empty_correlated_columns_set, false);
                auto [outputs, correlated_subtrees] = actions_visitor.visit(alias_column_actions_dag, column_node->getExpression());
                if (outputs.size() != 1)
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Expected single output in actions dag for alias column {}. Actual {}", column_node->dumpTree(), outputs.size());
                /// ColumnsDescription validation (ColumnsDescription.cpp) now recursively rejects
                /// subqueries at any depth in ALIAS expressions. This check remains as a
                /// safety net in case any code path bypasses DDL-time validation (e.g. loading
                /// tables from metadata created before the recursive check was added).
                if (correlated_subtrees.notEmpty())
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Correlated subqueries in ALIAS column expressions are not supported. Column: {}", column_node->getColumnName());

                auto & alias_node = outputs[0];
                const auto & column_name = column_node->getColumnName();
                alias_node = &alias_column_actions_dag.addAlias(*alias_node, column_name);

                alias_column_actions_dag.getOutputs() = std::move(outputs);
                table_expression_data.addAliasColumn(column_node->getColumn(), column_identifier, std::move(alias_column_actions_dag), select_added_columns);
            }
            else
                table_expression_data.markSelectedColumn(column_node->getColumn().name);

            return;
        }

        if (column_source_node_type != QueryTreeNodeType::TABLE &&
            column_source_node_type != QueryTreeNodeType::TABLE_FUNCTION &&
            column_source_node_type != QueryTreeNodeType::QUERY &&
            column_source_node_type != QueryTreeNodeType::UNION &&
            column_source_node_type != QueryTreeNodeType::ARRAY_JOIN)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Expected table, table function, array join, query or union column source. Actual {}",
                column_source_node->formatASTForErrorMessage());

        bool column_already_exists = table_expression_data.hasColumn(column_node->getColumnName());
        if (column_already_exists)
        {
            /// Column may be added when we collected data for ALIAS column
            /// But now we see it directly in the query, so make sure it's marked as selected
            if (select_added_columns)
                table_expression_data.markSelectedColumn(column_node->getColumnName());
            return;
        }

        auto column_identifier = planner_context->getGlobalPlannerContext()->createColumnIdentifier(node);
        table_expression_data.addColumn(column_node->getColumn(), column_identifier, select_added_columns);
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (isIndexHintFunction(node))
        {
            is_inside_index_hint_function = false;
            return;
        }

        inlined_alias_expressions.erase(node.get());
    }

    static bool isAliasColumn(const QueryTreeNodePtr & node)
    {
        const auto * column_node = node->as<ColumnNode>();
        if (!column_node || !column_node->hasExpression())
            return false;
        const auto & column_source = column_node->getColumnSourceOrNull();
        if (!column_source)
            return false;
        return column_source->getNodeType() != QueryTreeNodeType::JOIN &&
               column_source->getNodeType() != QueryTreeNodeType::CROSS_JOIN &&
               column_source->getNodeType() != QueryTreeNodeType::ARRAY_JOIN;
    }

    /// Check if query node is a subquery and add used in correlated subquery columns to the table expression data.
    /// These columns can be used only by correlated subquery, but still they
    /// must be read by query plan for current query.
    ///
    /// Example: SELECT 1 FROM table as t WHERE EXISTS (SELECT * FROM numbers(10) WHERE t.id = number);
    bool checkSubquery(const QueryTreeNodePtr & node)
    {
        auto node_type = node->getNodeType();
        switch (node_type)
        {
            case QueryTreeNodeType::QUERY:
            {
                auto * query_node = node->as<QueryNode>();
                chassert(query_node != nullptr);

                /// Register correlated columns for the query or union node.
                visit(query_node->getCorrelatedColumnsNode());
                return true;
            }
            case QueryTreeNodeType::UNION:
            {
                auto * union_node = node->as<UnionNode>();
                chassert(union_node != nullptr);

                visit(union_node->getCorrelatedColumnsNode());
                return true;
            }
            default:
                return false;
        }
    }

    bool needChildVisit(const QueryTreeNodePtr & parent_node, const QueryTreeNodePtr & child_node)
    {
        /// Do not traverse Materialized CTE subquery, because it is executed separately.
        if (auto * table_node = parent_node->as<TableNode>())
            return child_node != table_node->getMaterializedCTESubquery();
        return !(planner_context->hasShardMapKeyExpression(parent_node) || checkSubquery(child_node)
            || isAliasColumn(parent_node) || inlined_alias_expressions.contains(parent_node.get()));
    }

    static bool isIndexHintFunction(const QueryTreeNodePtr & node)
    {
        return node->as<FunctionNode>() && node->as<FunctionNode>()->getFunctionName() == "indexHint";
    }

    static bool isColumnSourceMergeTree(const ColumnNode & node)
    {
        const auto * source_table = node.getColumnSource()->as<TableNode>();
        return source_table && source_table->getStorage()->isMergeTree();
    }

    void setKeepAliasColumns(bool keep_alias_columns_)
    {
        keep_alias_columns = keep_alias_columns_;
    }

private:
    PlannerContextPtr & planner_context;

    /// Replace ALIAS columns with their expressions or register them in table expression data.
    /// Usually we can replace them when we build some "local" actions DAG
    /// (for example Row Policy or PREWHERE) that is applied on top of the table expression.
    /// In other cases, we keep ALIAS columns as ColumnNode with an expression child node,
    /// and handle them in the Planner by inserting ActionsDAG to compute them after reading from storage.
    bool keep_alias_columns = true;

    /// Flag `select_added_columns` indicates if we should mark column as explicitly selected.
    /// For example, for table with columns (a Int32, b ALIAS a+1) and query SELECT b FROM table
    /// Column `b` is selected explicitly by user, but not `a` (that is also read though).
    /// Distinguishing such columns is important for checking access rights for ALIAS columns.
    bool select_added_columns = true;

    /// True if we are traversing arguments of function "indexHint".
    bool is_inside_index_hint_function = false;

    /// Expressions that replaced ALIAS columns while `keep_alias_columns` is false; their columns are already collected.
    std::unordered_set<const IQueryTreeNode *> inlined_alias_expressions;
};

class CollectPrewhereTableExpressionVisitor : public ConstInDepthQueryTreeVisitor<CollectPrewhereTableExpressionVisitor>
{
public:
    CollectPrewhereTableExpressionVisitor(const QueryTreeNodePtr & query_node_, const PlannerContext & planner_context_)
        : query_node(query_node_)
        , planner_context(planner_context_)
    {}

    [[nodiscard]] const QueryTreeNodePtr & getPrewhereTableExpression() const
    {
        return table_expression;
    }

    void visitImpl(const QueryTreeNodePtr & node)
    {
        if (auto physical = planner_context.getShardMapKeyExpression(node))
        {
            /// Check PREWHERE support for the subcolumn that storage will actually read.
            visit(physical);
            return;
        }

        auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        auto column_source = column_node->getColumnSourceOrNull();
        if (!column_source)
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Invalid column {} in PREWHERE. In query {}",
                column_node->formatASTForErrorMessage(),
                query_node->formatASTForErrorMessage());

        auto * table_column_source = column_source->as<TableNode>();
        auto * table_function_column_source = column_source->as<TableFunctionNode>();

        if (!table_column_source && !table_function_column_source)
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Invalid column {} in PREWHERE. Expected column source to be table or table function. Actual {}. In query {}",
                column_node->formatASTForErrorMessage(),
                column_source->formatASTForErrorMessage(),
                query_node->formatASTForErrorMessage());

        if (table_expression && table_expression.get() != column_source.get())
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Invalid column {} in PREWHERE. Expected columns from single table or table function {}. Actual {}. In query {}",
                column_node->formatASTForErrorMessage(),
                table_expression->formatASTForErrorMessage(),
                column_source->formatASTForErrorMessage(),
                query_node->formatASTForErrorMessage());

        if (!table_expression)
        {
            const auto & storage = table_column_source ? table_column_source->getStorage() : table_function_column_source->getStorage();
            /// A view does not execute `PREWHERE` itself. The planner moves it into the read of the table of the view.
            if (!storage->supportsPrewhere() && !typeid_cast<const StorageView *>(storage.get()))
                throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                    "Storage {} (table {}) does not support PREWHERE",
                    storage->getName(),
                    storage->getStorageID().getNameForLogs());

            table_storage_snapshot
                = table_column_source ? table_column_source->getStorageSnapshot() : table_function_column_source->getStorageSnapshot();
            table_expression = std::move(column_source);
            table_supported_prewhere_columns = storage->supportedPrewhereColumns();
            table_supported_prewhere_columns_include_subcolumns = storage->supportedPrewhereColumnsIncludeSubcolumns();
        }

        /// The contract lists top-level names; a subcolumn is admitted through its origin column.
        if (table_supported_prewhere_columns
            && !prewhereSupportedColumnsContain(
                *table_supported_prewhere_columns,
                table_supported_prewhere_columns_include_subcolumns,
                table_storage_snapshot->metadata->getColumns(),
                column_node->getColumnName()))
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Table expression {} does not support column {} in PREWHERE. In query {}",
                table_expression->formatASTForErrorMessage(),
                column_node->formatASTForErrorMessage(),
                query_node->formatASTForErrorMessage());
    }

    [[nodiscard]] bool needChildVisit(const QueryTreeNodePtr & parent, const QueryTreeNodePtr & child_node) const
    {
        if (planner_context.hasShardMapKeyExpression(parent))
            return false;
        auto child_node_type = child_node->getNodeType();
        return child_node_type != QueryTreeNodeType::QUERY &&
               child_node_type != QueryTreeNodeType::UNION &&
               child_node_type != QueryTreeNodeType::LAMBDA;
    }

private:
    QueryTreeNodePtr query_node;
    const PlannerContext & planner_context;
    QueryTreeNodePtr table_expression;
    StorageSnapshotPtr table_storage_snapshot;
    std::optional<NameSet> table_supported_prewhere_columns;
    bool table_supported_prewhere_columns_include_subcolumns = false;
};

void checkStorageSupportPrewhere(const QueryTreeNodePtr & table_expression)
{
    if (auto * table_node = table_expression->as<TableNode>())
    {
        auto storage = table_node->getStorage();
        if (!storage->supportsPrewhere() && !typeid_cast<const StorageView *>(storage.get()))
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Storage {} (table {}) does not support PREWHERE",
                storage->getName(),
                storage->getStorageID().getNameForLogs());
    }
    else if (auto * table_function_node = table_expression->as<TableFunctionNode>())
    {
        auto storage = table_function_node->getStorage();
        if (!storage->supportsPrewhere() && !typeid_cast<const StorageView *>(storage.get()))
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Table function storage {} (table {}) does not support PREWHERE",
                storage->getName(),
                storage->getStorageID().getNameForLogs());
    }
    else
    {
        throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
            "Subquery {} does not support PREWHERE",
            table_expression->formatASTForErrorMessage());
    }
}

void markWatermarkColumnsForAccessCheck(const TableNode & table_node, TableExpressionData & table_expression_data, const ContextPtr & context)
{
    const auto & modifiers = table_node.getTableExpressionModifiers();
    if (!modifiers || !modifiers->hasStream() || !modifiers->getStreamSettings()->watermark)
        return;

    const auto & watermark = *modifiers->getStreamSettings()->watermark;
    const auto & columns = table_node.getStorageSnapshot()->metadata->getColumns();

    table_expression_data.markColumnForAccessCheck(watermark.time_attribute_column);
    for (const auto & column_name : collectWatermarkSourceColumns(watermark.expression, columns.getAllPhysical(), context))
        table_expression_data.markColumnForAccessCheck(column_name);
}

}

void collectTableExpressionData(QueryTreeNodePtr & query_node, PlannerContextPtr & planner_context, const SelectQueryOptions & options)
{
    auto & query_node_typed = query_node->as<QueryNode &>();
    collectShardMapKeyExpressions(query_node_typed, *planner_context, options);
    auto table_expressions_nodes = extractTableExpressions(query_node_typed.getJoinTreeNodeTyped());

    const auto query_context = planner_context->getQueryContext();

    for (auto & table_expression_node : table_expressions_nodes)
    {
        auto & table_expression_data = planner_context->getOrCreateTableExpressionData(table_expression_node);

        StoragePtr storage;
        if (auto * table_node = table_expression_node->as<TableNode>())
        {
            storage = table_node->getStorage();
            markWatermarkColumnsForAccessCheck(*table_node, table_expression_data, query_context);
        }
        else if (auto * table_function_node = table_expression_node->as<TableFunctionNode>())
            storage = table_function_node->getStorage();

        if (storage)
        {
            table_expression_data.setIsRemote(storage->isRemote());
            table_expression_data.setIsMergeTree(storage->isMergeTree());
            table_expression_data.setProducesMergeableState(storage->producesMergeableState(query_context));
        }
    }

    CollectSourceColumnsVisitor collect_source_columns_visitor(planner_context);
    for (auto & node : query_node_typed.getChildren())
    {
        if (!node || node == query_node_typed.getPrewhere())
            continue;

        if (!collect_source_columns_visitor.checkSubquery(node))
            collect_source_columns_visitor.visit(node);
    }

    if (query_node_typed.hasPrewhere())
    {
        CollectPrewhereTableExpressionVisitor collect_prewhere_table_expression_visitor(query_node, *planner_context);
        collect_prewhere_table_expression_visitor.visit(query_node_typed.getPrewhere());

        auto prewhere_table_expression = collect_prewhere_table_expression_visitor.getPrewhereTableExpression();
        if (!prewhere_table_expression)
        {
            prewhere_table_expression = table_expressions_nodes[0];
            checkStorageSupportPrewhere(prewhere_table_expression);
        }

        auto & table_expression_data = planner_context->getOrCreateTableExpressionData(prewhere_table_expression);
        const auto & read_column_names = table_expression_data.getColumnNames();
        NameSet required_column_names_without_prewhere(read_column_names.begin(), read_column_names.end());
        const auto & selected_column_names = table_expression_data.getSelectedColumnsNames();
        required_column_names_without_prewhere.insert(selected_column_names.begin(), selected_column_names.end());

        /// The visit below inlines ALIAS columns, which would hide their names from the access check.
        /// Record what PREWHERE references first, so the same names are checked as for WHERE.
        for (const auto & column_name : collectReferencedColumnNames(query_node_typed.getPrewhere(), prewhere_table_expression))
            table_expression_data.markColumnForAccessCheck(column_name);

        collect_source_columns_visitor.setKeepAliasColumns(false);
        collect_source_columns_visitor.visit(query_node_typed.getPrewhere());

        ActionsDAG prewhere_actions_dag;

        QueryTreeNodePtr query_tree_node = query_node_typed.getPrewhere();
        auto correlated_columns_set = query_node_typed.getCorrelatedColumnsSet();

        PlannerActionsVisitor visitor(planner_context, /*correlated_columns_set_=*/correlated_columns_set, false /*use_column_identifier_as_action_node_name*/);
        auto [expression_nodes, correlated_subtrees] = visitor.visit(prewhere_actions_dag, query_tree_node);
        if (expression_nodes.size() != 1)
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Invalid PREWHERE. Expected single boolean expression. In query {}",
                query_node->formatASTForErrorMessage());
        if (correlated_subtrees.notEmpty())
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Correlated subqueries are not allowed in PREWHERE expression. In query {}",
                query_node->formatASTForErrorMessage());

        prewhere_actions_dag.getOutputs().push_back(expression_nodes.back());

        /// Add required input columns to outputs, but avoid duplicates
        std::unordered_set<const ActionsDAG::Node *> existing_outputs(
            prewhere_actions_dag.getOutputs().begin(), prewhere_actions_dag.getOutputs().end());

        for (const auto & prewhere_input_node : prewhere_actions_dag.getInputs())
        {
            if (required_column_names_without_prewhere.contains(prewhere_input_node->result_name)
                && !existing_outputs.contains(prewhere_input_node))
            {
                prewhere_actions_dag.getOutputs().push_back(prewhere_input_node);
            }
        }

        table_expression_data.setPrewhereFilterActions(std::move(prewhere_actions_dag));
    }
}

void collectSourceColumns(QueryTreeNodePtr & expression_node, PlannerContextPtr & planner_context, bool keep_alias_columns)
{
    CollectSourceColumnsVisitor collect_source_columns_visitor(planner_context, keep_alias_columns);
    collect_source_columns_visitor.visit(expression_node);
}

void collectSetsAndSourceColumns(QueryTreeNodePtr & expression_node, PlannerContextPtr & planner_context, bool keep_alias_columns)
{
    collectSets(expression_node, *planner_context);
    collectSourceColumns(expression_node, planner_context, keep_alias_columns);
}

}
