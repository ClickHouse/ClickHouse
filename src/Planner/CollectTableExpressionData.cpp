#include <Planner/CollectTableExpressionData.h>

#include <unordered_set>

#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/StorageView.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/Passes/FunctionToSubcolumnsPass.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>

#include <Planner/CollectSets.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerContext.h>
#include <Planner/PlannerCorrelatedSubqueries.h>
#include <Planner/Utils.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/Streaming/Utils.h>


namespace DB
{

namespace Setting
{
    extern const SettingsJoinAlgorithm join_algorithm;
    extern const SettingsBool join_use_nulls;
    extern const SettingsUInt64 max_columns_to_read;
    extern const SettingsBool optimize_functions_to_subcolumns;
    extern const SettingsBool query_plan_convert_outer_join_to_inner_join;
    extern const SettingsBool query_plan_derive_filter_from_array_join;
    extern const SettingsBool query_plan_enable_optimizations;
    extern const SettingsBool query_plan_filter_push_down;
    extern const SettingsBool query_plan_merge_filters;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_PREWHERE;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

class CollectSourceColumnsVisitor : public InDepthQueryTreeVisitorWithContext<CollectSourceColumnsVisitor>
{
public:
    explicit CollectSourceColumnsVisitor(PlannerContextPtr & planner_context_, bool keep_alias_columns_ = true, bool select_added_columns_ = true)
        : InDepthQueryTreeVisitorWithContext(planner_context_->getQueryContext())
        , planner_context(planner_context_)
        , keep_alias_columns(keep_alias_columns_)
        , select_added_columns(select_added_columns_)
    {
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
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
                CollectSourceColumnsVisitor visitor_for_alias_column(planner_context, keep_alias_columns, /*select_added_columns=*/ false);
                /// While we are processing expression of ALIAS columns we should not add source columns to selected.
                /// See also comment for `select_added_columns`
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
            {
                if (!keep_alias_columns)
                {
                    /// The actions compute the expression of this node, and it can read other columns than the expression that
                    /// registered the column: for `length(arr)` a query reads `arr.size0` where a row policy reads `arr`.
                    CollectSourceColumnsVisitor visitor_for_alias_column(planner_context, keep_alias_columns, /*select_added_columns=*/ false);
                    visitor_for_alias_column.visit(column_node->getExpression());
                }

                if (select_added_columns)
                    table_expression_data.markSelectedColumn(column_node->getColumn().name);
            }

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
        return !(checkSubquery(child_node) || isAliasColumn(parent_node) || inlined_alias_expressions.contains(parent_node.get()));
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
    CollectPrewhereTableExpressionVisitor(const QueryTreeNodePtr & query_node_, const TableExpressionNodes & query_table_expressions)
        : query_node(query_node_)
    {
        for (const auto & query_table_expression : query_table_expressions)
            query_table_expressions_set.insert(query_table_expression.get());
    }

    [[nodiscard]] const QueryTreeNodePtr & getPrewhereTableExpression() const
    {
        return table_expression;
    }

    void visitImpl(const QueryTreeNodePtr & node)
    {
        auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return;

        auto column_source = column_node->getColumnSourceOrNull();
        if (!column_source)
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Invalid column {} in PREWHERE. In query {}",
                column_node->formatASTForErrorMessage(),
                query_node->formatASTForErrorMessage());

        /// A lambda parameter is bound by the lambda, not read from a table expression.
        if (column_source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS)
            return;

        auto * table_column_source = column_source->as<TableNode>();
        auto * table_function_column_source = column_source->as<TableFunctionNode>();

        if (!table_column_source && !table_function_column_source)
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Invalid column {} in PREWHERE. Expected column source to be table or table function. Actual {}. In query {}",
                column_node->formatASTForErrorMessage(),
                column_source->formatASTForErrorMessage(),
                query_node->formatASTForErrorMessage());

        /// A column of a table of an outer query is a correlated column. It is not a column of the table the `PREWHERE`
        /// is applied to, so it cannot be read with it, and binding `PREWHERE` to the outer table would filter the outer query.
        if (!query_table_expressions_set.contains(column_source.get()))
            throw Exception(ErrorCodes::ILLEGAL_PREWHERE,
                "Invalid column {} in PREWHERE. Correlated columns are not supported in PREWHERE, use WHERE instead. In query {}",
                column_node->formatASTForErrorMessage(),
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

    static bool needChildVisit(const QueryTreeNodePtr &, const QueryTreeNodePtr & child_node)
    {
        auto child_node_type = child_node->getNodeType();
        return child_node_type != QueryTreeNodeType::QUERY &&
               child_node_type != QueryTreeNodeType::UNION;
    }

private:
    QueryTreeNodePtr query_node;
    std::unordered_set<const IQueryTreeNode *> query_table_expressions_set;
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

bool hasWatermarkClause(const TableNode & table_node)
{
    const auto & modifiers = table_node.getTableExpressionModifiers();
    if (!modifiers || !modifiers->hasStream())
        return false;

    return isEventTimeStream(*modifiers->getStreamSettings());
}

void markWatermarkColumnsForAccessCheck(const TableNode & table_node, TableExpressionData & table_expression_data, const ContextPtr & context)
{
    const auto & time_settings = *table_node.getTableExpressionModifiers()->getStreamSettings()->time;
    const auto & columns = table_node.getStorageSnapshot()->metadata->getColumns();

    table_expression_data.markColumnForAccessCheck(time_settings.event_time_column);
    for (const auto & column_name : collectWatermarkSourceColumns(time_settings.watermark_expression, columns.getAllPhysical(), context))
        table_expression_data.markColumnForAccessCheck(column_name);
}

/// Whether a filter on a column of `array_source` in front of `array_join_node` can drop rows before a join without changing the result.
bool canFilterBeforeJoin(const ArrayJoinNode & array_join_node, const QueryTreeNodePtr & array_source, bool only_direct_join)
{
    bool has_join = false;
    for (const auto & node : buildTableExpressionsStack(array_join_node.getTableExpressionNode()))
    {
        if (const auto * join_node = node->as<JoinNode>())
        {
            /// `ANY`, `SEMI` and `ASOF` take one of the matching rows and could take another one.
            /// A filter does not always get below `RIGHT` and `FULL`, and never below `PASTE`.
            /// `NATURAL JOIN` without common columns has the kind `CROSS`.
            const auto kind = join_node->getKind();
            if (join_node->getStrictness() != JoinStrictness::All || !(isInnerOrLeft(kind) || isCrossOrComma(kind)))
                return false;

            /// A direct join reads its right table by the keys of each block, so the filter would stay above the join.
            if (only_direct_join && join_node->getRightTableExpressionNode() == array_source)
                return false;

            has_join = true;
        }
        else if (node->as<CrossJoinNode>())
            has_join = true;
    }
    return has_join;
}

/// The filter `arr.size0 != 0` implied by an ordinary `ARRAY JOIN` of one stored array above a join, or nullptr.
QueryTreeNodePtr tryDeriveFilterFromArrayJoin(
    const ArrayJoinNode & array_join_node,
    const TableExpressionNodes & table_expressions_nodes,
    bool has_prewhere,
    const PlannerContextPtr & planner_context)
{
    const auto & context = planner_context->getQueryContext();
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::query_plan_derive_filter_from_array_join] || !settings[Setting::query_plan_enable_optimizations]
        || !settings[Setting::query_plan_filter_push_down] || !settings[Setting::optimize_functions_to_subcolumns])
        return nullptr;

    /// A filter which is not merged with the filters of the query would take their place in `PREWHERE`.
    if (!settings[Setting::query_plan_merge_filters])
        return nullptr;

    /// The filter gets to the right side of a `LEFT` join only after this conversion.
    if (!settings[Setting::query_plan_convert_outer_join_to_inner_join])
        return nullptr;

    /// `arr.size0` of the null-supplying side of a join would become `Nullable`.
    if (settings[Setting::join_use_nulls])
        return nullptr;

    const auto & join_expressions = array_join_node.getJoinExpressions().getNodes();
    if (array_join_node.isLeft() || join_expressions.size() != 1)
        return nullptr;

    const auto & array_expression = join_expressions.front()->as<ColumnNode &>().getExpressionOrThrow();
    const auto * array_column_node = array_expression->as<ColumnNode>();
    if (!array_column_node)
        return nullptr;

    const auto array_source = array_column_node->getColumnSourceOrNull();
    if (!array_source || (!array_source->as<TableNode>() && !array_source->as<TableFunctionNode>())
        || std::ranges::find(table_expressions_nodes, array_source) == table_expressions_nodes.end())
        return nullptr;

    const bool only_direct_join = settings[Setting::join_algorithm].value == std::vector{JoinAlgorithm::DIRECT};
    if (!canFilterBeforeJoin(array_join_node, array_source, only_direct_join))
        return nullptr;

    /// The columns of an explicit `PREWHERE` are not counted yet.
    if (const UInt64 max_columns_to_read = settings[Setting::max_columns_to_read])
        if (has_prewhere || planner_context->getTableExpressionDataOrThrow(array_source).getColumnNames().size() >= max_columns_to_read)
            return nullptr;

    return tryBuildNotEmptyFromArraySizes(array_expression, context);
}

void collectArrayJoinFilters(
    const QueryNode & query_node, const TableExpressionNodes & table_expressions_nodes, PlannerContextPtr & planner_context)
{
    for (const auto & node : extractTableExpressions(query_node.getJoinTreeNodeTyped(), /*add_array_join=*/ true))
    {
        const auto * array_join_node = node->as<ArrayJoinNode>();
        if (!array_join_node)
            continue;

        auto filter = tryDeriveFilterFromArrayJoin(*array_join_node, table_expressions_nodes, query_node.hasPrewhere(), planner_context);
        if (!filter)
            continue;

        /// The size column is read, not selected: a grant on the array is enough.
        collectSourceColumns(filter, planner_context, /*keep_alias_columns=*/ true, /*select_added_columns=*/ false);

        const auto & size_column_node = filter->as<FunctionNode &>().getArguments().getNodes().front()->as<ColumnNode &>();
        planner_context->getOrCreateTableExpressionData(size_column_node.getColumnSource())
            .addArrayJoinFilterColumn(size_column_node.getColumnName());
        planner_context->getOrCreateTableExpressionData(node).setArrayJoinFilter(std::move(filter));
    }
}

}

void collectTableExpressionData(QueryTreeNodePtr & query_node, PlannerContextPtr & planner_context)
{
    auto & query_node_typed = query_node->as<QueryNode &>();
    auto table_expressions_nodes = extractTableExpressions(query_node_typed.getJoinTreeNodeTyped());

    const auto query_context = planner_context->getQueryContext();

    for (auto & table_expression_node : table_expressions_nodes)
    {
        auto & table_expression_data = planner_context->getOrCreateTableExpressionData(table_expression_node);

        StoragePtr storage;
        if (auto * table_node = table_expression_node->as<TableNode>())
        {
            storage = table_node->getStorage();
            if (hasWatermarkClause(*table_node))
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

    /// Before `PREWHERE`, which must return the size column if it reads it as well.
    collectArrayJoinFilters(query_node_typed, table_expressions_nodes, planner_context);

    if (query_node_typed.hasPrewhere())
    {
        CollectPrewhereTableExpressionVisitor collect_prewhere_table_expression_visitor(query_node, table_expressions_nodes);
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

void collectSourceColumns(QueryTreeNodePtr & expression_node, PlannerContextPtr & planner_context, bool keep_alias_columns, bool select_added_columns)
{
    CollectSourceColumnsVisitor collect_source_columns_visitor(planner_context, keep_alias_columns, select_added_columns);
    collect_source_columns_visitor.visit(expression_node);
}

void collectSetsAndSourceColumns(QueryTreeNodePtr & expression_node, PlannerContextPtr & planner_context, bool keep_alias_columns)
{
    collectSets(expression_node, *planner_context);
    collectSourceColumns(expression_node, planner_context, keep_alias_columns);
}

}
