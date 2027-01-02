#include <Planner/CollectTableExpressionData.h>

#include <unordered_set>

#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/StorageView.h>
#include <Storages/VirtualColumnUtils.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/ListNode.h>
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

#include <Interpreters/ExpressionActions.h>
#include <Interpreters/Streaming/Utils.h>

#include <Core/Joins.h>

#include <Common/checkStackSize.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_PREWHERE;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

bool containsVolatileFunction(const QueryTreeNodePtr & node)
{
    checkStackSize();

    if (!node || node->as<QueryNode>() || node->as<UnionNode>())
        return false;

    const auto * function_node = node->as<FunctionNode>();
    if (function_node && function_node->isOrdinaryCall() && !function_node->getFunctionOrThrow()->isDeterministicInScopeOfQuery())
        return true;

    return std::ranges::any_of(node->getChildren(), containsVolatileFunction);
}

/// Whether the function can return another value for the same row when it is computed again.
bool isVolatileFunction(const QueryTreeNodePtr & node)
{
    const auto * function_node = node->as<FunctionNode>();
    if (!function_node || !function_node->isOrdinaryCall())
        return false;

    return !function_node->getFunctionOrThrow()->isDeterministicInScopeOfQuery()
        || std::ranges::any_of(function_node->getArguments().getNodes(), [](const auto & argument)
           {
               return argument->template as<LambdaNode>() && containsVolatileFunction(argument);
           });
}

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
                auto alias_expression = column_node->getExpression()->clone();
                inlineAliasColumnsInVolatileExpression(alias_expression);
                auto [outputs, correlated_subtrees] = actions_visitor.visit(alias_column_actions_dag, alias_expression);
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

    /// Subqueries are not changed: the set of a subquery is found by the hash of its query tree.
    static void inlineAliasColumns(QueryTreeNodePtr & node)
    {
        checkStackSize();

        while (isAliasColumn(node))
            node = node->as<ColumnNode &>().getExpression()->clone();

        for (auto & child : node->getChildren())
            if (child && !child->as<QueryNode>() && !child->as<UnionNode>())
                inlineAliasColumns(child);
    }

    /// The value of a volatile function is found by the name of its action, which must not depend on
    /// whether the function reads an ALIAS column or the expression of that column.
    static void inlineAliasColumnsInVolatileExpression(QueryTreeNodePtr & node)
    {
        if (containsVolatileFunction(node))
            inlineAliasColumns(node);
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

class PrewhereSharedValuesCollector
{
public:
    PrewhereSharedValuesCollector(
        const ActionsDAG & prewhere_actions_dag,
        const QueryTreeNodePtr & table_expression_,
        const ColumnsDescription & table_columns,
        const PlannerContext & planner_context_)
        : table_expression(table_expression_)
        , planner_context(planner_context_)
    {
        const auto lazy_executed_nodes = ExpressionActions::findLazyExecutedNodesThatCannotBeExecutedOnMoreRows(
            prewhere_actions_dag, ExpressionActionsSettings(planner_context.getQueryContext()));

        for (const auto & node : prewhere_actions_dag.getNodes())
            if (node.type == ActionsDAG::ActionType::FUNCTION && !node.column && !lazy_executed_nodes.contains(&node)
                && !table_columns.has(node.result_name))
                prewhere_values.insert(node.result_name);
    }

    void visit(const QueryTreeNodePtr & node, bool in_join_condition = false, bool in_alias_column = false)
    {
        checkStackSize();

        if (!node)
            return;

        /// An ALIAS column used by a correlated subquery is computed by this query.
        if (auto * query_node = node->as<QueryNode>())
        {
            visit(query_node->getCorrelatedColumnsNode(), in_join_condition, in_alias_column);
            return;
        }
        if (auto * union_node = node->as<UnionNode>())
        {
            visit(union_node->getCorrelatedColumnsNode(), in_join_condition, in_alias_column);
            return;
        }

        if (const auto * column_node = node->as<ColumnNode>())
        {
            const auto source = column_node->getColumnSourceOrNull();
            if (source.get() == table_expression.get())
                visit(column_node->getExpression(), in_join_condition, /*in_alias_column=*/ true);
            else if (source && (source->as<JoinNode>() || source->as<ArrayJoinNode>()))
                visit(column_node->getExpression(), in_join_condition, in_alias_column);
            return;
        }

        if (isVolatileFunction(node) && addValue(node, in_join_condition, in_alias_column))
            return;

        for (const auto & child : node->getChildren())
            visit(child, in_join_condition, in_alias_column);
    }

    PrewhereSharedValues & getValues() { return values; }

private:
    bool addValue(const QueryTreeNodePtr & node, bool in_join_condition, bool in_alias_column)
    {
        /// ALIAS columns are inlined in `PREWHERE`.
        auto inlined_node = node->clone();
        CollectSourceColumnsVisitor::inlineAliasColumns(inlined_node);

        std::unordered_set<const IQueryTreeNode *> column_sources{table_expression.get()};
        if (!readsColumnsOnlyFrom(inlined_node, column_sources))
            return false;

        auto name_in_read = calculateActionNodeName(inlined_node, planner_context, /*use_column_identifier_as_action_node_name=*/ false);
        if (!prewhere_values.contains(name_in_read))
            return false;

        if (in_alias_column)
        {
            values.try_emplace(name_in_read);
        }
        else if (in_join_condition && collectReferencedColumnNames(inlined_node, table_expression).empty())
        {
            /// A call without columns (`rand()`) belongs to no side of the JOIN. As a value of this table, it would make
            /// a key of the other side depend on both sides, so it could not be a key.
            if (auto it = values.find(name_in_read); it != values.end())
                it->second.clear();
            return false;
        }
        else
        {
            auto & names = values[name_in_read];
            auto name = calculateActionNodeName(node, planner_context);
            if (!std::ranges::contains(names, name))
                names.push_back(std::move(name));
        }

        return true;
    }

    static bool readsColumnsOnlyFrom(const QueryTreeNodePtr & node, std::unordered_set<const IQueryTreeNode *> & column_sources)
    {
        if (!node)
            return true;

        if (const auto * column_node = node->as<ColumnNode>())
            return column_sources.contains(column_node->getColumnSourceOrNull().get());

        if (const auto * query_node = node->as<QueryNode>())
            return !query_node->isCorrelated();
        if (const auto * union_node = node->as<UnionNode>())
            return !union_node->isCorrelated();

        if (const auto * lambda_node = node->as<LambdaNode>())
            column_sources.insert(&lambda_node->getArguments());

        return std::ranges::all_of(
            node->getChildren(), [&](const auto & child) { return readsColumnsOnlyFrom(child, column_sources); });
    }

    const QueryTreeNodePtr & table_expression;
    const PlannerContext & planner_context;
    NameSet prewhere_values;
    PrewhereSharedValues values;
};

PrewhereSharedValues collectPrewhereSharedValues(
    const QueryNode & query_node,
    const QueryTreeNodePtr & table_expression,
    const ActionsDAG & prewhere_actions_dag,
    const PlannerContext & planner_context)
{
    if (VirtualColumnUtils::isDeterministicInScopeOfQuery(prewhere_actions_dag.getOutputs().front()))
        return {};

    const auto * table_node = table_expression->as<TableNode>();
    const auto * table_function_node = table_expression->as<TableFunctionNode>();

    /// `FINAL` merges the rows after `PREWHERE`, so it would also merge the values.
    const auto & modifiers = table_node ? table_node->getTableExpressionModifiers() : table_function_node->getTableExpressionModifiers();
    if (modifiers && modifiers->hasFinal())
        return {};

    const auto & storage_snapshot = table_node ? table_node->getStorageSnapshot() : table_function_node->getStorageSnapshot();
    PrewhereSharedValuesCollector collector(
        prewhere_actions_dag, table_expression, storage_snapshot->metadata->getColumns(), planner_context);

    for (const auto & child : query_node.getChildren())
        if (child != query_node.getPrewhere() && child != query_node.getJoinTreeNode())
            collector.visit(child);

    const auto join_tree_nodes = buildTableExpressionsStack(query_node.getJoinTreeNode());

    for (const auto & join_tree_node : join_tree_nodes)
        if (const auto * array_join_node = join_tree_node->as<ArrayJoinNode>())
            collector.visit(array_join_node->getJoinExpressionsNode());

    bool is_padded_by_join = false;
    for (const auto & join_tree_node : join_tree_nodes)
    {
        const auto * join_node = join_tree_node->as<JoinNode>();
        if (!join_node)
            continue;

        collector.visit(join_node->getJoinExpression(), /*in_join_condition=*/ true);

        auto is_from = [&](const TableExpressionNodePtr & side)
        {
            return std::ranges::any_of(
                extractTableExpressions(side), [&](const auto & node) { return node.get() == table_expression.get(); });
        };
        is_padded_by_join |= (isRightOrFull(join_node->getKind()) && is_from(join_node->getLeftTableExpressionNodeTyped()))
            || (isLeftOrFull(join_node->getKind()) && is_from(join_node->getRightTableExpressionNodeTyped()));
    }

    auto values = std::move(collector.getValues());

    /// For the rows without a match, the JOIN would return a default value instead of a value of the function.
    if (is_padded_by_join)
        for (auto & [_, names] : values)
            names.clear();

    return values;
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
        CollectSourceColumnsVisitor::inlineAliasColumnsInVolatileExpression(query_node_typed.getPrewhere());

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

        auto shared_values
            = collectPrewhereSharedValues(query_node_typed, prewhere_table_expression, prewhere_actions_dag, *planner_context);
        for (const auto & node : prewhere_actions_dag.getNodes())
            if (shared_values.contains(node.result_name) && !existing_outputs.contains(&node))
                prewhere_actions_dag.getOutputs().push_back(&node);

        table_expression_data.setPrewhereFilterActions(std::move(prewhere_actions_dag), std::move(shared_values));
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
