#include <Planner/PlannerContext.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Columns/ColumnConst.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <IO/WriteHelpers.h>
#include <base/unit.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool make_distributed_plan;
    extern const SettingsBool parallel_replicas_plan_based;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Plan-based parallel replicas build an ordinary local plan and only later, in
/// `QueryPlanOptimizations::applyParallelReplicas`, serialize a fragment of it for the replicas.
static bool usesPlanBasedParallelReplicas(const ContextPtr & context)
{
    return context->getSettingsRef()[Setting::parallel_replicas_plan_based] && context->canUseParallelReplicasOnInitiator();
}

/// A plan built with `make_distributed_plan` may be split into fragments by
/// `QueryPlan::convertToDistributed` and shipped to workers.
static bool usesDistributedPlan(const ContextPtr & context)
{
    return context->getSettingsRef()[Setting::make_distributed_plan];
}

/// The settings are checked on both the local and the query-level context. The local context
/// applies the SETTINGS clause of a subquery, and some storages (e.g. `StorageView`,
/// `StorageTimeSeries`, the PromQL storages) plan a generated query with fresh `SelectQueryOptions`,
/// so neither the local settings nor the sticky `SelectQueryOptions::building_distributed_plan` see
/// the enclosing query's mode in every case. The query-level context is the one the outer
/// interpreter optimizes the top-level plan under, and no nested SETTINGS clause can change it.
/// This is the same rule the query result cache checks in `Planner` use.
static bool mayShipPlanFragment(const ContextPtr & context)
{
    const auto may_ship = [](const ContextPtr & ctx) { return usesDistributedPlan(ctx) || usesPlanBasedParallelReplicas(ctx); };
    return may_ship(context) || (context->hasQueryContext() && may_ship(context->getQueryContext()));
}

const ColumnIdentifier & GlobalPlannerContext::createColumnIdentifier(const QueryTreeNodePtr & column_node)
{
    const auto & column_node_typed = column_node->as<ColumnNode &>();
    auto column_source_node = column_node_typed.getColumnSource();

    return createColumnIdentifier(column_node_typed.getColumn(), column_source_node);
}

static std::string buildColumnIdentifier(const NameAndTypePair & column, const QueryTreeNodePtr & column_source_node)
{
    const auto & source_alias = column_source_node->getAlias();
    if (!source_alias.empty())
        return backQuoteIfNeed(source_alias) + "." + backQuoteIfNeed(column.name);
    return column.name;
}

const ColumnIdentifier & GlobalPlannerContext::createColumnIdentifier(const NameAndTypePair & column, const QueryTreeNodePtr & column_source_node)
{
    auto column_identifier = buildColumnIdentifier(column, column_source_node);

    auto [it, inserted] = column_identifiers.emplace(std::move(column_identifier));
    if (!inserted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column identifier {} is already registered", *it);

    return *it;
}

const ColumnIdentifier & GlobalPlannerContext::createColumnIdentifierOrGet(const NameAndTypePair & column, const QueryTreeNodePtr & column_source_node)
{
    auto column_identifier = buildColumnIdentifier(column, column_source_node);

    auto [it, inserted] = column_identifiers.emplace(std::move(column_identifier));
    return *it;
}

bool GlobalPlannerContext::hasColumnIdentifier(const ColumnIdentifier & column_identifier)
{
    return column_identifiers.contains(column_identifier);
}

void GlobalPlannerContext::collectTableExpressionDataForCorrelatedColumns(
    const QueryTreeNodePtr & table_expression_node,
    const PlannerContextPtr & planner_context)
{

    auto * query_node = table_expression_node->as<QueryNode>();
    auto * union_node = table_expression_node->as<UnionNode>();
    chassert(query_node != nullptr && query_node->isCorrelated() || union_node != nullptr && union_node->isCorrelated());

    shared_table_expression_data_owners.push_back(planner_context);
    const auto & correlated_columns = query_node ? query_node->getCorrelatedColumns().getNodes() : union_node->getCorrelatedColumns().getNodes();
    for (const auto & column : correlated_columns)
    {
        auto column_source = column->as<ColumnNode>()->getColumnSource();
        shared_table_expression_data.emplace(column_source, &planner_context->getTableExpressionDataOrThrow(column_source));
    }
}

PlannerContext::PlannerContext(ContextMutablePtr query_context_, GlobalPlannerContextPtr global_planner_context_, const SelectQueryOptions & select_query_options_)
    : query_context(std::move(query_context_))
    , global_planner_context(std::move(global_planner_context_))
    , is_ast_level_optimization_allowed(!(query_context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY || select_query_options_.ignore_ast_optimizations))
    , may_be_serialized_for_remote_execution(select_query_options_.build_logical_plan
        || select_query_options_.building_distributed_plan
        || mayShipPlanFragment(query_context))
    , view_source_in_subqueries(select_query_options_.view_source_in_subqueries)
{}

PlannerContext::PlannerContext(ContextMutablePtr query_context_, PlannerContextPtr planner_context_)
    : query_context(std::move(query_context_))
    , global_planner_context(planner_context_->global_planner_context)
    , is_ast_level_optimization_allowed(planner_context_->is_ast_level_optimization_allowed)
    , may_be_serialized_for_remote_execution(planner_context_->may_be_serialized_for_remote_execution
        || mayShipPlanFragment(query_context))
    , view_source_in_subqueries(planner_context_->view_source_in_subqueries)
{}

TableExpressionData & PlannerContext::getOrCreateTableExpressionData(const QueryTreeNodePtr & table_expression_node)
{
    auto & shared_table_expression_data = getSharedTableExpressionDataMap();
    if (auto it = shared_table_expression_data.find(table_expression_node); it != shared_table_expression_data.end())
        return *it->second;

    auto [it, _] = table_expression_node_to_data.emplace(table_expression_node, TableExpressionData());
    return it->second;
}

const TableExpressionData & PlannerContext::getTableExpressionDataOrThrow(const QueryTreeNodePtr & table_expression_node) const
{
    auto table_expression_data_it = table_expression_node_to_data.find(table_expression_node);
    if (table_expression_data_it == table_expression_node_to_data.end())
    {
        const auto & shared_table_expression_data = getSharedTableExpressionDataMap();
        if (auto it = shared_table_expression_data.find(table_expression_node); it != shared_table_expression_data.end())
            return *it->second;

        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Table expression {} is not registered in planner context",
            table_expression_node->formatASTForErrorMessage());
    }

    return table_expression_data_it->second;
}

TableExpressionData & PlannerContext::getTableExpressionDataOrThrow(const QueryTreeNodePtr & table_expression_node)
{
    auto table_expression_data_it = table_expression_node_to_data.find(table_expression_node);
    if (table_expression_data_it == table_expression_node_to_data.end())
    {
        auto & shared_table_expression_data = getSharedTableExpressionDataMap();

        auto it = shared_table_expression_data.find(table_expression_node);
        if (it != shared_table_expression_data.end())
            return *it->second;

        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Table expression {} is not registered in planner context",
            table_expression_node->formatASTForErrorMessage());
    }

    return table_expression_data_it->second;
}

const TableExpressionData * PlannerContext::getTableExpressionDataOrNull(const QueryTreeNodePtr & table_expression_node) const
{
    auto table_expression_data_it = table_expression_node_to_data.find(table_expression_node);
    if (table_expression_data_it == table_expression_node_to_data.end())
    {
        const auto & shared_table_expression_data = getSharedTableExpressionDataMap();

        if (auto it = shared_table_expression_data.find(table_expression_node); it != shared_table_expression_data.end())
            return it->second;

        return nullptr;
    }

    return &table_expression_data_it->second;
}

TableExpressionData * PlannerContext::getTableExpressionDataOrNull(const QueryTreeNodePtr & table_expression_node)
{
    auto table_expression_data_it = table_expression_node_to_data.find(table_expression_node);
    if (table_expression_data_it == table_expression_node_to_data.end())
    {
        auto & shared_table_expression_data = getSharedTableExpressionDataMap();

        if (auto it = shared_table_expression_data.find(table_expression_node); it != shared_table_expression_data.end())
            return it->second;

        return nullptr;
    }

    return &table_expression_data_it->second;
}

const ColumnIdentifier & PlannerContext::getColumnNodeIdentifierOrThrow(const QueryTreeNodePtr & column_node) const
{
    auto & column_node_typed = column_node->as<ColumnNode &>();
    const auto & column_name = column_node_typed.getColumnName();
    auto column_source = column_node_typed.getColumnSource();
    const auto & table_expression_data = getTableExpressionDataOrThrow(column_source);
    return table_expression_data.getColumnIdentifierOrThrow(column_name);
}

const ColumnIdentifier * PlannerContext::getColumnNodeIdentifierOrNull(const QueryTreeNodePtr & column_node) const
{
    auto & column_node_typed = column_node->as<ColumnNode &>();
    const auto & column_name = column_node_typed.getColumnName();
    auto column_source = column_node_typed.getColumnSourceOrNull();
    if (!column_source)
        return nullptr;

    const auto * table_expression_data = getTableExpressionDataOrNull(column_source);
    if (!table_expression_data)
        return nullptr;

    return table_expression_data->getColumnIdentifierOrNull(column_name);
}

namespace
{

bool hasGetScalarFunction(const IQueryTreeNode & node)
{
    checkStackSize();

    if (const auto * function_node = node.as<FunctionNode>(); function_node && function_node->getFunctionName() == "__getScalar")
        return true;

    for (const auto & child : node.getChildren())
    {
        if (child && hasGetScalarFunction(*child))
            return true;
    }

    return false;
}

/// Replaces each __getScalar call with the value a receiving server folds it into: below 1 MiB, outside the ON of an ASOF root join.
bool foldScalarsAsReceiversDo(
    QueryTreeNodePtr & node, const IQueryTreeNode * asof_join_expression, bool in_asof_join_expression, const ContextPtr & context)
{
    checkStackSize();

    if (const auto * function_node = node->as<FunctionNode>(); function_node && function_node->getFunctionName() == "__getScalar")
    {
        if (in_asof_join_expression)
            return false;

        auto column = tryGetScalarConstantColumn(node, context);
        if (!column || column->byteSize() >= 1_MiB || assert_cast<const ColumnConst &>(*column).getDataColumn().isDummy())
            return false;

        node = std::make_shared<ConstantNode>(ConstantValue::wrapToColumnConst(column), node->getResultType());
        return true;
    }

    if (const auto * query_node = node->as<QueryNode>())
    {
        in_asof_join_expression = false;
        asof_join_expression = nullptr;

        const auto & join_tree_node = query_node->getJoinTreeNode();
        const auto * join_node = join_tree_node ? join_tree_node->as<JoinNode>() : nullptr;
        if (join_node && join_node->getStrictness() == JoinStrictness::Asof && join_node->hasJoinExpression())
            asof_join_expression = join_node->getJoinExpression().get();
    }
    else if (node->getNodeType() == QueryTreeNodeType::UNION || node->getNodeType() == QueryTreeNodeType::LAMBDA)
    {
        in_asof_join_expression = false;
        asof_join_expression = nullptr;
    }

    bool replaced = false;
    for (auto & child : node->getChildren())
    {
        if (child)
            replaced |= foldScalarsAsReceiversDo(
                child, asof_join_expression, in_asof_join_expression || child.get() == asof_join_expression, context);
    }

    return replaced;
}

}

PlannerContext::SetKey PlannerContext::createSetKey(const DataTypePtr & left_operand_type, const QueryTreeNodePtr & set_source_node) const
{
    QueryTreeNodePtr set_source_node_to_hash = set_source_node;
    const auto set_source_node_type = set_source_node->getNodeType();
    if ((set_source_node_type == QueryTreeNodeType::QUERY || set_source_node_type == QueryTreeNodeType::UNION)
        && hasGetScalarFunction(*set_source_node))
    {
        auto folded_set_source_node = set_source_node->clone();
        if (foldScalarsAsReceiversDo(folded_set_source_node, nullptr, false, getQueryContext()))
            set_source_node_to_hash = std::move(folded_set_source_node);
    }
    else if (auto scalar_column = tryGetScalarConstantColumn(set_source_node, getQueryContext()))
    {
        /// An initiator holds an Array-typed scalar subquery as a `__getScalar` reference, every other server its value.
        set_source_node_to_hash = std::make_shared<ConstantNode>(
            ConstantValue::wrapToColumnConst(scalar_column), set_source_node->getResultType());
    }

    /// Here and in other places, ignore the CTE name to make the distributed header compatible (we substitute CTE with a subquery).
    const auto set_source_hash = set_source_node_to_hash->getTreeHash({ .compare_aliases = false, .ignore_cte = true });

    const bool left_operand_is_cast_to_set_source_type = set_source_node_type == QueryTreeNodeType::QUERY
        || set_source_node_type == QueryTreeNodeType::UNION
        || set_source_node_type == QueryTreeNodeType::TABLE;

    if (!left_operand_is_cast_to_set_source_type)
    {
        /* We need to hash the type of the left operand because we can build different sets for different types.
         * (It's done for performance reasons. It's cheaper to convert a small set of values from literal to the type of the left operand.)
         *
         * For example in expression `(a :: Decimal(9, 1) IN (1.0, 2.5)) AND (b :: Decimal(9, 0) IN (1, 2.5))`
         * we need to build two different sets:
         *   - `{1, 2.5} :: Set(Decimal(9, 1))` for a
         *   - `{1} :: Set(Decimal(9, 0))` for b (2.5 omitted because it's not representable as Decimal(9, 0)).
         */
        return "__set_" + left_operand_type->getName() + '_' + toString(set_source_hash);
    }

    /// For other cases we will cast left operand to the type of the set source, so no difference in types.
    return "__set_" + toString(set_source_hash);
}

}
