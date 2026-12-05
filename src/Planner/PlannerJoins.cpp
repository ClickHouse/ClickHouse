#include <Planner/PlannerJoins.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>

#include <base/PackedStringRef.h>
#include <base/getL2CacheSize.h>

#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDynamic.h>

#include <Storages/IStorage.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageDictionary.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>

#include <Dictionaries/IDictionary.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Interpreters/Context.h>
#include <Interpreters/ConstantJoin.h>
#include <Interpreters/DirectJoin.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/IKeyValueEntity.h>
#include <Interpreters/JoinSwitcher.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/PasteJoin.h>
#include <Interpreters/SpillingHashJoin.h>

#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerContext.h>
#include <Planner/Utils.h>

#include <Core/Joins.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>

#include <stack>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_lookup_index;
    extern const SettingsBool collect_hash_table_stats_during_joins;
    extern const SettingsBool join_any_take_last_row;
    extern const SettingsBool join_use_nulls;
    extern const SettingsUInt64 max_size_to_preallocate_for_joins;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsBool allow_general_join_planning;
    extern const SettingsJoinAlgorithm join_algorithm;
    extern const SettingsUInt64 parallel_hash_join_threshold;
    extern const SettingsHashJoinLayout hash_join_layout;
    extern const SettingsBool enable_hash_join_row_store;
    extern const SettingsDouble min_rows_ratio_for_hash_join_row_store;
    extern const SettingsUInt64 min_rows_for_packed_string_keys_in_hash_join;
    extern const SettingsUInt64 min_string_column_bytes_for_hash_join_row_store;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsNonZeroUInt64 grace_hash_join_initial_buckets;
    extern const SettingsNonZeroUInt64 grace_hash_join_max_buckets;
    extern const SettingsBool allow_dynamic_type_in_join_keys;
    extern const SettingsUInt64 max_bytes_before_external_join;
    extern const SettingsDouble max_bytes_ratio_before_external_join;
    extern const SettingsUInt64 max_rows_in_join;
    extern const SettingsUInt64 max_bytes_in_join;
}

namespace ServerSetting
{
    extern const ServerSettingsUInt64 max_entries_for_hash_table_stats;
}

namespace ErrorCodes
{
    extern const int INCOMPATIBLE_TYPE_OF_JOIN;
    extern const int INVALID_JOIN_ON_EXPRESSION;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int ILLEGAL_COLUMN;
}

void JoinClause::dump(WriteBuffer & buffer) const
{
    auto dump_dag_nodes = [&](const ActionsDAG::NodeRawConstPtrs & dag_nodes)
    {
        String dag_nodes_dump;

        if (!dag_nodes.empty())
        {
            for (const auto & dag_node : dag_nodes)
            {
                dag_nodes_dump += dag_node->result_name;
                dag_nodes_dump += " ";
                dag_nodes_dump += dag_node->result_type->getName();
                dag_nodes_dump += ", ";
            }

            dag_nodes_dump.pop_back();
            dag_nodes_dump.pop_back();
        }

        return dag_nodes_dump;
    };

    buffer << "left_key_nodes: " << dump_dag_nodes(left_key_nodes);
    buffer << " right_key_nodes: " << dump_dag_nodes(right_key_nodes);

    if (!left_filter_condition_nodes.empty())
        buffer << " left_condition_nodes: " + dump_dag_nodes(left_filter_condition_nodes);

    if (!right_filter_condition_nodes.empty())
        buffer << " right_condition_nodes: " + dump_dag_nodes(right_filter_condition_nodes);

    if (!asof_conditions.empty())
    {
        buffer << " asof_conditions: ";
        size_t asof_conditions_size = asof_conditions.size();

        for (size_t i = 0; i < asof_conditions_size; ++i)
        {
            const auto & asof_condition = asof_conditions[i];

            buffer << " key_index: " << asof_condition.key_index;
            buffer << " inequality: " << toString(asof_condition.asof_inequality);

            if (i + 1 != asof_conditions_size)
                buffer << ',';
        }
    }
}

String JoinClause::dump() const
{
    WriteBufferFromOwnString buffer;
    dump(buffer);

    return buffer.str();
}

JoinClause JoinClause::concatClauses(const JoinClause & lhs, const JoinClause & rhs)
{
    const auto concat_ptrs_into = [](const ActionsDAG::NodeRawConstPtrs & lhs_ptrs,
                                     const ActionsDAG::NodeRawConstPtrs & rhs_ptrs,
                                     ActionsDAG::NodeRawConstPtrs & result)
    {
        result.reserve(lhs_ptrs.size() + rhs_ptrs.size());
        result.insert(result.end(), lhs_ptrs.begin(), lhs_ptrs.end());
        result.insert(result.end(), rhs_ptrs.begin(), rhs_ptrs.end());
    };

    JoinClause result;
    const auto lhs_key_size = lhs.left_key_nodes.size();

    concat_ptrs_into(lhs.left_key_nodes, rhs.left_key_nodes, result.left_key_nodes);
    concat_ptrs_into(lhs.right_key_nodes, rhs.right_key_nodes, result.right_key_nodes);
    concat_ptrs_into(lhs.left_filter_condition_nodes, rhs.left_filter_condition_nodes, result.left_filter_condition_nodes);
    concat_ptrs_into(lhs.right_filter_condition_nodes, rhs.right_filter_condition_nodes, result.right_filter_condition_nodes);
    concat_ptrs_into(lhs.residual_filter_condition_nodes, rhs.residual_filter_condition_nodes, result.residual_filter_condition_nodes);

    result.asof_conditions.reserve(lhs.asof_conditions.size() + rhs.asof_conditions.size());
    // We can keep the indices from left hand side, because their position remain the same
    result.asof_conditions = lhs.asof_conditions;
    // And offset the indices from rhs according to lhs size
    std::transform(
        rhs.asof_conditions.begin(),
        rhs.asof_conditions.end(),
        std::back_inserter(result.asof_conditions),
        [&lhs_key_size](const ASOFCondition & asof_condition)
        { return ASOFCondition{asof_condition.key_index + lhs_key_size, asof_condition.asof_inequality}; });

    // The same with null-safe comparisons
    result.nullsafe_compare_key_indexes = lhs.nullsafe_compare_key_indexes;
    // And offset the indices from rhs according to lhs size
    for (const auto key_index : rhs.nullsafe_compare_key_indexes)
        result.nullsafe_compare_key_indexes.insert(key_index + lhs_key_size);

    return result;
}

using TableExpressionSet = std::unordered_set<const IQueryTreeNode *>;

TableExpressionSet extractTableExpressionsSet(const TableExpressionNodePtr & node)
{
    TableExpressionSet res;
    for (const auto & expr : extractTableExpressions(node, true))
        res.insert(expr.get());

    return res;
}

std::set<JoinTableSide> extractJoinTableSidesFromExpression(
    const IQueryTreeNode * expression_root_node,
    const TableExpressionSet & left_table_expressions,
    const TableExpressionSet & right_table_expressions,
    const JoinNode & join_node)
{
    std::set<JoinTableSide> table_sides;
    std::vector<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(expression_root_node);

    while (!nodes_to_process.empty())
    {
        const auto * node_to_process = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (const auto * function_node = node_to_process->as<FunctionNode>())
        {
            for (const auto & child : function_node->getArguments())
                nodes_to_process.push_back(child.get());

            continue;
        }

        const auto * column_node = node_to_process->as<ColumnNode>();
        if (!column_node)
            continue;

        const auto & input_name = column_node->getColumnName();
        const auto * column_source = column_node->getColumnSource().get();
        if (!column_source)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "No source for column {} in JOIN {}", input_name, join_node.formatASTForErrorMessage());

        bool is_column_from_left_expr = left_table_expressions.contains(column_source);
        bool is_column_from_right_expr = right_table_expressions.contains(column_source);

        if (!is_column_from_left_expr && !is_column_from_right_expr)
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "JOIN {} actions has column {} that do not exist in left {} or right {} table expression columns",
                join_node.formatASTForErrorMessage(),
                column_source->formatASTForErrorMessage(),
                join_node.getLeftTableExpressionNode()->formatASTForErrorMessage(),
                join_node.getRightTableExpressionNode()->formatASTForErrorMessage());

        auto input_table_side = is_column_from_left_expr ? JoinTableSide::Left : JoinTableSide::Right;
        table_sides.insert(input_table_side);
    }

    return table_sides;
}

static const ActionsDAG::Node * appendExpression(
    ActionsDAG & dag,
    const QueryTreeNodePtr & expression,
    const PlannerContextPtr & planner_context,
    const JoinNode & join_node)
{
    ColumnNodePtrWithHashSet empty_correlated_columns_set;
    PlannerActionsVisitor join_expression_visitor(planner_context, empty_correlated_columns_set);
    auto [join_expression_dag_node_raw_pointers, correlated_subtrees] = join_expression_visitor.visit(dag, expression);
    correlated_subtrees.assertEmpty("in JOINs");
    if (join_expression_dag_node_raw_pointers.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "JOIN {} ON clause contains multiple expressions",
            join_node.formatASTForErrorMessage());

    return join_expression_dag_node_raw_pointers[0];
}

static void buildJoinClauseImpl(
    ActionsDAG & left_dag,
    ActionsDAG & right_dag,
    ActionsDAG & joined_dag,
    const PlannerContextPtr & planner_context,
    const QueryTreeNodePtr & join_expression,
    const TableExpressionSet & left_table_expressions,
    const TableExpressionSet & right_table_expressions,
    const JoinNode & join_node,
    const bool is_simple,
    JoinClause & join_clause)
{
    std::string function_name;
    auto * function_node = join_expression->as<FunctionNode>();
    if (function_node)
    {
        function_name = function_node->getFunctionName();
        if (!function_node->isOrdinaryCall())
        {
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "Unexpected function '{}' in JOIN ON section, only ordinary functions are supported, in expression: {}",
                function_name, function_node->formatASTForErrorMessage());
        }
    }

    auto asof_inequality = getASOFJoinInequality(function_name);
    bool is_asof_join_inequality = join_node.getStrictness() == JoinStrictness::Asof && asof_inequality != ASOFJoinInequality::None;

    if (function_name == "equals" || function_name == "isNotDistinctFrom" || is_asof_join_inequality)
    {
        const auto left_child = function_node->getArguments().getNodes().at(0);
        const auto right_child = function_node->getArguments().getNodes().at(1);

        auto left_expression_sides
            = extractJoinTableSidesFromExpression(left_child.get(), left_table_expressions, right_table_expressions, join_node);

        auto right_expression_sides
            = extractJoinTableSidesFromExpression(right_child.get(), left_table_expressions, right_table_expressions, join_node);

        if (left_expression_sides.empty() && right_expression_sides.empty())
        {
            throw Exception(
                ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "JOIN {} ON expression expected non-empty left and right table expressions",
                join_node.formatASTForErrorMessage());
        }
        if (left_expression_sides.size() == 1 && right_expression_sides.empty())
        {
            auto expression_side = *left_expression_sides.begin();
            auto & dag = expression_side == JoinTableSide::Left ? left_dag : right_dag;
            const auto * node = appendExpression(dag, join_expression, planner_context, join_node);
            join_clause.addCondition(expression_side, node);
        }
        else if (left_expression_sides.empty() && right_expression_sides.size() == 1)
        {
            auto expression_side = *right_expression_sides.begin();
            auto & dag = expression_side == JoinTableSide::Left ? left_dag : right_dag;
            const auto * node = appendExpression(dag, join_expression, planner_context, join_node);
            join_clause.addCondition(expression_side, node);
        }
        else if (left_expression_sides.size() == 1 && right_expression_sides.size() == 1)
        {
            auto left_expression_side = *left_expression_sides.begin();
            auto right_expression_side = *right_expression_sides.begin();

            if (left_expression_side != right_expression_side)
            {
                if (is_simple && (function_name == "or" || function_name == "and"))
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Cannot build simple join clause for '{}' expression containing expressions from both tables",
                        function_name);
                auto left_key = left_child;
                auto right_key = right_child;

                if (left_expression_side == JoinTableSide::Right)
                {
                    left_key = right_child;
                    right_key = left_child;
                    asof_inequality = reverseASOFJoinInequality(asof_inequality);
                }

                const auto * left_node = appendExpression(left_dag, left_key, planner_context, join_node);
                const auto * right_node = appendExpression(right_dag, right_key, planner_context, join_node);

                if (is_asof_join_inequality)
                {
                    if (join_clause.hasASOF())
                    {
                        throw Exception(
                            ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                            "JOIN {} ASOF JOIN expects exactly one inequality in ON section",
                            join_node.formatASTForErrorMessage());
                    }

                    join_clause.addASOFKey(left_node, right_node, asof_inequality);
                }
                else
                {
                    bool null_safe_comparison = function_name == "isNotDistinctFrom";
                    join_clause.addKey(left_node, right_node, null_safe_comparison);
                }
            }
            else
            {
                auto & dag = left_expression_side == JoinTableSide::Left ? left_dag : right_dag;
                const auto * node = appendExpression(dag, join_expression, planner_context, join_node);
                join_clause.addCondition(left_expression_side, node);
            }
        }
        else
        {
            auto join_use_nulls = planner_context->getQueryContext()->getSettingsRef()[Setting::join_use_nulls];
            /// If join_use_nulls = true, the columns nullability will be changed later which make this expression not right.
            if (!join_use_nulls)
            {
                /// expression involves both tables.
                const auto * node = appendExpression(joined_dag, join_expression, planner_context, join_node);
                join_clause.addResidualCondition(node);
            }
            else
            {
                throw Exception(
                    ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                    "{} JOIN ON expression {} contains column from left and right table, which is not supported with `join_use_nulls`",
                    toString(join_node.getKind()),
                    join_expression->formatASTForErrorMessage());
            }
        }
    }
    else
    {
        auto expression_sides
            = extractJoinTableSidesFromExpression(join_expression.get(), left_table_expressions, right_table_expressions, join_node);
        // expression_sides.empty() = true, the expression is constant
        if (expression_sides.empty() || expression_sides.size() == 1)
        {
            auto expression_side = expression_sides.empty() ? JoinTableSide::Right : *expression_sides.begin();
            auto & dag = expression_side == JoinTableSide::Left ? left_dag : right_dag;
            const auto * node = appendExpression(dag, join_expression, planner_context, join_node);
            join_clause.addCondition(expression_side, node);
        }
        else
        {
            auto join_use_nulls = planner_context->getQueryContext()->getSettingsRef()[Setting::join_use_nulls];
            /// If join_use_nulls = true, the columns' nullability will be changed later which make this expression not applicable.
            auto strictness = join_node.getStrictness();
            auto kind = join_node.getKind();
            bool can_be_moved_out
                = strictness == JoinStrictness::All && (kind == JoinKind::Inner || kind == JoinKind::Cross || kind == JoinKind::Comma);
            if (can_be_moved_out || !join_use_nulls)
            {
                const auto * node = appendExpression(joined_dag, join_expression, planner_context, join_node);
                join_clause.addResidualCondition(node);
            }
            else
            {
                throw Exception(
                    ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                    "{} JOIN ON expression {} contains column from left and right table, which is not supported with `join_use_nulls`",
                    toString(join_node.getKind()),
                    join_expression->formatASTForErrorMessage());
            }
        }
    }
}

static JoinClauses makeCrossProduct(const JoinClauses & lhs, const JoinClauses & rhs)
{
    JoinClauses result;
    for (const auto & rhs_clause : rhs)
    {
        for (const auto & lhs_clause : lhs)
        {
            result.emplace_back(JoinClause::concatClauses(lhs_clause, rhs_clause));
        }
    }

    return result;
}

static void buildSimpleJoinClause(
    ActionsDAG & left_dag,
    ActionsDAG & right_dag,
    ActionsDAG & joined_dag,
    const PlannerContextPtr & planner_context,
    const QueryTreeNodePtr & join_expression,
    const TableExpressionSet & left_table_expressions,
    const TableExpressionSet & right_table_expressions,
    const JoinNode & join_node,
    JoinClause & join_clause)
{
    buildJoinClauseImpl(
        left_dag,
        right_dag,
        joined_dag,
        planner_context,
        join_expression,
        left_table_expressions,
        right_table_expressions,
        join_node,
        true,
        join_clause);
}

static void buildJoinClause(
    ActionsDAG & left_dag,
    ActionsDAG & right_dag,
    ActionsDAG & joined_dag,
    const PlannerContextPtr & planner_context,
    const QueryTreeNodePtr & join_expression,
    const TableExpressionSet & left_table_expressions,
    const TableExpressionSet & right_table_expressions,
    const JoinNode & join_node,
    JoinClause & join_clause)
{
    std::string function_name;
    auto * function_node = join_expression->as<FunctionNode>();
    if (function_node)
    {
        function_name = function_node->getFunctionName();
        if (!function_node->isOrdinaryCall())
        {
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "Unexpected function '{}' in JOIN ON section, only ordinary functions are supported, in expression: {}",
                function_name, function_node->formatASTForErrorMessage());
        }
    }

    /// For 'and' function go into children
    if (function_name == "and")
    {
        for (const auto & child : function_node->getArguments())
        {
            buildJoinClause(
                left_dag,
                right_dag,
                joined_dag,
                planner_context,
                child,
                left_table_expressions,
                right_table_expressions,
                join_node,
                join_clause);
        }

        return;
    }

    buildJoinClauseImpl(
        left_dag,
        right_dag,
        joined_dag,
        planner_context,
        join_expression,
        left_table_expressions,
        right_table_expressions,
        join_node,
        false,
        join_clause);
}

static JoinClauses buildJoinClauses(
    ActionsDAG & left_dag,
    ActionsDAG & right_dag,
    ActionsDAG & joined_dag,
    const PlannerContextPtr & planner_context,
    const QueryTreeNodePtr & join_expression,
    const TableExpressionSet & left_table_expressions,
    const TableExpressionSet & right_table_expressions,
    const JoinNode & join_node)
{
    if (join_expression->getNodeType() != QueryTreeNodeType::FUNCTION)
    {
        JoinClauses result;
        result.emplace_back();
        buildSimpleJoinClause(
            left_dag,
            right_dag,
            joined_dag,
            planner_context,
            join_expression,
            left_table_expressions,
            right_table_expressions,
            join_node,
            result.front());
        return result;
    }

    std::unordered_map<const IQueryTreeNode *, JoinClauses> built_clauses;
    std::stack<QueryTreeNodePtr> nodes_to_process;
    nodes_to_process.push(join_expression);

    auto get_and_check_built_clause = [&built_clauses](const IQueryTreeNode* node) -> JoinClauses &
    {
        auto it = built_clauses.find(node);
        if (it == built_clauses.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Join clauses are not built for node: {}", node->formatASTForErrorMessage());

        if (it->second.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Join clauses are already used for node: {}", node->formatASTForErrorMessage());

        return it->second;
    };

    while (!nodes_to_process.empty())
    {
        auto node = nodes_to_process.top();
        auto * function_node = node->as<FunctionNode>();
        const auto function_name = function_node ? function_node->getFunctionName() : String();
        const auto expression_sides
            = extractJoinTableSidesFromExpression(node.get(), left_table_expressions, right_table_expressions, join_node);
        // If the expression is a logical expression and it contains expressions from both sides, let's combine the clauses, otherwise let's just build one join clause
        if ((function_name == "and" || function_name == "or") && expression_sides.size() == 2)
        {
            auto & arguments = function_node->getArguments().getNodes();
            auto * first_argument = arguments.front().get();
            if (const auto it = built_clauses.find(first_argument); it == built_clauses.end())
            {
                for (auto & argument : arguments)
                    nodes_to_process.push(argument);

                continue;
            }

            nodes_to_process.pop();
            JoinClauses result;
            if (function_name == "or")
            {
                for (auto & argument : arguments)
                {
                    auto & child_res = get_and_check_built_clause(argument.get());
                    result.insert(result.end(), std::make_move_iterator(child_res.begin()), std::make_move_iterator(child_res.end()));
                    child_res.clear();
                }

                // When some expressions have key expressions and some doesn't, then let's plan the whole OR expression as a single clause to eliminate the chance that some clauses might end up without key expressions
                // TODO(antaljanosbenjamin): Analyze the expressions first, so join clauses are not built unnecessarily.
                const auto with_key_expression = static_cast<size_t>(std::count_if(
                    result.begin(), result.end(), [](const JoinClause & clause) { return !clause.getLeftKeyNodes().empty(); }));

                if (result.size() > 1 && with_key_expression != 0 && with_key_expression < result.size())
                {
                    result.clear();
                    result.emplace_back();
                    buildSimpleJoinClause(
                        left_dag,
                        right_dag,
                        joined_dag,
                        planner_context,
                        node,
                        left_table_expressions,
                        right_table_expressions,
                        join_node,
                        result.front());
                }
            }
            else
            {
                auto it = arguments.begin();
                {
                    auto & child_res = get_and_check_built_clause(it->get());

                    result.insert(result.end(), std::make_move_iterator(child_res.begin()), std::make_move_iterator(child_res.end()));
                    child_res.clear();
                }
                it++;

                for (; it != arguments.end(); it++)
                {
                    auto & child_res = get_and_check_built_clause(it->get());
                    result = makeCrossProduct(result, child_res);
                    child_res.clear();
                }
            }

            built_clauses.emplace(node.get(), std::move(result));
        }
        else
        {
            nodes_to_process.pop();
            JoinClauses clauses;
            clauses.emplace_back();
            buildSimpleJoinClause(
                left_dag,
                right_dag,
                joined_dag,
                planner_context,
                node,
                left_table_expressions,
                right_table_expressions,
                join_node,
                clauses.front());

            built_clauses.emplace(node.get(), std::move(clauses));
        }
    }
    return std::move(built_clauses.at(join_expression.get()));
}

static std::pair<JoinClauses, bool /*is_inequal_join*/> buildAllJoinClauses(
    ActionsDAG & left_join_actions,
    ActionsDAG & right_join_actions,
    ActionsDAG & post_join_actions,
    const PlannerContextPtr & planner_context,
    const QueryTreeNodePtr & join_expression,
    const TableExpressionSet & join_left_table_expressions,
    const TableExpressionSet & join_right_table_expressions,
    const JoinNode & join_node,
    const FunctionNode & function_node)
{
    const auto & join_algorithms = planner_context->getQueryContext()->getSettingsRef()[Setting::join_algorithm];
    const auto is_hash_join_enabled = TableJoin::isEnabledAlgorithm(join_algorithms, JoinAlgorithm::HASH)
        || TableJoin::isEnabledAlgorithm(join_algorithms, JoinAlgorithm::AUTO);
    if (is_hash_join_enabled && planner_context->getQueryContext()->getSettingsRef()[Setting::allow_general_join_planning])
    {
        auto join_clauses = buildJoinClauses(
            left_join_actions,
            right_join_actions,
            post_join_actions,
            planner_context,
            join_expression,
            join_left_table_expressions,
            join_right_table_expressions,
            join_node);

        const auto has_residual_filters = std::any_of(
            join_clauses.begin(),
            join_clauses.end(),
            [](const JoinClause & clause) { return !clause.getResidualFilterConditionNodes().empty(); });

        return std::make_pair(std::move(join_clauses), has_residual_filters);
    }

    bool has_residual_filters = false;
    JoinClauses join_clauses;
    const auto & function_name = function_node.getFunctionName();
    if (function_name == "or")
    {
        for (const auto & child : function_node.getArguments())
        {
            join_clauses.emplace_back();

            buildJoinClause(
                left_join_actions,
                right_join_actions,
                post_join_actions,
                planner_context,
                child,
                join_left_table_expressions,
                join_right_table_expressions,
                join_node,
                join_clauses.back());
            has_residual_filters |= !join_clauses.back().getResidualFilterConditionNodes().empty();
        }
    }
    else
    {
        join_clauses.emplace_back();

        buildJoinClause(
            left_join_actions,
            right_join_actions,
            post_join_actions,
            planner_context,
            join_expression,
            join_left_table_expressions,
            join_right_table_expressions,
            join_node,
            join_clauses.back());
        has_residual_filters |= !join_clauses.back().getResidualFilterConditionNodes().empty();
    }
    return std::make_pair(std::move(join_clauses), has_residual_filters);
}

static JoinClausesAndActions buildJoinClausesAndActions(
    const ColumnsWithTypeAndName & left_table_expression_columns,
    const ColumnsWithTypeAndName & right_table_expression_columns,
    const JoinNode & join_node,
    const PlannerContextPtr & planner_context)
{
    auto context = planner_context->getQueryContext();
    ActionsDAG left_join_actions(left_table_expression_columns);
    ActionsDAG right_join_actions(right_table_expression_columns);
    ColumnsWithTypeAndName result_relation_columns;
    for (const auto & left_column : left_table_expression_columns)
    {
        result_relation_columns.push_back(left_column);
    }
    for (const auto & right_column : right_table_expression_columns)
    {
        result_relation_columns.push_back(right_column);
    }
    ActionsDAG post_join_actions(result_relation_columns);

    auto join_expression = getJoinExpressionFromNode(join_node);

    auto * function_node = join_expression->as<FunctionNode>();
    if (!function_node)
        throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
            "JOIN {} join expression expected function",
            join_node.formatASTForErrorMessage());

    size_t left_table_expression_columns_size = left_table_expression_columns.size();

    Names join_left_actions_names;
    join_left_actions_names.reserve(left_table_expression_columns_size);

    NameSet join_left_actions_names_set;
    join_left_actions_names_set.reserve(left_table_expression_columns_size);

    for (const auto & left_table_expression_column : left_table_expression_columns)
    {
        join_left_actions_names.push_back(left_table_expression_column.name);
        join_left_actions_names_set.insert(left_table_expression_column.name);
    }

    size_t right_table_expression_columns_size = right_table_expression_columns.size();

    Names join_right_actions_names;
    join_right_actions_names.reserve(right_table_expression_columns_size);

    NameSet join_right_actions_names_set;
    join_right_actions_names_set.reserve(right_table_expression_columns_size);

    for (const auto & right_table_expression_column : right_table_expression_columns)
    {
        join_right_actions_names.push_back(right_table_expression_column.name);
        join_right_actions_names_set.insert(right_table_expression_column.name);
    }

    auto join_left_table_expressions = extractTableExpressionsSet(join_node.getLeftTableExpressionNodeTyped());
    auto join_right_table_expressions = extractTableExpressionsSet(join_node.getRightTableExpressionNodeTyped());

    JoinClausesAndActions result;
    bool has_residual_filters = false;

    std::tie(result.join_clauses, has_residual_filters) = buildAllJoinClauses(
        left_join_actions,
        right_join_actions,
        post_join_actions,
        planner_context,
        join_expression,
        join_left_table_expressions,
        join_right_table_expressions,
        join_node,
        *function_node);

    auto and_function = FunctionFactory::instance().get("and", planner_context->getQueryContext());

    auto add_necessary_name_if_needed = [&](JoinTableSide join_table_side, const String & name)
    {
        auto & necessary_names = join_table_side == JoinTableSide::Left ? join_left_actions_names : join_right_actions_names;
        auto & necessary_names_set = join_table_side == JoinTableSide::Left ? join_left_actions_names_set : join_right_actions_names_set;

        auto [_, inserted] = necessary_names_set.emplace(name);
        if (inserted)
            necessary_names.push_back(name);
    };

    bool is_join_with_special_storage = false;
    if (const auto * right_table_node = join_node.getRightTableExpressionNode()->as<TableNode>())
    {
        is_join_with_special_storage = castStorage<StorageJoin>(right_table_node->getStorage(), DeferredTable::Load).get();
    }

    for (auto & join_clause : result.join_clauses)
    {
        const auto & left_filter_condition_nodes = join_clause.getLeftFilterConditionNodes();
        if (!left_filter_condition_nodes.empty())
        {
            const ActionsDAG::Node * dag_filter_condition_node = nullptr;
            if (left_filter_condition_nodes.size() > 1)
                dag_filter_condition_node = &left_join_actions.addFunction(and_function, left_filter_condition_nodes, {});
            else
                dag_filter_condition_node = left_filter_condition_nodes[0];

            join_clause.getLeftFilterConditionNodes() = {dag_filter_condition_node};
            left_join_actions.addOrReplaceInOutputs(*dag_filter_condition_node);

            add_necessary_name_if_needed(JoinTableSide::Left, dag_filter_condition_node->result_name);
        }

        const auto & right_filter_condition_nodes = join_clause.getRightFilterConditionNodes();
        if (!right_filter_condition_nodes.empty())
        {
            const ActionsDAG::Node * dag_filter_condition_node = nullptr;

            if (right_filter_condition_nodes.size() > 1)
                dag_filter_condition_node = &right_join_actions.addFunction(and_function, right_filter_condition_nodes, {});
            else
                dag_filter_condition_node = right_filter_condition_nodes[0];

            join_clause.getRightFilterConditionNodes() = {dag_filter_condition_node};
            right_join_actions.addOrReplaceInOutputs(*dag_filter_condition_node);

            add_necessary_name_if_needed(JoinTableSide::Right, dag_filter_condition_node->result_name);
        }

        chassert(join_clause.getLeftKeyNodes().size() == join_clause.getRightKeyNodes().size());
        size_t join_clause_key_nodes_size = join_clause.getLeftKeyNodes().size();

        for (size_t i = 0; i < join_clause_key_nodes_size; ++i)
        {
            auto & left_key_node = join_clause.getLeftKeyNodes()[i];
            auto & right_key_node = join_clause.getRightKeyNodes()[i];

            if (!planner_context->getQueryContext()->getSettingsRef()[Setting::allow_dynamic_type_in_join_keys])
            {
                bool is_left_key_dynamic = hasDynamicType(left_key_node->result_type);
                bool is_right_key_dynamic = hasDynamicType(right_key_node->result_type);

                if (is_left_key_dynamic || is_right_key_dynamic)
                {
                    throw DB::Exception(
                        ErrorCodes::ILLEGAL_COLUMN,
                        "JOIN on keys with Dynamic type is not supported: key {} has type {}. In order to use this key in JOIN you should cast it to any other type",
                        is_left_key_dynamic ? left_key_node->result_name : right_key_node->result_name,
                        is_left_key_dynamic ? left_key_node->result_type->getName() : right_key_node->result_type->getName());
                }
            }

            if (!left_key_node->result_type->equals(*right_key_node->result_type))
            {
                DataTypePtr common_type;

                try
                {
                    common_type = getLeastSupertype(DataTypes{left_key_node->result_type, right_key_node->result_type});
                }
                catch (Exception & ex)
                {
                    ex.addMessage("JOIN {} cannot infer common type in ON section for keys. Left key {} type {}. Right key {} type {}",
                        join_node.formatASTForErrorMessage(),
                        left_key_node->result_name,
                        left_key_node->result_type->getName(),
                        right_key_node->result_name,
                        right_key_node->result_type->getName());
                    throw;
                }

                if (!left_key_node->result_type->equals(*common_type))
                    left_key_node = &left_join_actions.addCast(*left_key_node, common_type, {}, context);

                if (!is_join_with_special_storage && !right_key_node->result_type->equals(*common_type))
                    right_key_node = &right_join_actions.addCast(*right_key_node, common_type, {}, context);
            }

            if (join_clause.isNullsafeCompareKey(i) && isNullableOrLowCardinalityNullable(left_key_node->result_type) && isNullableOrLowCardinalityNullable(right_key_node->result_type))
            {
                /**
                  * In case of null-safe comparison (a IS NOT DISTINCT FROM b),
                  * we need to wrap keys with a non-nullable type.
                  * The type `tuple` can be used for this purpose,
                  * because value tuple(NULL) is not NULL itself (moreover it has type Tuple(Nullable(T) which is not Nullable).
                  * Thus, join algorithm will match keys with values tuple(NULL).
                  * Example:
                  *   SELECT * FROM t1 JOIN t2 ON t1.a <=> t2.b
                  * This will be semantically transformed to:
                  *   SELECT * FROM t1 JOIN t2 ON tuple(t1.a) == tuple(t2.b)
                  */
                auto wrap_nullsafe_function = FunctionFactory::instance().get("tuple", planner_context->getQueryContext());
                left_key_node = &left_join_actions.addFunction(wrap_nullsafe_function, {left_key_node}, {});
                right_key_node = &right_join_actions.addFunction(wrap_nullsafe_function, {right_key_node}, {});
            }

            left_join_actions.addOrReplaceInOutputs(*left_key_node);
            right_join_actions.addOrReplaceInOutputs(*right_key_node);

            add_necessary_name_if_needed(JoinTableSide::Left, left_key_node->result_name);
            add_necessary_name_if_needed(JoinTableSide::Right, right_key_node->result_name);
        }
    }

    result.left_join_expressions_actions = left_join_actions.clone();
    result.left_join_tmp_expression_actions = std::move(left_join_actions);
    result.left_join_expressions_actions.removeUnusedActions(join_left_actions_names);
    result.right_join_expressions_actions = right_join_actions.clone();
    result.right_join_tmp_expression_actions = std::move(right_join_actions);
    result.right_join_expressions_actions.removeUnusedActions(join_right_actions_names);

    if (has_residual_filters)
    {
        /// In case of multiple disjuncts and any inequal join condition, we need to build full join on expression actions.
        /// So, for each column, we recalculate the value of the whole expression from JOIN ON to check if rows should be joined.
        if (result.join_clauses.size() > 1)
        {
            ActionsDAG residual_join_expressions_actions(result_relation_columns);
            ColumnNodePtrWithHashSet empty_correlated_columns_set;
            PlannerActionsVisitor join_expression_visitor(planner_context, empty_correlated_columns_set);
            auto [join_expression_dag_node_raw_pointers, correlated_subtrees] = join_expression_visitor.visit(residual_join_expressions_actions, join_expression);
            correlated_subtrees.assertEmpty("in JOIN condition");
            if (join_expression_dag_node_raw_pointers.size() != 1)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "JOIN {} ON clause contains multiple expressions", join_node.formatASTForErrorMessage());

            residual_join_expressions_actions.addOrReplaceInOutputs(*join_expression_dag_node_raw_pointers[0]);
            Names required_names{join_expression_dag_node_raw_pointers[0]->result_name};
            residual_join_expressions_actions.removeUnusedActions(required_names);
            result.residual_join_expressions_actions = std::move(residual_join_expressions_actions);
        }
        else
        {
            const auto & join_clause = result.join_clauses.front();
            const auto & residual_filter_condition_nodes = join_clause.getResidualFilterConditionNodes();
            auto residual_join_expressions_actions = ActionsDAG::buildFilterActionsDAG(residual_filter_condition_nodes, {}, true);
            result.residual_join_expressions_actions = std::move(residual_join_expressions_actions);
        }
        auto outputs = result.residual_join_expressions_actions->getOutputs();
        if (outputs.size() != 1)
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Only one output is expected, got: {}", result.residual_join_expressions_actions->dumpDAG());
        }
        auto output_type = removeNullable(outputs[0]->result_type);
        WhichDataType which_type(output_type);
        if (!which_type.isUInt8())
        {
            DataTypePtr uint8_ty = std::make_shared<DataTypeUInt8>();
            auto true_col = uint8_ty->createColumnConst(0, 1);
            const auto * true_node = &result.residual_join_expressions_actions->addColumn(std::move(true_col), uint8_ty, "true");
            result.residual_join_expressions_actions = ActionsDAG::buildFilterActionsDAG({outputs[0], true_node});
        }
    }

    return result;
}

JoinClausesAndActions buildJoinClausesAndActions(
    const ColumnsWithTypeAndName & left_table_expression_columns,
    const ColumnsWithTypeAndName & right_table_expression_columns,
    const QueryTreeNodePtr & join_node,
    const PlannerContextPtr & planner_context)
{
    auto & join_node_typed = join_node->as<JoinNode &>();
    if (!join_node_typed.isOnJoinExpression())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "JOIN {} join does not have ON section",
            join_node_typed.formatASTForErrorMessage());

    return buildJoinClausesAndActions(left_table_expression_columns, right_table_expression_columns, join_node_typed, planner_context);
}

std::optional<bool> tryExtractConstantFromJoinNode(const QueryTreeNodePtr & join_node)
{
    auto & join_node_typed = join_node->as<JoinNode &>();
    if (!join_node_typed.getJoinExpression())
        return {};

    return tryExtractConstantFromConditionNode(join_node_typed.getJoinExpression());
}

PreparedJoinStorage tryGetLookupJoinStorage(
    const Names & right_key_names,
    const QueryTreeNodePtr & table_expression,
    const PlannerContextPtr & planner_context)
{
    const auto & settings = planner_context->getQueryContext()->getSettingsRef();

    if (!settings[Setting::allow_experimental_lookup_index])
        return {};

    auto * table_node = table_expression->as<TableNode>();
    if (!table_node)
        return {};

    if (const auto & table_expression_modifiers = table_node->getTableExpressionModifiers();
        table_expression_modifiers
        && (table_expression_modifiers->hasFinal()
            || table_expression_modifiers->hasSampleSizeRatio()
            || table_expression_modifiers->hasSampleOffsetRatio()
            || table_expression_modifiers->hasStream()))
        return {};

    auto storage = castStorage<MergeTreeData>(table_node->getStorage(), DeferredTable::Load);
    if (!storage)
        return {};

    /// A lazily loaded table is a `StorageTableProxy` whose snapshot carries no `MergeTreeData` parts,
    /// while the lookup entity is built from the parts of the snapshot. Take the regular path for it.
    if (&table_node->getStorageSnapshot()->storage != storage.get())
        return {};

    /// A `SELECT_FILTER` row policy on the right table would be applied during regular
    /// join planning; the filled direct join built from the lookup index bypasses the
    /// right query plan, so reject this optimization to preserve visibility.
    if (getEffectiveRowPolicyFilter(*storage, planner_context->getQueryContext()))
        return {};

    /// `additional_table_filters` are applied by the regular right-side plan; the lookup
    /// direct join replaces that plan with a prebuilt entity and would ignore them.
    if (hasAdditionalTableFilterForStorage(storage, table_expression->getOriginalAlias(), planner_context->getQueryContext()))
        return {};

    /// The regular join build enforces the per-query right-side size limits while constructing the
    /// hash table; the lookup fast path reads and caches the whole right table (and later cache hits
    /// reuse it without re-checking), so it cannot honor `max_rows_in_join` / `max_bytes_in_join`.
    /// Fall back to the regular join path when either limit is active.
    if (settings[Setting::max_rows_in_join] != 0 || settings[Setting::max_bytes_in_join] != 0)
        return {};

    PreparedJoinStorage result;
    if (const auto * table_expression_data = planner_context->getTableExpressionDataOrNull(table_expression))
    {
        /// The lookup-join entity (`MergeTreeTableJoinEntity`) is built from physical columns only
        /// (`getAllPhysicalColumnsForLookupJoin`). If the right table expression reads `ALIAS` columns,
        /// the regular plan computes them from the physical columns, but the direct lookup join would
        /// request them from the physical-only entity and fail with `Cannot find column ... in table
        /// lookup cache`. Fall back to the regular join path so the alias is computed.
        if (!table_expression_data->getAliasColumnExpressions().empty())
            return {};

        const auto & column_identifier_to_column_name = table_expression_data->getColumnIdentifierToColumnName();
        result.column_mapping.insert(column_identifier_to_column_name.begin(), column_identifier_to_column_name.end());

        /// The lookup-join entity (`MergeTreeTableJoinEntity`) only contains the top-level physical
        /// columns (`getAllPhysicalColumnsForLookupJoin`). The analyzer can still map a right-side
        /// column identifier to a subcolumn (e.g. `m.keys`) or a virtual column (e.g. `_part`), which
        /// is neither an alias expression nor present in that set. The regular plan materializes such
        /// a column, but the direct lookup join would request it from the physical-only entity and
        /// fail with `Cannot find column ... in table lookup cache`. Fall back to the regular join
        /// path unless every mapped right-side column is served by the lookup entity.
        NameSet lookup_entity_columns;
        for (const auto & column : table_node->getStorageSnapshot()->getColumns(GetColumnsOptions(GetColumnsOptions::AllPhysical)))
            lookup_entity_columns.insert(column.name);

        for (const auto & [_, storage_column_name] : result.column_mapping)
            if (!lookup_entity_columns.contains(storage_column_name))
                return {};
    }
    else
    {
        for (const auto & column : table_node->getStorageSnapshot()->metadata->getColumns().getOrdinary())
            result.column_mapping.emplace(column.name, column.name);
    }

    Names storage_key_names;
    storage_key_names.reserve(right_key_names.size());
    for (const auto & right_key_name : right_key_names)
    {
        auto table_column_name_it = result.column_mapping.find(right_key_name);
        if (table_column_name_it == result.column_mapping.end())
            return {};

        storage_key_names.push_back(table_column_name_it->second);
    }

    /// `tryGetLookupJoin` reads and caches *every* physical column of the right table
    /// (`getAllPhysicalColumnsForLookupJoin`), a superset of the columns this query requests. It
    /// verifies `SELECT` access on that full physical column set - computed from the same snapshot
    /// it reads - and falls back (returns an empty entity) when the grant is missing, so the lookup
    /// fast path never reads or caches a column outside the user's grants. The check lives there,
    /// not here, to avoid a window where a concurrent `ALTER ... ADD COLUMN` widens the column set
    /// between a planner-side check and the actual read.
    ///
    /// Pass the snapshot the analyzer froze on the `TableNode` - the one `result.column_mapping`
    /// and the direct-join header above were derived from - so the lookup entity is built from the
    /// same snapshot and cannot diverge from the header under a concurrent `ALTER`.
    result.storage_key_value = storage->tryGetLookupJoin(
        storage_key_names, table_node->getStorageSnapshot(), planner_context->getQueryContext());
    if (!result.storage_key_value)
        return {};

    return result;
}

static std::shared_ptr<DirectKeyValueJoin> tryDirectJoin(const std::shared_ptr<TableJoin> & table_join,
    const PreparedJoinStorage & right_table_expression,
    SharedHeader & right_table_expression_header)
{
    if (!table_join->isEnabledAlgorithm(JoinAlgorithm::DIRECT))
        return {};

    auto storage = table_join->getStorageKeyValue();
    if (!storage)
        return {};

    bool allowed_inner = isInner(table_join->kind()) && table_join->strictness() == JoinStrictness::All;
    bool allowed_left = isLeft(table_join->kind()) && (table_join->strictness() == JoinStrictness::Any ||
                                                          table_join->strictness() == JoinStrictness::All ||
                                                          table_join->strictness() == JoinStrictness::Semi ||
                                                          table_join->strictness() == JoinStrictness::Anti);
    if (!allowed_inner && !allowed_left)
        return {};

    /// `DirectKeyValueJoin` looks rows up by the equality key only and never evaluates a mixed
    /// (cross-side non-equi) `ON` condition, so accepting one here would silently drop it.
    if (table_join->getMixedJoinExpression())
        return {};

    const auto & clauses = table_join->getClauses();
    bool only_lookup_keys = clauses.size() == 1 &&
        !clauses[0].key_names_left.empty() &&
        clauses[0].key_names_left.size() == clauses[0].key_names_right.size() &&
        !clauses[0].on_filter_condition_left &&
        !clauses[0].on_filter_condition_right &&
        clauses[0].analyzer_left_filter_condition_column_name.empty() &&
        clauses[0].analyzer_right_filter_condition_column_name.empty();

    if (!only_lookup_keys)
        return {};

    Names storage_key_names;
    storage_key_names.reserve(clauses[0].key_names_right.size());
    for (const auto & key_name : clauses[0].key_names_right)
    {
        auto table_column_name_it = right_table_expression.column_mapping.find(key_name);
        if (table_column_name_it == right_table_expression.column_mapping.end())
            return {};

        storage_key_names.push_back(table_column_name_it->second);
    }

    if (storage->getPrimaryKey() != storage_key_names)
        return {};

    /// Verify each right join key type matches the corresponding storage primary key type.
    ///
    /// `tryDirectJoin` chooses `DirectKeyValueJoin` based on the right key NAME matching the
    /// storage's primary key name. The legacy `JOIN ... USING` planner path
    /// (`buildQueryPlanForJoinNodeLegacy`) inserts a "Cast JOIN USING columns" plan step
    /// that casts the right side to the join's common supertype while preserving the column
    /// name. The name match then succeeds even though the type changed, and we would pass a
    /// supertype-cast key to `IKeyValueEntity::getByKeys`, which checks the type against
    /// the storage's primary key and throws `LOGICAL_ERROR` "Primary key type mismatch" on
    /// mismatch. Decline `DirectKeyValueJoin` here so `chooseJoinAlgorithm` falls back to
    /// `HashJoin`, which handles the type conversion correctly.
    ///
    /// We strip `Nullable` and `LowCardinality` wrappers on both sides to match the
    /// equivalence semantics used by `getByKeys` itself (e.g. `StorageEmbeddedRocksDB::getByKeys`).
    const auto storage_sample_block = storage->getSampleBlock({});
    for (size_t i = 0; i < clauses[0].key_names_right.size(); ++i)
    {
        const String & key_name = clauses[0].key_names_right[i];
        const String & storage_column_name = storage_key_names[i];

        if (!right_table_expression_header->has(key_name))
            return {};
        if (!storage_sample_block.has(storage_column_name))
            return {};

        auto right_key_type = removeNullable(recursiveRemoveLowCardinality(
            right_table_expression_header->getByName(key_name).type));
        auto storage_primary_key_type = removeNullable(recursiveRemoveLowCardinality(
            storage_sample_block.getByName(storage_column_name).type));

        if (!right_key_type->equals(*storage_primary_key_type))
            return {};
    }

    /** For right table expression during execution columns have unique name.
      * Direct key value join implementation during storage querying must use storage column names.
      *
      * Example:
      * CREATE DICTIONARY test_dictionary (id UInt64, value String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'test_dictionary_table')) LIFETIME(0);
      * SELECT t1.id FROM test_table AS t1 INNER JOIN test_dictionary AS t2 ON t1.id = t2.id;
      *
      * Unique execution name for `id` column from right table expression `test_dictionary AS t2` for example can be `t2.id_0`.
      * Storage column name is `id`.
      *
      * Here we create header for right table expression with original storage column names.
      */
    Block right_table_expression_header_with_storage_column_names;

    Block right_table_expression_header_ = *right_table_expression_header;

    for (const auto & right_table_expression_column : right_table_expression_header_)
    {
        auto column_mapping_it = right_table_expression.column_mapping.find(right_table_expression_column.name);
        if (column_mapping_it == right_table_expression.column_mapping.end())
            return {};

        /// `getByKeys` cannot return a column absent from the storage sample block, and its result is
        /// re-indexed against this header by position, so that column's slot would get another's data.
        if (!storage_sample_block.has(column_mapping_it->second))
            return {};

        auto right_table_expression_column_with_storage_column_name = right_table_expression_column;
        right_table_expression_column_with_storage_column_name.name = column_mapping_it->second;
        right_table_expression_header_with_storage_column_names.insert(right_table_expression_column_with_storage_column_name);
    }

    return std::make_shared<DirectKeyValueJoin>(table_join, right_table_expression_header_, storage, right_table_expression_header_with_storage_column_names);
}

QueryTreeNodePtr getJoinExpressionFromNode(const JoinNode & join_node)
{
    /** It is possible to have constant value in JOIN ON section, that we need to ignore during DAG construction.
      * If we do not ignore it, this function will be replaced by underlying constant.
      * For example ASOF JOIN does not support JOIN with constants, and we should process it like ordinary JOIN.
      *
      * Example: SELECT * FROM (SELECT 1 AS id, 1 AS value) AS t1 ASOF LEFT JOIN (SELECT 1 AS id, 1 AS value) AS t2
      * ON (t1.id = t2.id) AND 1 != 1 AND (t1.value >= t1.value);
      */
    const auto & join_expression = join_node.getJoinExpression();
    if (!join_expression)
        return nullptr;
    const auto * constant_join_expression = join_expression->as<ConstantNode>();
    if (constant_join_expression && constant_join_expression->hasSourceExpression())
        return constant_join_expression->getSourceExpression();
    return join_expression;
}

/// Whether a hash join on a single `String` key packs the keys, see `enable_packed_string_keys_in_hash_join`.
/// Exact keys are cheaper while their hash table fits in the L2 cache of this host, so each host decides for itself.
/// A packed key of more than 15 bytes is hashed for every probe row, which the table size does not account for. A runtime
/// filter leaves only the probe rows that hit, so without one the join also needs `min_rows_for_packed_string_keys_in_hash_join`
/// rows. The same holds for a key of unknown length: `right_key_avg_bytes` is `ColumnStats::avg_bytes` of the right key,
/// 0 if unknown. The rows are the optimizer's estimate, else this host's estimate of its read. With neither, the keys are
/// packed unless the sender of the plan estimated the right side small. A minimum of 0 packs every join.
static bool shouldPackStringJoinKeys(const JoinAlgorithmParams & params, Float64 right_key_avg_bytes)
{
    if (params.min_rows_for_packed_string_keys_in_hash_join == 0)
        return true;

    const auto rows = params.rhs_size_estimation ? params.rhs_size_estimation : params.local_rhs_rows_estimation;
    if (!rows)
        return !params.sender_estimated_small_right_side;

    /// A cell holds the key, its saved hash and the row reference. The map is never full, so the real table is larger.
    constexpr size_t exact_key_cell_bytes = sizeof(HashJoin::JoinHashMapWithSavedHash<std::string_view, RowRefList>::cell_type);
    const bool key_length_known = right_key_avg_bytes > 0;
    const Float64 avg_key_length = std::max<Float64>(right_key_avg_bytes - sizeof(ColumnString::Offset), 0);
    const Float64 exact_table_bytes = static_cast<Float64>(*rows) * (exact_key_cell_bytes + avg_key_length);
    const bool keys_are_hashed
        = (!key_length_known || avg_key_length > UnhashedPackedStringRef::MAX_SMALL_LEN) && !params.runtime_filter_keeps_matching_rows;

    return exact_table_bytes > static_cast<Float64>(getL2CacheSize())
        && (!keys_are_hashed || *rows >= params.min_rows_for_packed_string_keys_in_hash_join);
}

static std::shared_ptr<IJoin> tryCreateJoin(
    JoinAlgorithm algorithm,
    std::shared_ptr<TableJoin> & table_join,
    const PreparedJoinStorage & right_table_expression,
    SharedHeader & left_table_expression_header,
    SharedHeader & right_table_expression_header,
    const JoinAlgorithmParams & params)
{
    const HashJoinStatsCollectingParams stats_collecting_params{
        .build = {
            params.hash_table_key_hash,
            params.collect_hash_table_stats_during_joins,
            params.max_entries_for_hash_table_stats,
            params.max_size_to_preallocate_for_joins},
        .match = {
            params.join_output_key_hash,
            params.collect_hash_table_stats_during_joins,
            params.max_entries_for_hash_table_stats,
            params.max_size_to_preallocate_for_joins}};

    /// Only enable hash table payload row-major transformation if the join produces more rows than row_store_ratio * build_size.
    /// Prefer the number of hash table matches observed on a previous run over the optimizer's output estimate.
    const double row_store_ratio = params.min_rows_ratio_for_hash_join_row_store;
    const auto hash_join_match_hint = getHashJoinMatchHint(stats_collecting_params.match);
    const std::optional<UInt64> row_store_output
        = hash_join_match_hint ? std::optional<UInt64>(hash_join_match_hint->matches) : params.result_rows_estimation;
    /// With both inputs sorted by a join key, the probe reads the build side in order, where columns are as cache friendly as
    /// rows: the row store would only add the cost of building it.
    const bool enable_row_store = params.enable_hash_join_row_store && !params.inputs_sorted_by_join_key
        && (row_store_ratio == 0.0
            || (params.rhs_size_estimation && row_store_output
                && static_cast<double>(*row_store_output) >= static_cast<double>(*params.rhs_size_estimation) * row_store_ratio));
    if (enable_row_store)
        table_join->setRowStoreCandidateColumns(
            computeRowStoreCandidateColumns(
                *table_join, *right_table_expression_header, params.rhs_size_estimation.value_or(0),
                params.min_string_column_bytes_for_hash_join_row_store));

    if (!shouldPackStringJoinKeys(params, table_join->getRightHashKeyAvgBytes()))
        table_join->setPackedStringKeysInHashJoinEnabled(false);

    const bool parallel_layout
        = table_join->preferParallelHashLayout(params.hash_join_layout, params.rhs_size_estimation, params.parallel_hash_join_threshold);
    auto build_layout = parallel_layout ? HashJoinBuildLayout::twoLevel(params.max_threads) : HashJoinBuildLayout::oneBucket(1);

    /// `PARALLEL` tells the kinds that can have a parallel layout from the ones that always build one part.
    if (!parallel_layout && params.hash_join_layout == HashJoinLayout::AUTO && !params.keep_probe_width
        && table_join->preferParallelHashLayout(HashJoinLayout::PARALLEL, params.rhs_size_estimation, params.parallel_hash_join_threshold))
        build_layout = build_layout.withWideProbe();

    if (table_join->kind() == JoinKind::Paste)
        return std::make_shared<PasteJoin>(table_join, right_table_expression_header);
    /// Direct JOIN with special storages that support key value access. For example JOIN with Dictionary
    if (algorithm == JoinAlgorithm::DIRECT || algorithm == JoinAlgorithm::DEFAULT)
    {
        JoinPtr direct_join = tryDirectJoin(table_join, right_table_expression, right_table_expression_header);
        if (direct_join)
            return direct_join;
    }

    if (algorithm == JoinAlgorithm::PARTIAL_MERGE ||
        algorithm == JoinAlgorithm::PREFER_PARTIAL_MERGE)
    {
        if (MergeJoin::isSupported(table_join))
            return std::make_shared<MergeJoin>(table_join, right_table_expression_header);
    }

    if (algorithm == JoinAlgorithm::HASH ||
        /// partial_merge is preferred, but can't be used for specified kind of join, fallback to hash
        algorithm == JoinAlgorithm::PREFER_PARTIAL_MERGE ||
        algorithm == JoinAlgorithm::DEFAULT)
    {
        if (params.max_bytes_before_external_join > 0 && table_join->getTempDataOnDisk() && GraceHashJoin::isSupported(table_join))
        {
            return std::make_shared<SpillingHashJoin>(
                table_join,
                left_table_expression_header,
                right_table_expression_header,
                table_join->getTempDataOnDisk(),
                params.grace_hash_join_initial_buckets,
                params.grace_hash_join_max_buckets,
                build_layout,
                stats_collecting_params,
                params.join_any_take_last_row);
        }

        return HashJoin::create(
            table_join, right_table_expression_header, build_layout, params.join_any_take_last_row, stats_collecting_params);
    }

    /// `parallel_full_sorting_merge` uses the same `FullSortingMergeJoin`; the optimizer turns it into a
    /// hash-sharded set of independent per-shard merge joins (see `optimizeJoinByShards`).
    if (algorithm == JoinAlgorithm::FULL_SORTING_MERGE || algorithm == JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE)
    {
        if (FullSortingMergeJoin::isSupported(table_join))
            return std::make_shared<FullSortingMergeJoin>(
                table_join, right_table_expression_header, /*null_direction_=*/1,
                /*is_parallel_=*/algorithm == JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE);
    }

    if (algorithm == JoinAlgorithm::GRACE_HASH)
    {
        /// Without a spill threshold `grace_hash` cannot run, but `join_algorithm` is a preference list:
        /// leave it to the next algorithm. Listed alone, the constructor says what to set.
        if (!table_join->legacyJoinSizeLimitsTriggerSpilling() && params.max_bytes_before_external_join == 0
            && table_join->getEnabledJoinAlgorithms().size() > 1)
            return {};

        if (!table_join->getTempDataOnDisk())
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Grace hash join requires temporary storage. Set `tmp_path` or `tmp_policy` in server configuration");

        if (GraceHashJoin::isSupported(table_join))
        {
            /// Same spill threshold as `hash` uses, `grace_hash` just starts partitioned right away.
            /// Legacy mode gets 0, which is what standalone `grace_hash` was built with before the
            /// threshold applied to it, so the size limits stay its only spill trigger.
            return std::make_shared<GraceHashJoin>(
                params.grace_hash_join_initial_buckets,
                params.grace_hash_join_max_buckets,
                table_join,
                left_table_expression_header,
                right_table_expression_header,
                table_join->getTempDataOnDisk(),
                params.join_any_take_last_row,
                table_join->legacyJoinSizeLimitsTriggerSpilling() ? 0 : params.max_bytes_before_external_join,
                params.max_threads);
        }
    }

    if (algorithm == JoinAlgorithm::AUTO)
    {
        if (params.max_bytes_before_external_join > 0 && table_join->getTempDataOnDisk() && GraceHashJoin::isSupported(table_join))
        {
            return std::make_shared<SpillingHashJoin>(
                table_join,
                left_table_expression_header,
                right_table_expression_header,
                table_join->getTempDataOnDisk(),
                params.grace_hash_join_initial_buckets,
                params.grace_hash_join_max_buckets,
                build_layout,
                stats_collecting_params,
                params.join_any_take_last_row);
        }

        if (MergeJoin::isSupported(table_join))
            return std::make_shared<JoinSwitcher>(
                table_join, right_table_expression_header, params.join_any_take_last_row, stats_collecting_params);
        return HashJoin::create(
            table_join, right_table_expression_header, build_layout, params.join_any_take_last_row, stats_collecting_params);
    }

    return nullptr;
}

JoinAlgorithmParams::JoinAlgorithmParams(const Context & context)
{
    const auto & settings = context.getSettingsRef();

    join_any_take_last_row = settings[Setting::join_any_take_last_row];

    collect_hash_table_stats_during_joins = settings[Setting::collect_hash_table_stats_during_joins];
    max_entries_for_hash_table_stats = context.getServerSettings()[ServerSetting::max_entries_for_hash_table_stats];
    hash_table_key_hash = 0;
    join_output_key_hash = 0;
    parallel_hash_join_threshold = settings[Setting::parallel_hash_join_threshold];
    hash_join_layout = settings[Setting::hash_join_layout];
    enable_hash_join_row_store = settings[Setting::enable_hash_join_row_store];
    min_rows_ratio_for_hash_join_row_store = settings[Setting::min_rows_ratio_for_hash_join_row_store];
    min_rows_for_packed_string_keys_in_hash_join = settings[Setting::min_rows_for_packed_string_keys_in_hash_join];
    min_string_column_bytes_for_hash_join_row_store = settings[Setting::min_string_column_bytes_for_hash_join_row_store];

    grace_hash_join_initial_buckets = settings[Setting::grace_hash_join_initial_buckets];
    grace_hash_join_max_buckets = settings[Setting::grace_hash_join_max_buckets];

    max_size_to_preallocate_for_joins = settings[Setting::max_size_to_preallocate_for_joins];
    max_threads = settings[Setting::max_threads];

    max_bytes_before_external_join = JoinSettings::getMaxBytesBeforeExternalJoin(
        settings[Setting::max_bytes_before_external_join],
        settings[Setting::max_bytes_ratio_before_external_join]);

    initial_query_id = context.getInitialQueryId();
    lock_acquire_timeout = std::chrono::milliseconds(settings[Setting::lock_acquire_timeout].totalMilliseconds());
}

JoinAlgorithmParams::JoinAlgorithmParams(
    const JoinSettings & join_settings,
    UInt64 max_threads_,
    UInt64 hash_table_key_hash_,
    UInt64 join_output_key_hash_,
    UInt64 max_entries_for_hash_table_stats_,
    String initial_query_id_,
    std::chrono::milliseconds lock_acquire_timeout_)
{
    join_any_take_last_row = join_settings.join_any_take_last_row;

    collect_hash_table_stats_during_joins = join_settings.collect_hash_table_stats_during_joins;
    max_entries_for_hash_table_stats = max_entries_for_hash_table_stats_;
    hash_table_key_hash = hash_table_key_hash_;
    join_output_key_hash = join_output_key_hash_;
    parallel_hash_join_threshold = join_settings.parallel_hash_join_threshold;
    hash_join_layout = join_settings.hash_join_layout;
    enable_hash_join_row_store = join_settings.enable_hash_join_row_store;
    min_rows_ratio_for_hash_join_row_store = join_settings.min_rows_ratio_for_hash_join_row_store;
    min_rows_for_packed_string_keys_in_hash_join = join_settings.min_rows_for_packed_string_keys_in_hash_join;
    min_string_column_bytes_for_hash_join_row_store = join_settings.min_string_column_bytes_for_hash_join_row_store;

    grace_hash_join_initial_buckets = join_settings.grace_hash_join_initial_buckets;
    grace_hash_join_max_buckets = join_settings.grace_hash_join_max_buckets;

    max_size_to_preallocate_for_joins = join_settings.max_size_to_preallocate_for_joins;
    max_threads = max_threads_;

    max_bytes_before_external_join = join_settings.getEffectiveMaxBytesBeforeExternalJoin();

    initial_query_id = std::move(initial_query_id_);
    lock_acquire_timeout = lock_acquire_timeout_;
}

std::shared_ptr<IJoin> chooseJoinAlgorithm(
    std::shared_ptr<TableJoin> & table_join,
    const PreparedJoinStorage & right_table_expression,
    SharedHeader left_table_expression_header,
    SharedHeader right_table_expression_header,
    const JoinAlgorithmParams & params)
{
    if (table_join->getMixedJoinExpression()
        && !table_join->isEnabledAlgorithm(JoinAlgorithm::HASH)
        && !table_join->isEnabledAlgorithm(JoinAlgorithm::GRACE_HASH))
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "JOIN with mixed conditions supports only hash join or grace hash join");
    }

    /// JOIN with Join engine.
    if (auto storage = table_join->getStorageJoin())
    {
        Names required_column_names;
        NameSet required_column_names_set;

        for (const auto & result_column : *right_table_expression_header)
        {
            auto source_column_name_it = right_table_expression.column_mapping.find(result_column.name);
            if (source_column_name_it == right_table_expression.column_mapping.end())

                throw Exception(ErrorCodes::INCOMPATIBLE_TYPE_OF_JOIN,
                    "JOIN with 'Join' table engine should be performed by storage keys [{}], but column '{}' was found",
                    fmt::join(storage->getKeyNames(), ", "), result_column.name);

            table_join->setRename(source_column_name_it->second, result_column.name);
            if (required_column_names_set.insert(source_column_name_it->second).second)
                required_column_names.push_back(source_column_name_it->second);
        }

        return storage->getJoinLocked(table_join, params.initial_query_id, params.lock_acquire_timeout, required_column_names);
    }

    /** We have only one way to execute a CROSS JOIN and joins with constant predicate - with `ConstantJoin`.
      * Therefore, for a query with an explicit CROSS JOIN or constant predicate, it should not fail because
      * of the `join_algorithm` setting.
      */
    if (isCrossOrComma(table_join->kind()) || table_join->isJoinWithConstant())
        return std::make_shared<ConstantJoin>(table_join, right_table_expression_header, params.join_any_take_last_row);

    if (!table_join->oneDisjunct() && !table_join->isEnabledAlgorithm(JoinAlgorithm::HASH) && !table_join->isEnabledAlgorithm(JoinAlgorithm::AUTO))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only `hash` join supports multiple ORs for keys in JOIN ON section");

    for (auto algorithm : table_join->getEnabledJoinAlgorithms())
    {
        auto join = tryCreateJoin(
            algorithm,
            table_join,
            right_table_expression,
            left_table_expression_header,
            right_table_expression_header,
            params);
        if (join)
            return join;
    }

    /// Print the names the way they are spelled in the `join_algorithm` setting, so that they can be
    /// pasted straight back into it. `toString(JoinAlgorithm)` returns the uppercase enum spelling,
    /// which the setting parser rejects.
    std::vector<String> enabled_algorithm_names;
    enabled_algorithm_names.reserve(table_join->getEnabledJoinAlgorithms().size());
    for (auto algorithm : table_join->getEnabledJoinAlgorithms())
        enabled_algorithm_names.emplace_back(SettingFieldJoinAlgorithmTraits::toString(algorithm));

    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "None of the algorithms enabled by the 'join_algorithm' setting [{}] can execute this {} {} JOIN "
                    "with the given right table storage type",
                    fmt::join(enabled_algorithm_names, ", "),
                    toString(table_join->strictness()),
                    toString(table_join->kind()));
}

}
