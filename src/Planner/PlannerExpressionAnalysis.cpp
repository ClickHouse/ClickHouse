#include <Common/StringUtils.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Planner/PlannerExpressionAnalysis.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/FilterDescription.h>

#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>

#include <Interpreters/Context.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>

#include <WindowFunctions/WindowFunctionFactory.h>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/Utils.h>
#include <Analyzer/ValidationUtils.h>
#include <Analyzer/WindowNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/InterpolateNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/WindowFunctionsUtils.h>

#include <Planner/ActionsChain.h>
#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerAggregation.h>
#include <Planner/PlannerWindowFunctions.h>
#include <Planner/Streaming/PlannerStreamingAggregation.h>
#include <Planner/Utils.h>

#include <Core/Settings.h>
#include <Core/Streaming/StreamColumns.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <stack>

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool group_by_use_nulls;
    extern const SettingsBool group_by_use_nulls_with_totals;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsUInt64 automatic_parallel_replicas_mode;
    extern const SettingsBool make_distributed_plan;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int UNEXPECTED_EXPRESSION;
}

namespace
{

/// The columns a step's correlated subqueries correlate on. They are read from the step's input, by the
/// join the subquery is planned into, so the child step has to keep them even though no expression of
/// this step reads them.
NameSet correlatedColumnsOfSubtrees(const CorrelatedSubtrees & correlated_subtrees)
{
    NameSet result;
    for (const auto & correlated_subquery : correlated_subtrees.subqueries)
        result.insert(
            correlated_subquery.correlated_column_identifiers.begin(), correlated_subquery.correlated_column_identifiers.end());
    return result;
}

/** Construct filter analysis result for filter expression node
  * Actions before filter are added into into actions chain.
  * It is client responsibility to update filter analysis result if filter column must be removed after chain is finalized.
  */
std::optional<FilterAnalysisResult> analyzeFilter(
    const QueryTreeNodePtr & filter_expression_node,
    const ColumnsWithTypeAndName & input_columns,
    const PlannerContextPtr & planner_context,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set,
    ActionsChain & actions_chain)
{
    FilterAnalysisResult result;

    auto [filter_expression_dag, correlated_subtrees] = buildActionsDAGFromExpressionNode(filter_expression_node, input_columns, planner_context, correlated_columns_set);

    result.filter_actions = std::make_shared<ActionsAndProjectInputsFlag>();
    result.filter_actions->dag = std::move(filter_expression_dag);
    result.correlated_subtrees = std::move(correlated_subtrees);

    const auto * output = result.filter_actions->dag.getOutputs().at(0);
    /// `arrayJoin` changes the number of rows, so the step is needed even if the filter is always true.
    if (output->column && ConstantFilterDescription(*output->column).always_true && !result.filter_actions->dag.hasArrayJoin())
        return {};

    result.filter_column_name = output->result_name;
    actions_chain.addStep(std::make_unique<ActionsChainStep>(
        result.filter_actions,
        true /*use_actions_nodes_as_output_columns*/,
        ColumnsWithTypeAndName{},
        correlatedColumnsOfSubtrees(result.correlated_subtrees)));

    return result;
}

bool canRemoveConstantFromGroupByKey(const ConstantNode & root)
{
    const auto & source_expression = root.getSourceExpression();
    if (!source_expression)
        return true;

    std::stack<const IQueryTreeNode *> nodes;
    nodes.push(source_expression.get());

    /// Constants share their source expressions, so the number of paths can be exponential in the number of nodes.
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited_nodes;
    while (!nodes.empty())
    {
        const auto * node = nodes.top();
        nodes.pop();

        if (!visited_nodes.insert(node).second)
            continue;

        if (node->getNodeType() == QueryTreeNodeType::QUERY)
            /// Allow removing constants from scalar subqueries. We send them to all the shards.
            continue;

        const auto * constant_node = node->as<ConstantNode>();
        const auto * function_node = node->as<FunctionNode>();
        if (constant_node)
        {
            /// Not recursive: a chain of folded constants can be deep.
            if (const auto & constant_source_expression = constant_node->getSourceExpression())
                nodes.push(constant_source_expression.get());
        }
        else if (function_node)
        {
            if (!function_node->isOrdinaryCall())
            {
                /// Non-ordinary functions (window, aggregate, lambda) cannot be server constants,
                /// so it is safe to remove them from GROUP BY. We cannot call getFunctionOrThrow()
                /// on them (it would throw), but we also don't need to — they won't produce
                /// server-specific values. Skip examining their children.
                continue;
            }

            /// Do not allow removing constants like `hostName()`
            if (function_node->getFunctionOrThrow()->isServerConstant())
                return false;

            for (const auto & child : function_node->getArguments())
                nodes.push(child.get());
        }
    }

    return true;
}

/// A function of constants only. After aggregation such a key is computed again from the expression.
bool isFunctionOfConstants(const QueryTreeNodePtr & key)
{
    if (!key->as<FunctionNode>())
        return false;

    std::stack<const IQueryTreeNode *> nodes;
    nodes.push(key.get());
    while (!nodes.empty())
    {
        const auto * node = nodes.top();
        nodes.pop();

        if (node->as<ConstantNode>())
            continue;

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isOrdinaryCall() || function_node->getFunctionName() == "arrayJoin"
            || !function_node->getFunctionOrThrow()->isDeterministicInScopeOfQuery())
            return false;

        for (const auto & child : function_node->getArguments())
            nodes.push(child.get());
        for (const auto & child : function_node->getParameters())
            nodes.push(child.get());
    }

    return true;
}

/// A key that is a constant expression the analyzer has not folded, which it does not do for a value of 1 MiB or more.
bool isUnfoldedConstantKey(const QueryTreeNodePtr & key, const ActionsDAG::NodeRawConstPtrs & dag_nodes)
{
    if (dag_nodes.size() != 1)
        return false;

    const auto * column_const = dag_nodes[0]->column ? typeid_cast<const ColumnConst *>(dag_nodes[0]->column.get()) : nullptr;
    if (!column_const || column_const->getDataColumn().isDummy())
        return false;

    return isFunctionOfConstants(key);
}

/** Construct aggregation analysis result if query tree has GROUP BY or aggregates.
  * Actions before aggregation are added into actions chain, if result is not null optional.
  */
std::optional<AggregationAnalysisResult> analyzeAggregation(
    const QueryTreeNodePtr & query_tree,
    const ColumnsWithTypeAndName & input_columns,
    const PlannerContextPtr & planner_context,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set,
    ActionsChain & actions_chain)
{
    auto & query_node = query_tree->as<QueryNode &>();

    auto aggregate_function_nodes = collectAggregateFunctionNodes(query_tree);
    validateAggregateAndWindowFunctionArguments(aggregate_function_nodes);
    auto aggregates_descriptions = extractAggregateDescriptions(aggregate_function_nodes, *planner_context);

    ColumnsWithTypeAndName available_columns_after_aggregation;
    available_columns_after_aggregation.reserve(aggregates_descriptions.size());
    for (auto & aggregate_description : aggregates_descriptions)
        available_columns_after_aggregation.emplace_back(nullptr, aggregate_description.function->getResultType(), aggregate_description.column_name);

    Names aggregation_keys;

    ActionsAndProjectInputsFlagPtr before_aggregation_actions = std::make_shared<ActionsAndProjectInputsFlag>();
    /// Here it is OK to materialize const columns: if column is used in GROUP BY, it may be expected to become non-const
    /// See https://github.com/ClickHouse/ClickHouse/issues/70655 for example
    before_aggregation_actions->dag = ActionsDAG(input_columns, false);
    before_aggregation_actions->dag.getOutputs().clear();

    std::unordered_set<std::string_view> before_aggregation_actions_output_node_names;

    GroupingSetsParamsList grouping_sets_parameters_list;
    bool group_by_with_constant_keys = false;
    /// Resolved cluster key names, populated below for the plain `GROUP BY` branch.
    /// `WITH CLUSTER` is not supported in `GROUPING SETS` / `ROLLUP` / `CUBE`.
    std::vector<std::string> cluster_key_names_resolved;
    /// Result names of the ordinary (exact-match) keys of a `WITH CLUSTER` query, used to reject
    /// a cluster key expression that also appears as an ordinary key.
    std::unordered_set<std::string> ordinary_key_names_with_cluster;

    PlannerActionsVisitor actions_visitor(planner_context, correlated_columns_set);

    /// Add expressions from GROUP BY
    /// WITH TOTALS produces an extra summary row in which all GROUP BY keys are meaningless and
    /// must be reported as NULL when group_by_use_nulls is enabled, so the keys become Nullable too.
    bool group_by_use_nulls = planner_context->getQueryContext()->getSettingsRef()[Setting::group_by_use_nulls]
        && (query_node.isGroupByWithGroupingSets() || query_node.isGroupByWithRollup() || query_node.isGroupByWithCube()
            || (query_node.isGroupByWithTotals()
                && planner_context->getQueryContext()->getSettingsRef()[Setting::group_by_use_nulls_with_totals]));

    bool is_secondary_query = planner_context->getQueryContext()->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY;
    bool is_distributed_query = planner_context->getQueryContext()->isDistributed();
    bool check_constants_for_group_by_key = is_secondary_query || is_distributed_query;

    /// Removing a key changes the keys of this plan only, so it is done only when no other server runs a part of the aggregation.
    const auto & settings = planner_context->getQueryContext()->getSettingsRef();
    bool aggregation_is_local = !check_constants_for_group_by_key
        && planner_context->getQueryContext()->getClientInfo().distributed_depth == 0
        && !settings[Setting::allow_experimental_parallel_reading_from_replicas]
        && !settings[Setting::automatic_parallel_replicas_mode]
        && !settings[Setting::make_distributed_plan];

    if (query_node.hasGroupBy())
    {
        if (query_node.isGroupByWithGroupingSets())
        {
            for (auto & grouping_set_keys_list_node : query_node.getGroupBy().getNodes())
            {
                auto & grouping_set_keys_list_node_typed = grouping_set_keys_list_node->as<ListNode &>();
                grouping_sets_parameters_list.emplace_back();
                auto & grouping_sets_parameters = grouping_sets_parameters_list.back();

                /// An unfolded constant key is removed only when another key of the set stays: whether a set
                /// without keys returns a row for empty input is decided for the whole aggregation.
                bool another_key_stays = std::ranges::any_of(grouping_set_keys_list_node_typed.getNodes(),
                    [](const QueryTreeNodePtr & key) { return !key->as<ConstantNode>() && !isFunctionOfConstants(key); });

                for (auto & grouping_set_key_node : grouping_set_keys_list_node_typed.getNodes())
                {
                    const auto * constant_key = grouping_set_key_node->as<ConstantNode>();
                    group_by_with_constant_keys |= (constant_key != nullptr);

                    if (constant_key && !aggregates_descriptions.empty() && (!check_constants_for_group_by_key || canRemoveConstantFromGroupByKey(*constant_key)))
                        continue;

                    auto [expression_dag_nodes, correlated_subtrees] = actions_visitor.visit(before_aggregation_actions->dag, grouping_set_key_node);
                    correlated_subtrees.assertEmpty("in aggregation keys");

                    if (!constant_key && aggregation_is_local && isUnfoldedConstantKey(grouping_set_key_node, expression_dag_nodes))
                    {
                        group_by_with_constant_keys = true;
                        if (!group_by_use_nulls && !aggregates_descriptions.empty() && another_key_stays)
                            continue;
                    }

                    aggregation_keys.reserve(expression_dag_nodes.size());

                    for (auto & expression_dag_node : expression_dag_nodes)
                    {
                        grouping_sets_parameters.used_keys.push_back(expression_dag_node->result_name);
                        if (before_aggregation_actions_output_node_names.contains(expression_dag_node->result_name))
                            continue;

                        auto expression_type_after_aggregation = group_by_use_nulls ? makeNullableOrLowCardinalityNullableSafe(expression_dag_node->result_type) : expression_dag_node->result_type;
                        ColumnPtr column_after_aggregation = group_by_use_nulls && expression_dag_node->column != nullptr ? makeNullableOrLowCardinalityNullableSafe(expression_dag_node->column) : ColumnPtr(expression_dag_node->column);
                        available_columns_after_aggregation.emplace_back(std::move(column_after_aggregation), expression_type_after_aggregation, expression_dag_node->result_name);
                        aggregation_keys.push_back(expression_dag_node->result_name);
                        before_aggregation_actions->dag.getOutputs().push_back(expression_dag_node);
                        before_aggregation_actions_output_node_names.insert(expression_dag_node->result_name);
                    }
                }
            }

            for (auto & grouping_sets_parameter : grouping_sets_parameters_list)
            {
                NameSet grouping_sets_used_keys;
                Names grouping_sets_keys;

                for (auto & key : grouping_sets_parameter.used_keys)
                {
                    auto [_, inserted] = grouping_sets_used_keys.insert(key);
                    if (inserted)
                        grouping_sets_keys.push_back(key);
                }

                for (auto & key : aggregation_keys)
                {
                    if (grouping_sets_used_keys.contains(key))
                        continue;

                    grouping_sets_parameter.missing_keys.push_back(key);
                }

                grouping_sets_parameter.used_keys = std::move(grouping_sets_keys);
            }
        }
        else
        {
            /// Resolve cluster key names by following the visit, not by indexing
            /// `aggregation_keys` post-hoc — constant elimination below would shift
            /// the analyzer-side `cluster_idx`.
            const int cluster_idx_orig = query_node.hasGroupByWithCluster()
                ? query_node.getGroupByClusterKeyIndex() : -1;
            const size_t cluster_dims = query_node.getGroupByClusterDimensions();
            int orig_pos = 0;

            /// ROLLUP and CUBE derive their grouping sets from the number of aggregation keys, and
            /// `GROUPING` is resolved against the full key list, so dropping a constant key here would
            /// lose grouping levels: `GROUP BY CUBE(1, number)` would produce the sets of a single key.
            bool keep_constant_keys = query_node.isGroupByWithRollup() || query_node.isGroupByWithCube();
            /// Without aggregate functions such a key is removed only when another key stays, so that rows are still grouped.
            bool remove_unfolded_constant_keys = !keep_constant_keys
                && (!aggregates_descriptions.empty()
                    || std::ranges::any_of(query_node.getGroupBy().getNodes(), [](const auto & key) { return !isFunctionOfConstants(key); }));

            for (auto & group_by_key_node : query_node.getGroupBy().getNodes())
            {
                const bool is_cluster_key_position =
                    cluster_idx_orig >= 0
                    && orig_pos >= cluster_idx_orig
                    && orig_pos < cluster_idx_orig + static_cast<int>(cluster_dims);

                const auto * constant_key = group_by_key_node->as<ConstantNode>();
                group_by_with_constant_keys |= (constant_key != nullptr);

                if (constant_key && !keep_constant_keys && !aggregates_descriptions.empty()
                    && (!check_constants_for_group_by_key || canRemoveConstantFromGroupByKey(*constant_key)))
                {
                    /// Keep constants that sit in the cluster key range (e.g. the `0`
                    /// in `GROUP BY (x, 0) WITH CLUSTER d`); otherwise the cluster
                    /// step would see a key tuple of the wrong arity.
                    if (!is_cluster_key_position)
                    {
                        ++orig_pos;
                        continue;
                    }
                }

                auto [expression_dag_nodes, correlated_subtrees] = actions_visitor.visit(before_aggregation_actions->dag, group_by_key_node);
                correlated_subtrees.assertEmpty("in aggregation keys");

                if (!constant_key && aggregation_is_local && isUnfoldedConstantKey(group_by_key_node, expression_dag_nodes))
                {
                    group_by_with_constant_keys = true;
                    if (remove_unfolded_constant_keys)
                        continue;
                }

                aggregation_keys.reserve(expression_dag_nodes.size());

                for (auto & expression_dag_node : expression_dag_nodes)
                {
                    if (before_aggregation_actions_output_node_names.contains(expression_dag_node->result_name))
                        continue;

                    auto expression_type_after_aggregation = group_by_use_nulls ? makeNullableOrLowCardinalityNullableSafe(expression_dag_node->result_type) : expression_dag_node->result_type;
                    ColumnPtr column_after_aggregation = group_by_use_nulls && expression_dag_node->column != nullptr ? makeNullableOrLowCardinalityNullableSafe(expression_dag_node->column) : ColumnPtr(expression_dag_node->column);

                    available_columns_after_aggregation.emplace_back(std::move(column_after_aggregation), expression_type_after_aggregation, expression_dag_node->result_name);
                    aggregation_keys.push_back(expression_dag_node->result_name);
                    before_aggregation_actions->dag.getOutputs().push_back(expression_dag_node);
                    before_aggregation_actions_output_node_names.insert(expression_dag_node->result_name);
                }

                /// `visit` may return several DAG nodes (input, intermediates, result);
                /// the last one is the top-level expression and the right cluster key.
                if (is_cluster_key_position && !expression_dag_nodes.empty())
                    cluster_key_names_resolved.push_back(expression_dag_nodes.back()->result_name);

                if (cluster_idx_orig >= 0 && !is_cluster_key_position)
                {
                    /// `ClusterMergingTransform` tests the ordinary keys for equality by their exact
                    /// serialized values, so keys of any type (including aggregate function states)
                    /// keep partitioning the clusters exactly as in ordinary aggregation.
                    for (const auto * expression_dag_node : expression_dag_nodes)
                        ordinary_key_names_with_cluster.insert(expression_dag_node->result_name);
                }

                ++orig_pos;
            }
        }
    }

    /// Add expressions from aggregate functions arguments

    for (auto & aggregate_function_node : aggregate_function_nodes)
    {
        auto & aggregate_function_node_typed = aggregate_function_node->as<FunctionNode &>();
        for (const auto & aggregate_function_node_argument : aggregate_function_node_typed.getArguments().getNodes())
        {
            auto [expression_dag_nodes, correlated_subtrees] = actions_visitor.visit(before_aggregation_actions->dag, aggregate_function_node_argument);
            correlated_subtrees.assertEmpty("in aggregate function argument");
            for (auto & expression_dag_node : expression_dag_nodes)
            {
                if (before_aggregation_actions_output_node_names.contains(expression_dag_node->result_name))
                    continue;

                before_aggregation_actions->dag.getOutputs().push_back(expression_dag_node);
                before_aggregation_actions_output_node_names.insert(expression_dag_node->result_name);
            }
        }
    }

    if (aggregation_keys.empty() && aggregates_descriptions.empty() && grouping_sets_parameters_list.empty())
        return {};

    /// Stream columns of the result rows are available after the aggregation; a key with such a name already is.
    if (const auto stream_columns_after_aggregation = getStreamColumnsAfterAggregation(query_node); !stream_columns_after_aggregation.empty())
    {
        before_aggregation_actions->dag.tryRestoreColumn(getStreamColumnName(StreamColumn::TimeAttribute));
        for (const auto & stream_column : stream_columns_after_aggregation)
            if (!std::ranges::contains(aggregation_keys, stream_column.name))
                available_columns_after_aggregation.push_back(stream_column);
    }

    /** For non ordinary GROUP BY we add virtual __grouping_set column
      * With set number, which is used as an additional key at the stage of merging aggregating data.
      */
    if (query_node.isGroupByWithRollup() || query_node.isGroupByWithCube() || query_node.isGroupByWithGroupingSets())
        available_columns_after_aggregation.emplace_back(nullptr, make_intrusive<DataTypeUInt64>(), "__grouping_set");

    /// Only aggregation keys and aggregates are available for next steps after GROUP BY step
    auto aggregate_step = std::make_unique<ActionsChainStep>(before_aggregation_actions,
        false /*use_actions_nodes_as_output_columns*/,
        available_columns_after_aggregation);
    actions_chain.addStep(std::move(aggregate_step));

    AggregationAnalysisResult aggregation_analysis_result;
    aggregation_analysis_result.before_aggregation_actions = before_aggregation_actions;
    aggregation_analysis_result.aggregation_keys = std::move(aggregation_keys);
    aggregation_analysis_result.aggregate_descriptions = std::move(aggregates_descriptions);
    aggregation_analysis_result.grouping_sets_parameters_list = std::move(grouping_sets_parameters_list);
    aggregation_analysis_result.group_by_with_constant_keys = group_by_with_constant_keys;

    if (query_node.hasGroupByWithCluster())
    {
        const size_t cluster_dims = query_node.getGroupByClusterDimensions();
        if (cluster_key_names_resolved.size() != cluster_dims)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Failed to resolve GROUP BY ... WITH CLUSTER key names: expected {}, got {}",
                cluster_dims, cluster_key_names_resolved.size());

        /// Identical key expressions share one column after aggregation, so a key that is both
        /// an exact-match key and a cluster key cannot keep both roles.
        for (const auto & cluster_key_name : cluster_key_names_resolved)
            if (ordinary_key_names_with_cluster.contains(cluster_key_name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The expression {} cannot be both an ordinary GROUP BY key and a part of the WITH CLUSTER key",
                    cluster_key_name);

        ClusterKeyInfo info;
        info.distance = query_node.getGroupByClusterDistance();
        info.dimensions = cluster_dims;
        info.key_names = std::move(cluster_key_names_resolved);
        aggregation_analysis_result.cluster_key_info = std::move(info);
    }

    return aggregation_analysis_result;
}

/** Construct window analysis result if query tree has window functions.
  * Actions before window functions are added into actions chain, if result is not null optional.
  */
std::optional<WindowAnalysisResult> analyzeWindow(
    const QueryTreeNodePtr & query_tree,
    const ColumnsWithTypeAndName & input_columns,
    const PlannerContextPtr & planner_context,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set,
    ActionsChain & actions_chain)
{
    auto window_function_nodes = collectWindowFunctionNodes(query_tree);
    if (window_function_nodes.empty())
        return {};

    validateAggregateAndWindowFunctionArguments(window_function_nodes);
    auto window_descriptions = extractWindowDescriptions(window_function_nodes, *planner_context);

    PlannerActionsVisitor actions_visitor(planner_context, correlated_columns_set);

    ActionsAndProjectInputsFlagPtr before_window_actions = std::make_shared<ActionsAndProjectInputsFlag>();
    before_window_actions->dag = ActionsDAG(input_columns);
    before_window_actions->dag.getOutputs().clear();

    std::unordered_set<std::string_view> before_window_actions_output_node_names;

    for (auto & window_function_node : window_function_nodes)
    {
        auto & window_function_node_typed = window_function_node->as<FunctionNode &>();
        auto & window_node = window_function_node_typed.getWindowNode()->as<WindowNode &>();

        auto [expression_dag_nodes, correlated_subtrees] = actions_visitor.visit(before_window_actions->dag, window_function_node_typed.getArgumentsNode());
        correlated_subtrees.assertEmpty("in window function arguments");

        for (auto & expression_dag_node : expression_dag_nodes)
        {
            if (before_window_actions_output_node_names.contains(expression_dag_node->result_name))
                continue;

            before_window_actions->dag.getOutputs().push_back(expression_dag_node);
            before_window_actions_output_node_names.insert(expression_dag_node->result_name);
        }

        std::tie(expression_dag_nodes, correlated_subtrees) = actions_visitor.visit(before_window_actions->dag, window_node.getPartitionByNode());
        correlated_subtrees.assertEmpty("in window definition");

        for (auto & expression_dag_node : expression_dag_nodes)
        {
            if (before_window_actions_output_node_names.contains(expression_dag_node->result_name))
                continue;

            before_window_actions->dag.getOutputs().push_back(expression_dag_node);
            before_window_actions_output_node_names.insert(expression_dag_node->result_name);
        }

        /** We add only sort column sort expression in before WINDOW actions DAG.
          * WITH fill expressions must be constant nodes.
          */
        auto & order_by_node_list = window_node.getOrderBy();
        for (auto & sort_node : order_by_node_list.getNodes())
        {
            auto & sort_node_typed = sort_node->as<SortNode &>();
            std::tie(expression_dag_nodes, correlated_subtrees) = actions_visitor.visit(before_window_actions->dag, sort_node_typed.getExpression());
            correlated_subtrees.assertEmpty("in window order definition");

            for (auto & expression_dag_node : expression_dag_nodes)
            {
                if (before_window_actions_output_node_names.contains(expression_dag_node->result_name))
                    continue;

                before_window_actions->dag.getOutputs().push_back(expression_dag_node);
                before_window_actions_output_node_names.insert(expression_dag_node->result_name);
            }
        }
    }

    /// A window function's aggregate is created during analysis and keeps the argument types known then,
    /// so an argument whose actual type differs when the window step runs needs the aggregate re-created
    /// with that type.
    for (auto & window_description : window_descriptions)
    {
        for (auto & window_function : window_description.window_functions)
        {
            bool types_changed = false;
            DataTypes actual_argument_types;
            actual_argument_types.reserve(window_function.argument_names.size());

            for (size_t i = 0; i < window_function.argument_names.size(); ++i)
            {
                const auto * dag_node = before_window_actions->dag.tryFindInOutputs(window_function.argument_names[i]);
                if (dag_node && !window_function.argument_types[i]->equals(*dag_node->result_type))
                {
                    actual_argument_types.push_back(dag_node->result_type);
                    types_changed = true;
                }
                else
                {
                    actual_argument_types.push_back(window_function.argument_types[i]);
                }
            }

            if (!types_changed)
                continue;

            if (window_function.general_function)
            {
                window_function.general_function = WindowFunctionFactory::instance().get(
                    window_function.getFunctionName(),
                    NullsAction::EMPTY,
                    actual_argument_types,
                    window_function.function_parameters);
            }
            else
            {
                AggregateFunctionProperties properties;
                window_function.aggregate_function = AggregateFunctionFactory::instance().get(
                    window_function.getFunctionName(),
                    NullsAction::EMPTY,
                    actual_argument_types,
                    window_function.function_parameters,
                    properties);
            }

            window_function.argument_types = std::move(actual_argument_types);
        }
    }

    ColumnsWithTypeAndName window_functions_additional_columns;

    for (auto & window_description : window_descriptions)
        for (auto & window_function : window_description.window_functions)
            window_functions_additional_columns.emplace_back(nullptr, window_function.getResultType(), window_function.column_name);

    auto before_window_step = std::make_unique<ActionsChainStep>(before_window_actions,
        true /*use_actions_nodes_as_output_columns*/,
        window_functions_additional_columns);
    actions_chain.addStep(std::move(before_window_step));

    WindowAnalysisResult result;
    result.before_window_actions = std::move(before_window_actions);
    result.window_descriptions = std::move(window_descriptions);

    return result;
}

/** Construct projection analysis result.
  * Projection actions are added into actions chain.
  * It is client responsibility to update projection analysis result with project names actions after chain is finalized.
  */
ProjectionAnalysisResult analyzeProjection(
    const QueryNode & query_node,
    const ColumnsWithTypeAndName & input_columns,
    const PlannerContextPtr & planner_context,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set,
    ActionsChain & actions_chain)
{
    auto [projection_actions_dag, correlated_subtrees] = buildActionsDAGFromExpressionNode(
        query_node.getProjectionNode(),
        input_columns,
        planner_context,
        correlated_columns_set);

    auto projection_actions = std::make_shared<ActionsAndProjectInputsFlag>();
    projection_actions->dag = std::move(projection_actions_dag);

    auto projection_columns = query_node.getProjectionColumns();
    size_t projection_columns_size = projection_columns.size();

    Names projection_column_names;
    NamesWithAliases projection_column_names_with_display_aliases;
    projection_column_names_with_display_aliases.reserve(projection_columns_size);

    auto & projection_actions_outputs = projection_actions->dag.getOutputs();
    size_t projection_outputs_size = projection_actions_outputs.size();

    if (projection_columns_size != projection_outputs_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "QueryTree projection nodes size mismatch. Expected {}. Actual {}",
            projection_columns_size,
            projection_outputs_size);

    for (size_t i = 0; i < projection_outputs_size; ++i)
    {
        auto & projection_column = projection_columns[i];
        const auto * projection_node = projection_actions_outputs[i];
        const auto & projection_node_name = projection_node->result_name;

        projection_column_names.push_back(projection_node_name);
        projection_column_names_with_display_aliases.push_back({projection_node_name, projection_column.name});
    }

    auto projection_actions_step = std::make_unique<ActionsChainStep>(
        projection_actions,
        true /*use_actions_nodes_as_output_columns*/,
        ColumnsWithTypeAndName{},
        correlatedColumnsOfSubtrees(correlated_subtrees));
    actions_chain.addStep(std::move(projection_actions_step));

    ProjectionAnalysisResult result;
    result.projection_actions = std::move(projection_actions);
    result.correlated_subtrees = std::move(correlated_subtrees);
    result.projection_column_names = std::move(projection_column_names);
    result.projection_column_names_with_display_aliases = std::move(projection_column_names_with_display_aliases);

    return result;
}

/** Construct sort analysis result.
  * Actions before sort are added into actions chain.
  */
SortAnalysisResult analyzeSort(
    const QueryNode & query_node,
    const ColumnsWithTypeAndName & input_columns,
    const PlannerContextPtr & planner_context,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set,
    ActionsChain & actions_chain)
{
    auto before_sort_actions = std::make_shared<ActionsAndProjectInputsFlag>();
    before_sort_actions->dag = ActionsDAG(input_columns);
    auto & before_sort_actions_outputs = before_sort_actions->dag.getOutputs();
    before_sort_actions_outputs.clear();

    PlannerActionsVisitor actions_visitor(planner_context, correlated_columns_set);
    bool has_with_fill = false;
    std::unordered_set<std::string_view> before_sort_actions_dag_output_node_names;

    /** We add only sort node sort expression in before ORDER BY actions DAG.
      * WITH fill expressions must be constant nodes.
      */
    const auto & order_by_node_list = query_node.getOrderBy();
    for (const auto & sort_node : order_by_node_list.getNodes())
    {
        auto & sort_node_typed = sort_node->as<SortNode &>();
        auto [expression_dag_nodes, correlated_subtrees] = actions_visitor.visit(before_sort_actions->dag, sort_node_typed.getExpression());
        correlated_subtrees.assertEmpty("in ORDER BY");
        has_with_fill |= sort_node_typed.withFill();

        for (auto & action_dag_node : expression_dag_nodes)
        {
            if (before_sort_actions_dag_output_node_names.contains(action_dag_node->result_name))
                continue;

            before_sort_actions_outputs.push_back(action_dag_node);
            before_sort_actions_dag_output_node_names.insert(action_dag_node->result_name);
        }
    }

    if (has_with_fill)
    {
        for (auto & output_node : before_sort_actions_outputs)
            output_node = &before_sort_actions->dag.materializeNode(*output_node);
    }

    auto actions_step_before_sort = std::make_unique<ActionsChainStep>(before_sort_actions);
    actions_chain.addStep(std::move(actions_step_before_sort));

    ActionsAndProjectInputsFlagPtr before_interpolate_actions;
    NameToNameMap interpolated_column_names;
    NameToNameMap interpolate_target_column_names;

    /// We add only INPUT columns necessary for INTERPOLATE expression in before ORDER BY actions DAG
    if (query_node.hasInterpolate())
    {
        auto & interpolate_list_node = query_node.getInterpolate()->as<ListNode &>();

        PlannerActionsVisitor interpolate_actions_visitor(planner_context, correlated_columns_set);

        /// getLastStepAvailableOutputColumns should have been correct.
        /// However, we materialize ORDER BY columns in case of WITH FILL, and it causes a name-collision.
        /// If we take getLastStepAvailableOutputColumns list, it may return non-materialized constants,
        /// so here we add materialized ORDER BY columns manually, and append everything else after.
        ActionsDAG before_interpolate_actions_dag(before_sort_actions->dag.getResultColumns());
        for (const auto & out : actions_chain.getLastStepAvailableOutputColumns())
        {
            if (before_sort_actions_dag_output_node_names.contains(out.name))
                continue;

            /** The `Set` placeholder of an `IN` and the `Function` column of a lambda are not values: no
              * `INTERPOLATE` expression can name them (their names are internal), and they cannot be
              * materialized. Keeping one as an output carries it past the filter that consumes it into every
              * step above, including ones that build rows out of the whole header: the `FINAL` merge of a
              * `WITH FILL INTERPOLATE` query then failed with `CORRUPTED_DATA` ("Cannot get value from Set"),
              * and the virtual row of an in-order read with `NOT_IMPLEMENTED` ("Cannot insert element into
              * Set", #111831).
              */
            const WhichDataType which_type(out.type);
            if (which_type.isSet() || which_type.isFunction())
                continue;

            before_interpolate_actions_dag.getOutputs().push_back(&before_interpolate_actions_dag.addInput(out));
        }

        for (auto & interpolate_node : interpolate_list_node.getNodes())
        {
            auto & interpolate_node_typed = interpolate_node->as<InterpolateNode &>();

            auto [nodes, correlated_subtrees] = interpolate_actions_visitor.visit(before_interpolate_actions_dag, interpolate_node_typed.getExpression());
            correlated_subtrees.assertEmpty("in expression to interpolate");
            if (nodes.size() != 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Interpolate expression must return single column");
            const auto * node = nodes.front();
            const auto & target_name = interpolate_node_typed.getExpressionName();
            interpolated_column_names.emplace(target_name, node->result_name);

            /// A target alias may be the name of another column, as in `count() AS c, n AS `count()``.
            String column_name = target_name;
            for (size_t i = 0; before_interpolate_actions_dag.tryFindInOutputs(column_name); ++i)
                column_name = fmt::format("__interpolate_{}_{}", i, target_name);

            interpolate_target_column_names.emplace(target_name, column_name);
            node = &before_interpolate_actions_dag.addAlias(*node, column_name);
            before_interpolate_actions_dag.getOutputs().push_back(node);
        }

        before_interpolate_actions = std::make_shared<ActionsAndProjectInputsFlag>();
        before_interpolate_actions->dag = std::move(before_interpolate_actions_dag);
    }

    /// before_interpolate_actions is intentionally not added to the chain here;
    /// buildExpressionAnalysisResult appends it after analyzeLimitBy so the chain order matches plan execution order.
    return SortAnalysisResult{
        std::move(before_sort_actions),
        has_with_fill,
        std::move(before_interpolate_actions),
        std::move(interpolated_column_names),
        std::move(interpolate_target_column_names)};
}

/** Construct limit by analysis result.
  * Actions before limit by are added into actions chain.
  */
LimitByAnalysisResult analyzeLimitBy(const QueryNode & query_node,
    const ColumnsWithTypeAndName & input_columns,
    const PlannerContextPtr & planner_context,
    const NameSet & required_output_nodes_names,
    const ColumnNodePtrWithLocalHashSet & correlated_columns_set,
    ActionsChain & actions_chain)
{
    auto [before_limit_by_actions_dag, correlated_subtrees] = buildActionsDAGFromExpressionNode(
        query_node.getLimitByNode(),
        input_columns,
        planner_context,
        correlated_columns_set);
    correlated_subtrees.assertEmpty("in LIMIT BY expression");

    auto before_limit_by_actions = std::make_shared<ActionsAndProjectInputsFlag>();
    before_limit_by_actions->dag = std::move(before_limit_by_actions_dag);

    NameSet limit_by_column_names_set;
    Names limit_by_column_names;
    limit_by_column_names.reserve(before_limit_by_actions->dag.getOutputs().size());
    for (auto & output_node : before_limit_by_actions->dag.getOutputs())
    {
        limit_by_column_names_set.insert(output_node->result_name);
        limit_by_column_names.push_back(output_node->result_name);
    }

    for (const auto & node : before_limit_by_actions->dag.getNodes())
    {
        if (required_output_nodes_names.contains(node.result_name) &&
            !limit_by_column_names_set.contains(node.result_name))
            before_limit_by_actions->dag.getOutputs().push_back(&node);
    }

    auto actions_step_before_limit_by = std::make_unique<ActionsChainStep>(before_limit_by_actions);
    actions_chain.addStep(std::move(actions_step_before_limit_by));

    return LimitByAnalysisResult{std::move(before_limit_by_actions), std::move(limit_by_column_names)};
}

/** Construct LIMIT AFTER/UNTIL analysis result.
  * The boundary expressions may reference columns that are not in the SELECT list. `LimitRangeStep` runs
  * before "Project names" in the plan but is not part of the actions chain, so no chain step requires those
  * columns and chain finalization would prune them. This adds an identity step over every current value column:
  * all of its inputs are its outputs, so the whole stream, boundary columns included, stays alive up to the
  * range step, which builds its conditions from the resulting header.
  * `IN` set and lambda `Function` placeholders are not values and are not kept: a boundary expression builds its own.
  */
LimitRangeAnalysisResult analyzeLimitRange(const QueryNode & query_node,
    const ColumnsWithTypeAndName & input_columns,
    ActionsChain & actions_chain)
{
    for (const auto & boundary_node : {query_node.getLimitAfter(), query_node.getLimitUntil()})
    {
        if (boundary_node && hasFunctionNode(boundary_node, "arrayJoin"))
            throw Exception(ErrorCodes::UNEXPECTED_EXPRESSION, "`arrayJoin` is not allowed in LIMIT AFTER/UNTIL expressions");
    }

    ColumnsWithTypeAndName value_columns;
    value_columns.reserve(input_columns.size());
    for (const auto & column : input_columns)
    {
        const WhichDataType which_type(column.type);
        if (!which_type.isSet() && !which_type.isFunction())
            value_columns.push_back(column);
    }

    auto before_limit_range_actions = std::make_shared<ActionsAndProjectInputsFlag>();
    before_limit_range_actions->dag = ActionsDAG(value_columns);
    actions_chain.addStep(std::make_unique<ActionsChainStep>(before_limit_range_actions));

    return LimitRangeAnalysisResult{std::move(before_limit_range_actions)};
}

}

PlannerExpressionsAnalysisResult buildExpressionAnalysisResult(const QueryTreeNodePtr & query_tree,
    const ColumnsWithTypeAndName & join_tree_input_columns,
    const PlannerContextPtr & planner_context,
    const PlannerQueryProcessingInfo & planner_query_processing_info,
    const NameSet & source_constants)
{
    auto & query_node = query_tree->as<QueryNode &>();

    ActionsChain actions_chain(ExpressionActionsSettings(planner_context->getQueryContext()));

    ColumnsWithTypeAndName current_output_columns = join_tree_input_columns;

    auto correlated_columns_set = query_node.getCorrelatedColumnsSet();

    std::optional<FilterAnalysisResult> where_analysis_result_optional;
    std::optional<size_t> where_action_step_index_optional;

    if (query_node.hasWhere())
    {
        where_analysis_result_optional = analyzeFilter(
            query_node.getWhere(),
            current_output_columns,
            planner_context,
            correlated_columns_set,
            actions_chain);
        if (where_analysis_result_optional)
        {
            where_action_step_index_optional = actions_chain.getLastStepIndex();
            current_output_columns = actions_chain.getLastStepAvailableOutputColumns();
        }
    }

    auto aggregation_analysis_result_optional = analyzeAggregation(
        query_tree,
        current_output_columns,
        planner_context,
        correlated_columns_set,
        actions_chain);
    if (aggregation_analysis_result_optional)
        current_output_columns = actions_chain.getLastStepAvailableOutputColumns();

    std::optional<FilterAnalysisResult> having_analysis_result_optional;
    std::optional<size_t> having_action_step_index_optional;

    if (query_node.hasHaving())
    {
        having_analysis_result_optional = analyzeFilter(
            query_node.getHaving(),
            current_output_columns,
            planner_context,
            correlated_columns_set,
            actions_chain);
        if (having_analysis_result_optional)
        {
            having_action_step_index_optional = actions_chain.getLastStepIndex();
            current_output_columns = actions_chain.getLastStepAvailableOutputColumns();
        }
    }

    auto window_analysis_result_optional = analyzeWindow(
        query_tree,
        current_output_columns,
        planner_context,
        correlated_columns_set,
        actions_chain);
    if (window_analysis_result_optional)
        current_output_columns = actions_chain.getLastStepAvailableOutputColumns();

    std::optional<FilterAnalysisResult> qualify_analysis_result_optional;
    std::optional<size_t> qualify_action_step_index_optional;

    if (query_node.hasQualify())
    {
        qualify_analysis_result_optional = analyzeFilter(
            query_node.getQualify(),
            current_output_columns,
            planner_context,
            correlated_columns_set,
            actions_chain);
        if (qualify_analysis_result_optional)
        {
            qualify_action_step_index_optional = actions_chain.getLastStepIndex();
            current_output_columns = actions_chain.getLastStepAvailableOutputColumns();
        }
    }

    auto projection_analysis_result = analyzeProjection(
        query_node,
        current_output_columns,
        planner_context,
        correlated_columns_set,
        actions_chain);
    current_output_columns = actions_chain.getLastStepAvailableOutputColumns();

    std::optional<SortAnalysisResult> sort_analysis_result_optional;
    if (query_node.hasOrderBy())
    {
        sort_analysis_result_optional = analyzeSort(
            query_node,
            current_output_columns,
            planner_context,
            correlated_columns_set,
            actions_chain);
        current_output_columns = actions_chain.getLastStepAvailableOutputColumns();
    }

    std::optional<LimitByAnalysisResult> limit_by_analysis_result_optional;

    if (query_node.hasLimitBy())
    {
        /** If we process only first stage of query and there is ORDER BY, we must preserve ORDER BY output columns
          * and put them into LIMIT BY output columns, to prevent removing of unused expressions during chain finalize.
          *
          * Example: SELECT 1 FROM remote('127.0.0.{2,3}', system.one) ORDER BY dummy LIMIT 1 BY 1;
          * In this example, LIMIT BY actions does not need `dummy` column, but we must preserve it, because
          * otherwise coordinator does not find it in block.
          *
          * Similarly, when ORDER BY has WITH FILL, we must preserve the ORDER BY columns because
          * the filling step added later requires them in the block header.
          *
          * Example: SELECT 1 ORDER BY toDateTime(0) WITH FILL LIMIT 1 BY 1;
          *
          * The same holds for LIMIT WITH TIES: the limit step added after LIMIT BY compares the
          * ORDER BY columns of the last row against its successors, so they have to reach it. A
          * constant ORDER BY key is otherwise dropped here, because the projection above can create
          * the constant on its own.
          *
          * Example: SELECT 1 FROM numbers(10) ORDER BY ALL LIMIT 1 BY number LIMIT 4 WITH TIES;
          */
        NameSet required_output_nodes_names;
        if (sort_analysis_result_optional.has_value()
            && (sort_analysis_result_optional->has_with_fill
                || query_node.isLimitWithTies()
                || (planner_query_processing_info.isFirstStage()
                    && planner_query_processing_info.getToStage() != QueryProcessingStage::Complete)))
        {
            const auto & before_order_by_actions = sort_analysis_result_optional->before_order_by_actions;
            for (const auto & output_node : before_order_by_actions->dag.getOutputs())
                required_output_nodes_names.insert(output_node->result_name);
        }

        limit_by_analysis_result_optional = analyzeLimitBy(
            query_node,
            current_output_columns,
            planner_context,
            required_output_nodes_names,
            correlated_columns_set,
            actions_chain);
        current_output_columns = actions_chain.getLastStepAvailableOutputColumns();
    }

    /** Add before_interpolate_actions to the chain AFTER the limit by step.
      * This matches the query plan execution order where Before INTERPOLATE runs after LIMIT BY.
      * Previously it was added before LIMIT BY in the chain (inside analyzeSort), which caused
      * the LIMIT BY DAG to expect interpolated column names (e.g. 's') that don't exist yet
      * in the block at that point in the plan.
      */
    if (sort_analysis_result_optional.has_value() && sort_analysis_result_optional->before_interpolate_actions)
    {
        auto & before_interpolate_actions = sort_analysis_result_optional->before_interpolate_actions;
        auto actions_step_before_interpolate = std::make_unique<ActionsChainStep>(before_interpolate_actions);
        actions_chain.addStep(std::move(actions_step_before_interpolate));
        current_output_columns = actions_chain.getLastStepAvailableOutputColumns();
    }

    /** LIMIT AFTER/UNTIL boundary columns may not be in the SELECT list. The LimitRangeStep runs before
      * "Project names" in the plan, so keep its referenced columns alive past the projection by adding a
      * dedicated step here. This must also run when producing a mergeable aggregation state on a shard:
      * the range step itself is applied later on the initiator, but the shard must still carry the boundary
      * columns in its output (the Projection would otherwise prune them, leaving the initiator unable to
      * evaluate the range over a non-selected column in a distributed query).
      */
    std::optional<LimitRangeAnalysisResult> limit_range_analysis_result_optional;
    if (query_node.hasLimitAfter() || query_node.hasLimitUntil())
    {
        limit_range_analysis_result_optional = analyzeLimitRange(query_node, current_output_columns, actions_chain);
        current_output_columns = actions_chain.getLastStepAvailableOutputColumns();
    }

    const auto * chain_available_output_columns = actions_chain.getLastStepAvailableOutputColumnsOrNull();
    auto project_names_input = chain_available_output_columns ? *chain_available_output_columns : current_output_columns;

    /** For distributed query `isToAggregationState`, we do not project names on shards/replicas.
      * However, constant columns from project_names_actions still can be required on the initiator.
      * For example, for query:
      *   SELECT hostName(), number from clusterAllReplicas(default, numbers_mt(3)) ORDER BY number;
      * executed to stage `WithMergeableStateAfterAggregationAndLimit` on replicas
      * we must send hostName() column to initiator.
      */
    if (planner_query_processing_info.isToAggregationState())
    {
        for (auto & column : project_names_input)
            column.column = nullptr;
    }

    bool has_with_fill = sort_analysis_result_optional.has_value() && sort_analysis_result_optional->has_with_fill;

    /** If there is WITH FILL we must use non constant projection columns.
      *
      * Example: SELECT 1 AS value ORDER BY value ASC WITH FILL FROM 0 TO 5 STEP 1;
      *
      * If there is DISTINCT we must preserve non constant projection output columns
      * in project names actions, to prevent removing of unused expressions during chain finalize.
      *
      * Example: SELECT DISTINCT id, 1 AS value FROM test_table ORDER BY id;
      */
    if (has_with_fill || query_node.isDistinct())
    {
        std::unordered_set<std::string_view> projection_column_names;

        if (query_node.isDistinct())
        {
            for (auto & [column_name, _] : projection_analysis_result.projection_column_names_with_display_aliases)
                projection_column_names.insert(column_name);
        }

        for (auto & column : project_names_input)
        {
            if (has_with_fill || projection_column_names.contains(column.name))
                column.column = nullptr;
        }
    }

    auto project_names_actions = std::make_shared<ActionsAndProjectInputsFlag>();
    project_names_actions->dag = ActionsDAG(project_names_input);

    /// Keep source-constant INPUTs (`source_constants`) so `project`/`removeUnusedActions` does not
    /// fold-and-drop them; they must keep flowing as required inputs to stay in the stream at
    /// distributed stage boundaries. Literals and re-creatable alias constants stay foldable.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> keep_inputs;
    if (!source_constants.empty())
        for (const auto * input : project_names_actions->dag.getInputs())
            if (input->column && source_constants.contains(input->result_name))
                keep_inputs.insert(input);

    if (query_node.hasInterpolate() && sort_analysis_result_optional)
    {
        auto project_names = projection_analysis_result.projection_column_names_with_display_aliases;
        const auto & interpolated_column_names = sort_analysis_result_optional->interpolated_column_names;
        /// A result column takes the interpolated values only if it is the column the target interpolates.
        /// The target is lower-cased with `enable_case_insensitive_syntax`, a result column of `*` keeps its real name.
        const bool ignore_case = query_node.getContext()->getSettingsRef()[Setting::enable_case_insensitive_syntax];
        for (auto & [name, alias] : project_names)
        {
            auto it = interpolated_column_names.find(ignore_case ? toLowerCopyASCII(alias) : alias);
            if (it != interpolated_column_names.end() && it->second == name)
                name = sort_analysis_result_optional->interpolate_target_column_names.at(it->first);
        }

        project_names_actions->dag.project(project_names, keep_inputs);
    }
    else
        project_names_actions->dag.project(projection_analysis_result.projection_column_names_with_display_aliases, keep_inputs);

    project_names_actions->project_input = true;
    actions_chain.addStep(std::make_unique<ActionsChainStep>(project_names_actions));

    actions_chain.finalize(source_constants);

    projection_analysis_result.project_names_actions = std::move(project_names_actions);

    PlannerExpressionsAnalysisResult expressions_analysis_result(std::move(projection_analysis_result));

    if (where_analysis_result_optional && where_action_step_index_optional)
    {
        auto & where_analysis_result = *where_analysis_result_optional;
        auto & where_actions_chain_node = actions_chain.at(*where_action_step_index_optional);
        where_analysis_result.remove_filter_column = !where_actions_chain_node->getChildRequiredOutputColumnsNames().contains(where_analysis_result.filter_column_name);
        expressions_analysis_result.addWhere(std::move(where_analysis_result));
    }

    if (aggregation_analysis_result_optional)
        expressions_analysis_result.addAggregation(std::move(*aggregation_analysis_result_optional));

    if (having_analysis_result_optional && having_action_step_index_optional)
    {
        auto & having_analysis_result = *having_analysis_result_optional;
        auto & having_actions_chain_node = actions_chain.at(*having_action_step_index_optional);
        having_analysis_result.remove_filter_column = !having_actions_chain_node->getChildRequiredOutputColumnsNames().contains(having_analysis_result.filter_column_name);
        expressions_analysis_result.addHaving(std::move(having_analysis_result));
    }

    if (window_analysis_result_optional)
        expressions_analysis_result.addWindow(std::move(*window_analysis_result_optional));

    if (qualify_analysis_result_optional && qualify_action_step_index_optional)
    {
        auto & qualify_analysis_result = *qualify_analysis_result_optional;
        auto & qualify_actions_chain_node = actions_chain.at(*qualify_action_step_index_optional);
        qualify_analysis_result.remove_filter_column = !qualify_actions_chain_node->getChildRequiredOutputColumnsNames().contains(qualify_analysis_result.filter_column_name);
        expressions_analysis_result.addQualify(std::move(qualify_analysis_result));
    }

    if (sort_analysis_result_optional)
        expressions_analysis_result.addSort(std::move(*sort_analysis_result_optional));

    if (limit_by_analysis_result_optional)
        expressions_analysis_result.addLimitBy(std::move(*limit_by_analysis_result_optional));

    if (limit_range_analysis_result_optional)
        expressions_analysis_result.addLimitRange(std::move(*limit_range_analysis_result_optional));

    return expressions_analysis_result;
}

}
