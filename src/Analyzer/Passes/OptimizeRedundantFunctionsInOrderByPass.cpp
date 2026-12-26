#include <Analyzer/Passes/OptimizeRedundantFunctionsInOrderByPass.h>

#include <Functions/IFunction.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/Utils.h>
#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <Core/SortDescription.h>

#include <ranges>

namespace DB
{
namespace Setting
{
    extern const SettingsBool optimize_redundant_functions_in_order_by;
}

namespace
{
class OptimizeRedundantFunctionsInOrderByVisitor : public InDepthQueryTreeVisitorWithContext<OptimizeRedundantFunctionsInOrderByVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<OptimizeRedundantFunctionsInOrderByVisitor>;
    using Base::Base;

    static bool needChildVisit(QueryTreeNodePtr & node, QueryTreeNodePtr & /*parent*/)
    {
        if (node->as<FunctionNode>())
            return false;
        return true;
    }

    void enterImpl(QueryTreeNodePtr &node)
    {
        auto *query_node = node->as<QueryNode>();
        if (!query_node || !query_node->hasOrderBy())
            return;

        QueryTreeNodes result_nodes;
        std::ranges::for_each(query_node->getOrderBy().getNodes(),
            [group_by_keys = getGroupByKeys(*query_node), &result_nodes]<typename Node>(this const auto& self, Node sort_node) -> void
        {
            auto & sort_node_typed = sort_node->template as<SortNode &>();
            auto *function_expression = sort_node_typed.getExpression()->template as<FunctionNode>();
            /// Splitting a key would read its arguments, which do not exist after aggregation.
            /// A tuple key applies its collator only to the elements that support collation, a split key would apply it to each.
            if (sort_node_typed.withFill() || !function_expression || function_expression->getFunctionName() != "tuple"
                || isGroupByKeyAfterAggregation(sort_node_typed.getExpression(), group_by_keys)
                || (sort_node_typed.getCollator()
                    && !std::ranges::all_of(function_expression->getArguments().getNodes(), [](const QueryTreeNodePtr & argument)
                        { return argument->getResultType()->createColumn()->isCollationSupported(); })))
                result_nodes.push_back(std::move(sort_node));
            else
                for (auto & argument_node: function_expression->getArguments().getNodes())
                    self(std::make_shared<SortNode>(argument_node,
                                                    sort_node_typed.getSortDirection(),
                                                    sort_node_typed.getNullsSortDirection(),
                                                    sort_node_typed.getCollator()));
        });
        query_node->getOrderBy().getNodes() = result_nodes;
        if (getSettings()[Setting::optimize_redundant_functions_in_order_by])
            optimize_redundant_functions(query_node);
    }

private:
    /// All the previous column keys.
    QueryTreeNodePtrWithLocalHashSet existing_keys;
    /// The previous column keys that compare by value. Only they make a function of them redundant.
    QueryTreeNodePtrWithLocalHashSet exact_keys;

    void optimize_redundant_functions(QueryNode * query)
    {
        /// A function of a key can be another key, which has a default value in subtotals.
        const bool keep_functions = query->isGroupByWithRollup() || query->isGroupByWithCube() || query->isGroupByWithGroupingSets();

        auto & order_by = query->getOrderBy();
        for (const auto & elem : order_by.getNodes())
            if (elem->as<SortNode>()->withFill())
                return;

        QueryTreeNodes new_order_by_nodes;
        new_order_by_nodes.reserve(order_by.getNodes().size());

        for (auto & elem : order_by.getNodes())
        {
            auto & sort_node = elem->as<SortNode &>();
            switch (auto & order_by_expr = sort_node.getExpression(); order_by_expr->getNodeType())
            {
                case QueryTreeNodeType::FUNCTION:
                {
                    /// Not a function of the previous column keys: the key is needed, and it is not changed.
                    if (!isRedundantExpression(order_by_expr, existing_keys))
                        break;
                    if (!keep_functions && isRedundantExpression(order_by_expr, exact_keys))
                        continue;
                    /// The key is a function of the previous column keys, but some of them do not compare by value, or
                    /// the query has subtotals. A positional argument is a deep copy of the projection expression. It keeps
                    /// the aliases that the projection loses, so a remote server can find different definitions of them.
                    removeAliasesRecursive(order_by_expr);
                    break;
                }
                case QueryTreeNodeType::COLUMN:
                {
                    existing_keys.insert(order_by_expr);
                    /// Different values can compare equal: with a collation, or `-0.0` and `0.0` and the `NaN`
                    /// payloads. Functions of them can tell them apart, so such a key does not make them redundant.
                    if (!sort_node.getCollator() && !comparisonCanMergeDistinctValues(*order_by_expr->getResultType()))
                        exact_keys.insert(order_by_expr);
                    break;
                }
                default:
                    break;
            }

            new_order_by_nodes.push_back(elem);
        }
        existing_keys.clear();
        exact_keys.clear();

        if (new_order_by_nodes.size() < order_by.getNodes().size())
            order_by.getNodes() = new_order_by_nodes;
    }

    static bool isRedundantExpression(QueryTreeNodePtr function, const QueryTreeNodePtrWithLocalHashSet & keys)
    {
        QueryTreeNodes nodes_to_process{ function };
        while (!nodes_to_process.empty())
        {
            auto node = nodes_to_process.back();
            nodes_to_process.pop_back();

            // TODO: handle constants here
            switch (node->getNodeType())
            {
                case QueryTreeNodeType::FUNCTION:
                {
                    auto * function_node = node->as<FunctionNode>();
                    const auto & function_arguments = function_node->getArguments().getNodes();
                    if (function_arguments.empty())
                        return false;
                    const auto & function_base = function_node->getFunction();
                    if (!function_base || !function_base->isDeterministicInScopeOfQuery() || function_base->isStateful())
                        return false;

                    // Process arguments in order
                    for (auto it = function_arguments.rbegin(); it != function_arguments.rend(); ++it)
                        nodes_to_process.push_back(*it);
                    break;
                }
                case QueryTreeNodeType::COLUMN:
                {
                    if (!keys.contains(node))
                        return false;
                    break;
                }
                default:
                    return false;
            }
        }
        return true;
    }
};

}

void OptimizeRedundantFunctionsInOrderByPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    OptimizeRedundantFunctionsInOrderByVisitor(std::move(context)).visit(query_tree_node);
}

}
