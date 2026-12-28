#include <Analyzer/Passes/OrderByTupleEliminationPass.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/Passes/OptimizeKeyExpressionsUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Columns/IColumn.h>
#include <Functions/FunctionFactory.h>

namespace DB
{

namespace
{

class OrderByTupleEliminationVisitor : public InDepthQueryTreeVisitorWithContext<OrderByTupleEliminationVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<OrderByTupleEliminationVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        auto * query_node = node->as<QueryNode>();
        if (!query_node || !query_node->hasOrderBy())
            return;

        const auto group_by_keys = getGroupByKeys(*query_node);
        const bool has_with_fill = std::ranges::any_of(query_node->getOrderBy().getNodes(), [](const auto & sort_node)
            { return sort_node->template as<const SortNode &>().withFill(); });

        QueryTreeNodes result_nodes;

        for (auto & sort_node : query_node->getOrderBy().getNodes())
        {
            auto & sort_node_typed = sort_node->as<SortNode &>();
            auto * function_expression = sort_node_typed.getExpression()->as<FunctionNode>();
            /// Splitting a key would read its arguments, which do not exist after aggregation.
            /// A tuple key applies its collator only to the elements that support collation, a split key would apply it to each.
            if (sort_node_typed.withFill() || !function_expression || function_expression->getFunctionName() != "tuple"
                || isGroupByKeyAfterAggregation(sort_node_typed.getExpression(), group_by_keys)
                || (sort_node_typed.getCollator()
                    && !std::ranges::all_of(function_expression->getArguments().getNodes(), [](const QueryTreeNodePtr & argument)
                        { return argument->getResultType()->createColumn()->isCollationSupported(); })))
            {
                result_nodes.push_back(sort_node);
                continue;
            }

            auto sort_expressions = function_expression->getArguments().getNodes();

            /// A selected tuple has a value in the rows added by `WITH FILL` only while it is a sort key itself.
            if (has_with_fill && std::ranges::any_of(query_node->getProjection().getNodes(), [&](const auto & projection_node)
                    { return projection_node->isEqualLocal(*sort_node_typed.getExpression(), {.compare_aliases = false}); }))
                sort_expressions.push_back(sort_node_typed.getExpression()->clone());

            for (auto & sort_expression : sort_expressions)
            {
                auto result_sort_node = std::make_shared<SortNode>(sort_expression,
                    sort_node_typed.getSortDirection(),
                    sort_node_typed.getNullsSortDirection(),
                    sort_node_typed.getCollator());
                result_nodes.push_back(std::move(result_sort_node));
            }
        }

        query_node->getOrderBy().getNodes() = std::move(result_nodes);
    }
};

}

void OrderByTupleEliminationPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    OrderByTupleEliminationVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
