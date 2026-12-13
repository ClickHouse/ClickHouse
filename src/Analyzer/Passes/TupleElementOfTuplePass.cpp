#include <Analyzer/Passes/TupleElementOfTuplePass.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>

#include <Common/VectorWithMemoryTracking.h>

#include <Core/Settings.h>

#include <DataTypes/IDataType.h>

#include <Functions/IFunction.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_tuple_element_of_tuple;
}

namespace
{

/// Whether the expression is calculated only for its value, so that it can be left out when the value is not needed.
/// It is if it is made of columns, constants and deterministic functions without a state. Aggregate and window functions
/// and `arrayJoin` decide the number of rows, and a function that is not suitable for constant folding
/// can do something else: `throwIf`, `sleep`.
bool isCalculatedOnlyForValue(const QueryTreeNodePtr & expression)
{
    VectorWithMemoryTracking<const IQueryTreeNode *> nodes{expression.get()};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();

        switch (node->getNodeType())
        {
            case QueryTreeNodeType::CONSTANT:
                /// Whatever it was calculated from.
                continue;
            case QueryTreeNodeType::COLUMN:
            case QueryTreeNodeType::LIST:
            case QueryTreeNodeType::LAMBDA:
            case QueryTreeNodeType::LAMBDA_ARGS:
                break;
            case QueryTreeNodeType::FUNCTION:
            {
                const auto function = node->as<FunctionNode>()->getFunction();
                if (!function || function->isStateful() || !function->isDeterministicInScopeOfQuery() || !function->isSuitableForConstantFolding())
                    return false;
                break;
            }
            default:
                return false;
        }

        for (const auto & child : node->getChildren())
            if (child)
                nodes.push_back(child.get());
    }

    return true;
}

class TupleElementOfTupleVisitor : public InDepthQueryTreeVisitorWithContext<TupleElementOfTupleVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<TupleElementOfTupleVisitor>;
    static constexpr bool collects_group_by_key_readers = true;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        /// ROLLUP, CUBE and GROUPING SETS take their grouping sets from the distinct keys, so a key must not become equal
        /// to another one. And with `group_by_use_nulls` a key is Nullable after the aggregation, unlike the element.
        if (const auto * query_node = node->as<QueryNode>())
            keeps_expressions_of_query.push_back(
                query_node->isGroupByWithRollup() || query_node->isGroupByWithCube() || query_node->isGroupByWithGroupingSets());
    }

    /// After the arguments, so that nested functions are replaced in one visit.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            keeps_expressions_of_query.pop_back();
            return;
        }

        if (!getSettings()[Setting::optimize_tuple_element_of_tuple])
            return;

        if (!keeps_expressions_of_query.empty() && keeps_expressions_of_query.back())
            return;

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isOrdinaryCall() || function_node->getFunctionName() != "tupleElement")
            return;

        const auto & arguments = function_node->getArguments().getNodes();
        if (arguments.size() != 2)
            return;

        const auto * tuple_function_node = arguments[0]->as<FunctionNode>();
        if (!tuple_function_node || !tuple_function_node->isOrdinaryCall() || tuple_function_node->getFunctionName() != "tuple")
            return;

        const auto * index_node = arguments[1]->as<ConstantNode>();
        if (!index_node || index_node->getValue().getType() != Field::Types::UInt64)
            return;

        const auto & elements = tuple_function_node->getArguments().getNodes();
        const auto index = index_node->getValue().safeGet<UInt64>();
        if (index == 0 || index > elements.size())
            return;

        const auto & element_node = elements[index - 1];
        if (!isSameType(*function_node->getResultType(), *element_node->getResultType()))
            return;

        for (size_t i = 0; i < elements.size(); ++i)
            if (i + 1 != index && !isCalculatedOnlyForValue(elements[i]))
                return;

        /// If the tuple is a GROUP BY key, its elements are not available after the aggregation.
        if (readsGroupByKey(node))
            return;

        node = element_node;
    }

private:
    /// Whether the expressions are left as they are, for each enclosing query; nested queries decide for themselves.
    VectorWithMemoryTracking<bool> keeps_expressions_of_query;
};

}

void TupleElementOfTuplePass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    TupleElementOfTupleVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
