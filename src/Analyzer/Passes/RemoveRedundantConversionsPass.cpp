#include <Analyzer/Passes/RemoveRedundantConversionsPass.h>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>

#include <Common/VectorWithMemoryTracking.h>

#include <Core/Settings.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_redundant_conversions;
}

namespace
{

/// Whether the function returns its first argument as it is.
bool isRedundantConversion(const FunctionNode & function_node)
{
    if (!function_node.isOrdinaryCall())
        return false;

    const auto & arguments = function_node.getArguments().getNodes();
    const auto & function_name = function_node.getFunctionName();

    if (function_name == "toString")
    {
        if (arguments.size() != 1 || !isString(removeLowCardinalityAndNullable(arguments[0]->getResultType())))
            return false;
    }
    else if (function_name == "ifNull")
    {
        /// The other argument is not calculated at all then. Only a constant is dropped: an expression can throw,
        /// and without it the function could become a constant.
        if (arguments.size() != 2 || arguments[1]->getNodeType() != QueryTreeNodeType::CONSTANT
            || canContainNull(*arguments[0]->getResultType()))
            return false;
    }
    else
    {
        return false;
    }

    /// The type is not the same for a GROUP BY key that was made Nullable by `group_by_use_nulls`.
    return isSameType(*function_node.getResultType(), *arguments[0]->getResultType());
}

class RemoveRedundantConversionsVisitor : public InDepthQueryTreeVisitorWithContext<RemoveRedundantConversionsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<RemoveRedundantConversionsVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        /// ROLLUP, CUBE and GROUPING SETS take their grouping sets from the distinct keys, so a key must not become equal
        /// to another one. And with `group_by_use_nulls` a key is Nullable after the aggregation, unlike its argument.
        if (const auto * query_node = node->as<QueryNode>())
            keeps_expressions_of_query.push_back(
                query_node->isGroupByWithRollup() || query_node->isGroupByWithCube() || query_node->isGroupByWithGroupingSets());
    }

    /// After the arguments, so that nested conversions are removed in one visit.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            keeps_expressions_of_query.pop_back();
            return;
        }

        if (!getSettings()[Setting::optimize_redundant_conversions])
            return;

        if (!keeps_expressions_of_query.empty() && keeps_expressions_of_query.back())
            return;

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node || !isRedundantConversion(*function_node))
            return;

        /// The conversion is replaced the same way wherever it is, so a GROUP BY key that is such a conversion
        /// remains the expression that the rest of the query reads.
        auto value_node = function_node->getArguments().getNodes()[0];
        node = std::move(value_node);
    }

private:
    /// Whether the expressions are left as they are, for each enclosing query; nested queries decide for themselves.
    VectorWithMemoryTracking<bool> keeps_expressions_of_query;
};

}

void RemoveRedundantConversionsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    RemoveRedundantConversionsVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
