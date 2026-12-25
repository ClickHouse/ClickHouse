#include <Analyzer/Passes/RemoveRedundantConversionsPass.h>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/QueryNode.h>

#include <Common/VectorWithMemoryTracking.h>

#include <Core/Settings.h>
#include <Core/SettingsEnums.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool optimize_redundant_conversions;
    extern const SettingsDialect dialect;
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
        /// Two calls of `arrayJoin` that differ only by a conversion are two expansions, and two calls of a function
        /// that is not deterministic are two values. Without the conversion they would have the same name,
        /// and the planner would calculate them once.
        if (const auto * function_node = node->as<FunctionNode>(); function_node && keepsArguments(*function_node))
            ++keeps_arguments_depth;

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

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            return;

        if (keepsArguments(*function_node))
        {
            --keeps_arguments_depth;
            return;
        }

        if (keeps_arguments_depth > 0)
            return;

        if (!keeps_expressions_of_query.empty() && keeps_expressions_of_query.back())
            return;

        if (!isRedundantConversion(*function_node))
            return;

        /// The conversion is replaced the same way wherever it is, so a GROUP BY key that is such a conversion
        /// remains the expression that the rest of the query reads.
        auto value_node = function_node->getArguments().getNodes()[0];
        node = std::move(value_node);
    }

    /// The setting is off by default: the index analysis, the projections, the reading in the order of the key and other
    /// optimizations match the expressions of the query with the stored expressions of a table by their names, and those
    /// are not changed by this pass. A query of the LogsQL dialect has such conversions around every field, and they
    /// never match a stored expression, so there the pass is on unless the setting is changed.
    bool enabled = [this]
    {
        const auto & settings = getSettings();
        if (settings.isChanged("optimize_redundant_conversions"))
            return bool(settings[Setting::optimize_redundant_conversions]);
        return settings[Setting::dialect] == Dialect::logsql;
    }();

private:
    static bool keepsArguments(const FunctionNode & function_node)
    {
        if (function_node.getFunctionName() == "arrayJoin")
            return true;
        const auto & function = function_node.getFunction();
        return function && !function->isDeterministicInScopeOfQuery();
    }

    /// Whether the expressions are left as they are, for each enclosing query; nested queries decide for themselves.
    VectorWithMemoryTracking<bool> keeps_expressions_of_query;
    /// The number of enclosing functions whose arguments are left as they are.
    size_t keeps_arguments_depth = 0;
};

}

void RemoveRedundantConversionsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    RemoveRedundantConversionsVisitor visitor(std::move(context));
    if (visitor.enabled)
        visitor.visit(query_tree_node);
}

}
