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

/// Two calls of `arrayJoin` that differ only by a conversion are two expansions, and two calls of a function
/// that is not deterministic are two values. Without the conversion they would have the same name,
/// and the planner would calculate them once.
bool keepsArguments(const FunctionNode & function_node)
{
    if (function_node.getFunctionName() == "arrayJoin")
        return true;
    const auto & function = function_node.getFunction();
    return function && !function->isDeterministicInScopeOfQuery();
}

/// Whether the expressions of the query, not of the nested queries, contain such a function.
/// The whole query is left as it is then: the expressions of a query can share nodes through aliases, so a conversion
/// that is removed elsewhere can be the argument of such a function too, and a GROUP BY key that is removed elsewhere
/// would no longer match the same key read by such a function.
bool hasFunctionThatKeepsArguments(const QueryTreeNodePtr & query_tree_node)
{
    VectorWithMemoryTracking<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(query_tree_node.get());

    while (!nodes_to_process.empty())
    {
        const auto * node = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (const auto * function_node = node->as<FunctionNode>(); function_node && keepsArguments(*function_node))
            return true;

        for (const auto & child : node->getChildren())
        {
            if (!child)
                continue;
            auto child_type = child->getNodeType();
            if (child_type == QueryTreeNodeType::QUERY || child_type == QueryTreeNodeType::UNION)
                continue;
            nodes_to_process.push_back(child.get());
        }
    }

    return false;
}

class RemoveRedundantConversionsVisitor : public InDepthQueryTreeVisitorWithContext<RemoveRedundantConversionsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<RemoveRedundantConversionsVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        /// The context is already the one of the query, with its own SETTINGS.
        if (const auto * query_node = node->as<QueryNode>())
            removes_conversions_of_query.push_back(isEnabled()
                && !query_node->isGroupByWithRollup() && !query_node->isGroupByWithCube() && !query_node->isGroupByWithGroupingSets()
                && !hasFunctionThatKeepsArguments(node));
    }

    /// After the arguments, so that nested conversions are removed in one visit.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            removes_conversions_of_query.pop_back();
            return;
        }

        if (removes_conversions_of_query.empty() || !removes_conversions_of_query.back())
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
    /// The setting is off by default: the index analysis, the projections, the reading in the order of the key and other
    /// optimizations match the expressions of the query with the stored expressions of a table by their names, and those
    /// are not changed by this pass. A query of the LogsQL dialect has such conversions around every field, and they
    /// never match a stored expression, so there the pass is on unless the setting is changed.
    [[nodiscard]] bool isEnabled() const
    {
        const auto & settings = getSettings();
        if (settings.isChanged("optimize_redundant_conversions"))
            return settings[Setting::optimize_redundant_conversions];
        return settings[Setting::dialect] == Dialect::logsql;
    }

    /// Whether the conversions are removed, for each enclosing query; nested queries decide for themselves,
    /// by their own settings.
    VectorWithMemoryTracking<bool> removes_conversions_of_query;
};

}

void RemoveRedundantConversionsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    /// Always visited: a nested query can enable the setting in its own SETTINGS.
    RemoveRedundantConversionsVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
