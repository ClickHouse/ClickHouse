#include <Analyzer/Passes/IfConstantConditionPass.h>

#include <Functions/FunctionFactory.h>

#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>

#include <DataTypes/IDataType.h>

#include <algorithm>
#include <array>
#include <ranges>

namespace DB
{

namespace
{

/// The planner tells GROUP BY keys apart by expression and by column source, not by the aliases in the expression.
/// A column is named after the unique alias of its source instead, so that comparing keys does not compare sources.
QueryTreeNodePtr cloneForComparison(const QueryTreeNodePtr & node)
{
    auto name_after_source = [](QueryTreeNodePtr & current)
    {
        const auto * column_node = current->as<ColumnNode>();
        if (!column_node)
            return;
        auto source = column_node->getColumnSourceOrNull();
        if (source && source->hasAlias())
            current = std::make_shared<ColumnNode>(
                NameAndTypePair{source->getAlias() + "." + column_node->getColumnName(), column_node->getColumnType()},
                TableExpressionNodeWeakPtr{});
    };

    auto result = node->clone();
    name_after_source(result);
    std::vector<IQueryTreeNode *> nodes{result.get()};
    while (!nodes.empty())
    {
        auto * current = nodes.back();
        nodes.pop_back();
        current->removeAlias();
        for (auto & child : current->getChildren())
        {
            if (!child || child->getNodeType() == QueryTreeNodeType::QUERY || child->getNodeType() == QueryTreeNodeType::UNION)
                continue;
            name_after_source(child);
            nodes.push_back(child.get());
        }
    }
    return result;
}

/// The arguments of `if` or `multiIf`.
QueryTreeNodes * tryGetConditionalArguments(const QueryTreeNodePtr & node)
{
    auto * function_node = node->as<FunctionNode>();
    if (!function_node || (function_node->getFunctionName() != "if" && function_node->getFunctionName() != "multiIf"))
        return nullptr;

    auto & arguments = function_node->getArguments().getNodes();
    return arguments.size() >= 3 && arguments.size() % 2 == 1 ? &arguments : nullptr;
}

/// Aggregate functions and `arrayJoin` decide the number of rows.
bool decidesRowCount(const QueryTreeNodePtr & node)
{
    return !isQueryOrUnionNode(node) && (hasAggregateFunctionNodes(node) || hasFunctionNode(node, "arrayJoin"));
}

/// What the constant conditions of `if` or `multiIf` decide.
struct Reachability
{
    /// The values of the false conditions, and all the arguments after the value of a true condition.
    std::vector<size_t> unreachable;
    /// The value that the function returns, if no condition is left to check.
    std::optional<size_t> result;
};

Reachability getReachability(const QueryTreeNodes & arguments);

/// The value of the condition, if it is a constant integer, or a function that returns a constant integer.
/// Such a function stays in a query where a key must stay an expression.
std::optional<bool> tryGetConstantCondition(const QueryTreeNodePtr & node)
{
    if (const auto * arguments = tryGetConditionalArguments(node); arguments && !decidesRowCount(node))
    {
        const auto result = getReachability(*arguments).result;
        return result ? tryGetConstantCondition((*arguments)[*result]) : std::nullopt;
    }

    const auto * constant_node = node->as<ConstantNode>();
    if (!constant_node)
        return {};

    const auto value = constant_node->getValue();
    if (value.getType() == Field::Types::Int64)
        return value.safeGet<Int64>() != 0;
    if (value.getType() == Field::Types::UInt64)
        return value.safeGet<UInt64>() != 0;
    return {};
}

Reachability getReachability(const QueryTreeNodes & arguments)
{
    Reachability reachability;
    bool has_runtime_condition = false;
    size_t result_index = arguments.size() - 1;
    for (size_t i = 0; i + 1 < arguments.size(); i += 2)
    {
        const auto condition = tryGetConstantCondition(arguments[i]);
        if (!condition)
            has_runtime_condition = true;
        else if (*condition)
        {
            result_index = i + 1;
            break;
        }
        else
            reachability.unreachable.push_back(i + 1);
    }

    reachability.unreachable.append_range(std::views::iota(result_index + 1, arguments.size()));
    if (!has_runtime_condition)
        reachability.result = result_index;
    return reachability;
}

/// A column of default values: it has the type of the argument that it replaces and, like it, it is not a constant.
QueryTreeNodePtr makePlaceholder(const DataTypePtr & type, const ContextPtr & context)
{
    auto default_value = createResolvedFunction(context, "defaultValueOfTypeName", {std::make_shared<ConstantNode>(type->getName())});
    return createResolvedFunction(context, "materialize", {std::move(default_value)});
}

/// By name, because `IDataType::equals` takes types with different time zones as equal.
bool isSameType(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    return lhs->getName() == rhs->getName();
}

/// How much the expressions of a query can fold.
enum class Folding : uint8_t
{
    Full,
    /// The result has rows without a key value. A key must stay an expression, and its Nullable copies must fold like the key.
    KeysStayExpressions,
    /// The folding would merge keys of different grouping sets.
    None,
};

bool hasRowsWithoutKeyValue(const QueryNode & query_node)
{
    return query_node.isGroupByWithRollup() || query_node.isGroupByWithCube() || query_node.isGroupByWithGroupingSets()
        || query_node.isGroupByWithTotals();
}

/// Replace `if` or `multiIf` with the only value that it can return, if the result type stays the same.
bool tryReplaceWithArgument(QueryTreeNodePtr & node, QueryTreeNodePtr argument, Folding folding)
{
    const auto argument_node_type = argument->getNodeType();
    const bool argument_can_be_nullable = argument_node_type == QueryTreeNodeType::COLUMN
        || (argument_node_type == QueryTreeNodeType::FUNCTION && argument->as<FunctionNode &>().isOrdinaryCall());
    if (folding == Folding::KeysStayExpressions && !argument_can_be_nullable)
        return false;

    if (isSameType(node->getResultType(), argument->getResultType()))
    {
        node = std::move(argument);
        return true;
    }

    /// A `group_by_use_nulls` copy of a GROUP BY key is the key made Nullable: fold it like the key and keep it Nullable.
    if (!argument_can_be_nullable
        || !isSameType(node->as<FunctionNode &>().getFunctionOrThrow()->getResultType(), argument->getResultType()))
        return false;

    argument = argument->clone();
    argument->convertToNullable();
    node = std::move(argument);
    return true;
}

class IfConstantConditionVisitor : public InDepthQueryTreeVisitorWithContext<IfConstantConditionVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<IfConstantConditionVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        const auto * query_node = node->as<QueryNode>();
        if (!query_node)
            return;

        if (ifConstantConditionFoldingMergesGroupingKeys(*query_node, getContext()))
            query_folding.push_back(Folding::None);
        else if (hasRowsWithoutKeyValue(*query_node))
            query_folding.push_back(Folding::KeysStayExpressions);
        else
            query_folding.push_back(Folding::Full);
    }

    /// After the arguments, so that a chain collapses in one visit and visiting a shared node again is a no-op.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (node->getNodeType() == QueryTreeNodeType::QUERY)
        {
            query_folding.pop_back();
            return;
        }

        const auto folding = query_folding.empty() ? Folding::Full : query_folding.back();
        if (folding == Folding::None)
            return;

        auto * arguments = tryGetConditionalArguments(node);
        if (!arguments)
            return;

        const auto [unreachable, result] = getReachability(*arguments);

        /// An argument that decides the number of rows must stay.
        if (std::ranges::any_of(unreachable, decidesRowCount, [&](size_t i) -> const auto & { return (*arguments)[i]; }))
            return;

        if (result && tryReplaceWithArgument(node, (*arguments)[*result], folding))
            return;

        /// The function keeps the number, the types and the constness of its arguments, and thus its result type.
        for (const size_t i : unreachable)
        {
            auto & argument = (*arguments)[i];
            if (!argument->as<ConstantNode>() && !isNotCreatable(argument->getResultType()))
                argument = makePlaceholder(argument->getResultType(), getContext());
        }
    }

private:
    /// For the expressions of each enclosing query; nested queries decide for themselves.
    std::vector<Folding> query_folding;
};

}

/// ROLLUP, CUBE and GROUPING SETS take their grouping sets from the distinct keys, so folding may make two keys
/// equal only if they are in the same grouping sets; a ROLLUP or CUBE key is told apart by its position.
bool ifConstantConditionFoldingMergesGroupingKeys(const QueryNode & query_node, const ContextPtr & context)
{
    if (!query_node.isGroupByWithRollup() && !query_node.isGroupByWithCube() && !query_node.isGroupByWithGroupingSets())
        return false;

    QueryTreeNodePtrWithHashMap<std::vector<size_t>> key_grouping_sets;
    auto add_key = [&](const QueryTreeNodePtr & key, size_t grouping_set)
    {
        auto & grouping_sets = key_grouping_sets[cloneForComparison(key)];
        if (grouping_sets.empty() || grouping_sets.back() != grouping_set)
            grouping_sets.push_back(grouping_set);
    };

    const auto & group_by_nodes = query_node.getGroupBy().getNodes();
    for (size_t i = 0; i < group_by_nodes.size(); ++i)
    {
        if (query_node.isGroupByWithGroupingSets())
        {
            for (const auto & key : group_by_nodes[i]->as<ListNode &>().getNodes())
                add_key(key, i);
        }
        else
        {
            add_key(group_by_nodes[i], i);
        }
    }

    QueryTreeNodePtrWithHashMap<const std::vector<size_t> *> folded_key_grouping_sets;
    for (const auto & [key, grouping_sets] : key_grouping_sets)
    {
        auto folded_key = key.node->clone();
        IfConstantConditionVisitor(context).visit(folded_key);
        auto [it, inserted] = folded_key_grouping_sets.emplace(std::move(folded_key), &grouping_sets);
        if (!inserted && *it->second != grouping_sets)
            return true;
    }

    return false;
}

void IfConstantConditionPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    IfConstantConditionVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
