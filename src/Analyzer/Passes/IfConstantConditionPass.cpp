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

#include <unordered_set>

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

/// By name, because `IDataType::equals` takes types with different time zones as equal.
bool isSameType(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    return lhs->getName() == rhs->getName();
}

/// In such a row, a key does not have the value of its expression.
bool hasRowsWithoutKeyValue(const QueryNode & query_node)
{
    return query_node.isGroupByWithRollup() || query_node.isGroupByWithCube() || query_node.isGroupByWithGroupingSets()
        || query_node.isGroupByWithTotals();
}

/// Find the copies of the `if` and `multiIf` keys of the query.
void collectKeyCopies(const QueryNode & query_node, std::unordered_set<QueryTreeNodePtr> & key_copies)
{
    QueryTreeNodePtrWithHashIgnoreAliasesSet keys;
    for (const auto & node : query_node.getGroupBy().getNodes())
    {
        const auto * grouping_set = node->as<ListNode>();
        for (const auto & key : grouping_set ? grouping_set->getNodes() : QueryTreeNodes{node})
        {
            if (tryGetConditionalArguments(key))
                keys.emplace(key);
        }
    }
    if (keys.empty())
        return;

    auto nodes = query_node.getChildren();
    while (!nodes.empty())
    {
        auto node = std::move(nodes.back());
        nodes.pop_back();
        if (!node || isQueryOrUnionNode(node))
            continue;

        if (tryGetConditionalArguments(node) && keys.contains(node))
            key_copies.insert(node);
        nodes.append_range(node->getChildren());
    }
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
        {
            query_folding.push_back(Folding::NoConstants);
            /// Before the pass changes the nodes of the query.
            collectKeyCopies(*query_node, key_copies);
        }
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

        const auto * arguments = tryGetConditionalArguments(node);
        if (!arguments)
            return;

        const auto result = tryGetResultIndex(*arguments);
        if (!result)
            return;

        QueryTreeNodePtr argument = (*arguments)[*result];
        if (folding == Folding::NoConstants && tryGetConstant(argument))
            return;

        if (isSameType(node->getResultType(), argument->getResultType()))
        {
            node = std::move(argument);
            return;
        }

        /// A `group_by_use_nulls` copy of a GROUP BY key is the key made Nullable: fold it like the key and keep it Nullable.
        const auto argument_node_type = argument->getNodeType();
        const bool argument_can_be_nullable = argument_node_type == QueryTreeNodeType::COLUMN
            || (argument_node_type == QueryTreeNodeType::FUNCTION && argument->as<FunctionNode &>().isOrdinaryCall());
        if (argument_can_be_nullable
            && isSameType(node->as<FunctionNode &>().getFunctionOrThrow()->getResultType(), argument->getResultType()))
        {
            argument = argument->clone();
            argument->convertToNullable();
            node = std::move(argument);
        }
    }

private:
    /// How much the expressions of a query can fold.
    enum class Folding : uint8_t
    {
        Full,
        /// The result has rows without a key value. A key that became a constant would show the constant in these rows.
        NoConstants,
        /// The folding would merge keys of different grouping sets.
        None,
    };

    /// In a row without a key value, a copy of a key does not have the value of its expression.
    /// With `group_by_use_nulls`, the analyzer converts the copies to Nullable.
    [[nodiscard]] bool isKeyCopy(const QueryTreeNodePtr & node) const
    {
        return node->as<FunctionNode &>().isConvertedToNullable() || key_copies.contains(node);
    }

    /// The constant that the expression always returns: a constant, or `if` or `multiIf` that can return only a constant.
    [[nodiscard]] const ConstantNode * tryGetConstant(const QueryTreeNodePtr & node) const
    {
        if (const auto * constant_node = node->as<ConstantNode>())
            return constant_node;

        const auto * arguments = tryGetConditionalArguments(node);
        if (!arguments || isKeyCopy(node))
            return nullptr;

        const auto result = tryGetResultIndex(*arguments);
        return result ? tryGetConstant((*arguments)[*result]) : nullptr;
    }

    [[nodiscard]] std::optional<bool> tryGetConstantCondition(const QueryTreeNodePtr & node) const
    {
        const auto * constant_node = tryGetConstant(node);
        if (!constant_node)
            return {};

        const auto value = constant_node->getValue();
        if (value.getType() == Field::Types::Int64)
            return value.safeGet<Int64>() != 0;
        if (value.getType() == Field::Types::UInt64)
            return value.safeGet<UInt64>() != 0;
        return {};
    }

    /// The index of the only value that `if` or `multiIf` can return, if constant conditions decide it.
    [[nodiscard]] std::optional<size_t> tryGetResultIndex(const QueryTreeNodes & arguments) const
    {
        size_t result_index = arguments.size() - 1;
        for (size_t i = 0; i + 1 < arguments.size(); i += 2)
        {
            const auto condition = tryGetConstantCondition(arguments[i]);
            if (!condition)
                return {};
            if (*condition)
            {
                result_index = i + 1;
                break;
            }
        }

        /// The values of the false conditions and the arguments after the result go away.
        /// An argument that decides the number of rows must stay.
        for (size_t i = 1; i < arguments.size(); ++i)
        {
            const bool goes_away = i > result_index || (i < result_index && i % 2 == 1);
            if (goes_away && decidesRowCount(arguments[i]))
                return {};
        }
        return result_index;
    }

    /// For the expressions of each enclosing query; nested queries decide for themselves.
    std::vector<Folding> query_folding;
    std::unordered_set<QueryTreeNodePtr> key_copies;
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
