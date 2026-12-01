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
#include <Analyzer/ValidationUtils.h>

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

class IfConstantConditionVisitor : public InDepthQueryTreeVisitorWithContext<IfConstantConditionVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<IfConstantConditionVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (const auto * query_node = node->as<QueryNode>())
            skip_query_folding.push_back(ifConstantConditionFoldingChangesGroupingKeys(*query_node, getContext()));
    }

    /// The clauses that run before the aggregation never have to match a GROUP BY key, so they are folded anyway.
    bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        const auto * query_node = parent->as<QueryNode>();
        if (!query_node || !skip_query_folding.back()
            || (child != query_node->getJoinTreeNode() && child != query_node->getPrewhere() && child != query_node->getWhere()))
            return true;

        IfConstantConditionVisitor(getContext()).visit(child);
        return false;
    }

    /// After the arguments, so that a chain collapses in one visit and visiting a shared node again is a no-op.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (auto * query_node = node->as<QueryNode>())
        {
            /// A shard splits a GROUP BY key that is a `tuple` call when it analyzes the printed query, so split it here too.
            if (!query_node->isGroupByWithRollup() && !query_node->isGroupByWithCube() && !query_node->isGroupByWithGroupingSets())
                expandTuplesInList(query_node->getGroupBy().getNodes());
            skip_query_folding.pop_back();
            return;
        }

        if (!skip_query_folding.empty() && skip_query_folding.back())
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || (function_node->getFunctionName() != "if" && function_node->getFunctionName() != "multiIf"))
            return;

        if (function_node->getArguments().getNodes().size() != 3)
            return;

        auto & first_argument = function_node->getArguments().getNodes()[0];
        const auto * first_argument_constant_node = first_argument->as<ConstantNode>();
        if (!first_argument_constant_node)
            return;

        const auto & condition_value = first_argument_constant_node->getValue();

        bool condition_boolean_value = false;

        if (condition_value.getType() == Field::Types::Int64)
            condition_boolean_value = static_cast<bool>(condition_value.safeGet<Int64>());
        else if (condition_value.getType() == Field::Types::UInt64)
            condition_boolean_value = static_cast<bool>(condition_value.safeGet<UInt64>());
        else
            return;

        const auto & arguments = function_node->getArguments().getNodes();
        QueryTreeNodePtr argument_node = arguments[condition_boolean_value ? 1 : 2];
        const auto & dropped_node = arguments[condition_boolean_value ? 2 : 1];

        /// Aggregate functions and `arrayJoin` decide the number of rows, so a branch with them must not be dropped.
        if (!isQueryOrUnionNode(dropped_node) && (hasAggregateFunctionNodes(dropped_node) || hasFunctionNode(dropped_node, "arrayJoin")))
            return;

        if (node->getResultType()->equals(*argument_node->getResultType()))
        {
            node = argument_node;
            return;
        }

        /// A `group_by_use_nulls` copy of a GROUP BY key is the key made Nullable: fold it like the key and keep it Nullable.
        const auto argument_node_type = argument_node->getNodeType();
        const bool argument_can_be_nullable = argument_node_type == QueryTreeNodeType::COLUMN
            || (argument_node_type == QueryTreeNodeType::FUNCTION && argument_node->as<FunctionNode &>().isOrdinaryCall());
        if (argument_can_be_nullable && function_node->getFunctionOrThrow()->getResultType()->equals(*argument_node->getResultType()))
        {
            auto nullable_argument_node = argument_node->clone();
            nullable_argument_node->convertToNullable();
            node = std::move(nullable_argument_node);
        }
    }

private:
    /// Whether folding is skipped in the expressions of each enclosing query; nested queries decide for themselves.
    std::vector<bool> skip_query_folding;
};

}

/// ROLLUP, CUBE and GROUPING SETS take their grouping sets from the distinct keys, so folding may make two keys
/// equal only if they are in the same grouping sets; a ROLLUP or CUBE key is told apart by its position.
/// Such a key must not fold into a `tuple` call either: the analysis of the printed query would split it into its elements.
bool ifConstantConditionFoldingChangesGroupingKeys(const QueryNode & query_node, const ContextPtr & context)
{
    auto is_tuple_call = [](const QueryTreeNodePtr & node)
    {
        const auto * function_node = node->as<FunctionNode>();
        return function_node && function_node->getFunctionName() == "tuple";
    };

    if (!query_node.isGroupByWithRollup() && !query_node.isGroupByWithCube() && !query_node.isGroupByWithGroupingSets())
    {
        /// A plain GROUP BY key folded into a `tuple` call is split into its elements, which `grouping` does not take for it.
        QueryTreeNodes tuple_keys;
        for (const auto & key : query_node.getGroupBy().getNodes())
        {
            const auto * function_node = key->as<FunctionNode>();
            if (!function_node || (function_node->getFunctionName() != "if" && function_node->getFunctionName() != "multiIf"))
                continue;

            auto folded_key = key->clone();
            IfConstantConditionVisitor(context).visit(folded_key);
            if (is_tuple_call(folded_key))
                tuple_keys.push_back(key);
        }

        std::vector<const IQueryTreeNode *> nodes;
        if (!tuple_keys.empty())
            nodes.push_back(&query_node);
        while (!nodes.empty())
        {
            const auto * node = nodes.back();
            nodes.pop_back();
            const auto * function_node = node->as<FunctionNode>();
            if (function_node && function_node->getFunctionName() == "__groupingOrdinary")
            {
                for (const auto & argument : function_node->getArguments().getNodes())
                    if (std::ranges::any_of(tuple_keys, [&](const auto & key) { return compareGroupByKeys(argument, key); }))
                        return true;
            }
            for (const auto & child : node->getChildren())
                if (child && !isQueryOrUnionNode(child))
                    nodes.push_back(child.get());
        }
        return false;
    }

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
        if (is_tuple_call(folded_key))
            return true;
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
