#include <Analyzer/Passes/OptimizeKeyExpressionsUtils.h>

#include <algorithm>
#include <array>
#include <limits>
#include <queue>
#include <vector>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/ValidationUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/FieldToDataType.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/hasNullable.h>
#include <Functions/IFunction.h>

namespace DB
{

namespace
{

struct NodeWithInfo
{
    QueryTreeNodePtr node;
    bool parents_are_only_deterministic = false;
};

/// tree size of every visited node, each node computed once
size_t subtreeSize(const IQueryTreeNode & root, UnorderedMapWithMemoryTracking<const IQueryTreeNode *, size_t> & sizes)
{
    std::vector<std::pair<const IQueryTreeNode *, bool>> nodes{{&root, false}};
    while (!nodes.empty())
    {
        const auto [node, children_done] = nodes.back();
        nodes.pop_back();
        if (sizes.contains(node))
            continue;

        if (!children_done)
        {
            nodes.emplace_back(node, true);
            for (const auto & child : node->getChildren())
                if (child && !sizes.contains(child.get()))
                    nodes.emplace_back(child.get(), false);
            continue;
        }

        size_t size = 1;
        for (const auto & child : node->getChildren())
            if (child)
                size = std::min(size + sizes.at(child.get()), std::numeric_limits<size_t>::max() / 2);
        sizes.emplace(node, size);
    }
    return sizes.at(&root);
}

bool keyArgumentTypesAreAllowed(const ColumnsWithTypeAndName & columns, bool allow_suspicious_types)
{
    if (allow_suspicious_types)
        return true;

    /// Dynamic and Variant types are not allowed in GROUP BY by default.
    auto is_suspicious = [](const IDataType & type) { return isDynamic(type) || isVariant(type); };

    for (const auto & column : columns)
        if (anyInTypeTree(*column.type, is_suspicious))
            return false;

    return true;
}

}

bool equalKeysCanDiffer(const DataTypePtr & type)
{
    return hasTypeThatCanContainFloat(type) || hasRuntimeTypedType(type);
}

bool isExpressionFunctionOfKeys(const QueryTreeNodePtr & node, const QueryTreeNodePtrWithLocalHashSet & keys)
{
    auto * function = node->as<FunctionNode>();
    if (!function || function->getArguments().getNodes().empty())
        return false;

    /// Aggregate and window functions are allowed as keys (for example in LIMIT BY), but they are
    /// not ordinary functions of their arguments, so such a key cannot be eliminated.
    const auto function_base = function->getFunction();
    if (!function_base)
        return false;

    std::vector<NodeWithInfo> candidates;
    auto & function_arguments = function->getArguments().getNodes();
    bool is_deterministic = function_base->isDeterministicInScopeOfQuery() && !function_base->isStateful();
    for (auto it = function_arguments.rbegin(); it != function_arguments.rend(); ++it)
        candidates.push_back({ *it, is_deterministic });

    /// Using DFS we traverse function tree and try to find if it uses other keys as function arguments.
    bool found_at_least_one_usage = false;
    while (!candidates.empty())
    {
        auto [candidate, parents_are_only_deterministic] = candidates.back();
        candidates.pop_back();

        bool found = keys.contains(candidate);

        /// Such a key does not determine a function of it: `0.` and `-0.` are one group, but `1 / x` of them differ.
        const auto node_type = candidate->getNodeType();
        if (found && (node_type == QueryTreeNodeType::COLUMN || node_type == QueryTreeNodeType::FUNCTION)
            && equalKeysCanDiffer(candidate->getResultType()))
            found = false;

        /// A key reached through a non-deterministic function is not determined by the keys, so the
        /// expression is not a function of them (for example rand64(g) takes the key g but is random).
        if (found && !parents_are_only_deterministic)
            return false;

        found_at_least_one_usage |= found;

        switch (node_type)
        {
            case QueryTreeNodeType::FUNCTION:
            {
                auto * func = candidate->as<FunctionNode>();
                auto & arguments = func->getArguments().getNodes();
                if (arguments.empty())
                    return false;

                if (!found)
                {
                    const auto func_base = func->getFunction();
                    if (!func_base)
                        return false;

                    bool is_deterministic_function = parents_are_only_deterministic &&
                        func_base->isDeterministicInScopeOfQuery() && !func_base->isStateful();
                    for (auto it = arguments.rbegin(); it != arguments.rend(); ++it)
                        candidates.push_back({ *it, is_deterministic_function });
                }
                break;
            }
            case QueryTreeNodeType::COLUMN:
                if (!found)
                    return false;
                break;
            case QueryTreeNodeType::CONSTANT:
                if (!parents_are_only_deterministic)
                    return false;
                break;
            default:
                return false;
        }
    }

    return found_at_least_one_usage;
}

void removeKeysThatAreFunctionsOfOtherKeys(QueryTreeNodes & keys)
{
    QueryTreeNodePtrWithLocalHashSet key_set(keys.begin(), keys.end());

    QueryTreeNodes new_keys;
    new_keys.reserve(keys.size());
    for (auto & key : keys)
    {
        if (!isExpressionFunctionOfKeys(key, key_set))
            new_keys.push_back(key);
    }

    keys = std::move(new_keys);
}

QueryTreeNodes unwrapInjectiveFunctionsInKeys(
    const QueryTreeNodes & keys, bool allow_suspicious_types, const QueryTreeNodePtrWithLocalHashIgnoreAliasesSet * keys_to_keep)
{
    QueryTreeNodes new_keys;
    new_keys.reserve(keys.size());
    for (const auto & key : keys)
    {
        std::queue<QueryTreeNodePtr> nodes_to_process;
        nodes_to_process.push(key);

        while (!nodes_to_process.empty())
        {
            auto node_to_process = nodes_to_process.front();
            nodes_to_process.pop();

            const auto * function_node = node_to_process->as<FunctionNode>();
            if (!function_node || (keys_to_keep && keys_to_keep->contains(node_to_process)))
            {
                // Constant aggregation keys are removed in PlannerExpressionAnalysis.cpp
                new_keys.push_back(node_to_process);
                continue;
            }

            /// Only ordinary functions can be injective. Aggregate and window functions, for which
            /// getFunction returns null, are allowed as keys (for example in LIMIT BY) and are kept as is.
            const auto function = function_node->getFunction();
            bool can_be_eliminated = false;
            if (function)
            {
                const auto arguments = function_node->getArgumentColumns();
                can_be_eliminated = function->isInjective(arguments) && keyArgumentTypesAreAllowed(arguments, allow_suspicious_types);
            }

            if (can_be_eliminated)
            {
                for (const auto & argument : function_node->getArguments())
                {
                    if (argument->getNodeType() != QueryTreeNodeType::CONSTANT)
                        nodes_to_process.push(argument);
                }
            }
            else
                new_keys.push_back(node_to_process);
        }
    }

    return new_keys;
}

QueryTreeNodes getGroupByKeys(const QueryNode & query_node)
{
    QueryTreeNodes keys;
    if (!query_node.hasGroupBy())
        return keys;

    for (const auto & node : query_node.getGroupBy().getNodes())
    {
        if (query_node.isGroupByWithGroupingSets())
        {
            const auto & grouping_set_keys = node->as<ListNode &>().getNodes();
            keys.insert(keys.end(), grouping_set_keys.begin(), grouping_set_keys.end());
        }
        else
        {
            keys.push_back(node);
        }
    }
    return keys;
}

bool isGroupByKeyAfterAggregation(const QueryTreeNodePtr & node, const QueryTreeNodes & group_by_keys)
{
    if (const auto * function_node = node->as<FunctionNode>(); function_node && function_node->isConvertedToNullable())
        return true;
    return std::ranges::any_of(group_by_keys, [&](const auto & key) { return compareGroupByKeys(node, key); });
}

std::unordered_set<QueryTreeNodePtr> collectGroupByKeyReaders(QueryNode & query_node)
{
    auto function_keys = getGroupByKeys(query_node);
    std::erase_if(function_keys, [](const auto & key) { return key->getNodeType() != QueryTreeNodeType::FUNCTION; });
    if (function_keys.empty())
        return {};

    /// otherwise a reader shared with where would stop the rewrite there too
    if (query_node.hasPrewhere() || query_node.hasWhere())
        copyFiltersSharingNodes(query_node, /*keep_subqueries=*/ true);

    /// compare slots, not nodes: two clauses can share a node
    const std::array clauses_before_aggregation{&query_node.getJoinTreeNode(), &query_node.getPrewhere(), &query_node.getWhere()};
    const UnorderedSetWithMemoryTracking<QueryTreeNodePtrWithLocalHashIgnoreAliases> function_key_set(function_keys.begin(), function_keys.end());
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, size_t> sizes;
    UnorderedSetWithMemoryTracking<size_t> key_sizes;
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, bool> key_matches;
    for (const auto & key : function_keys)
    {
        key_sizes.insert(subtreeSize(*key, sizes));
        key_matches.emplace(key.get(), true);
    }
    /// the hash reads the whole subtree, so hash only nodes of a key's size and only once, or deep expressions get quadratic
    const auto is_key = [&](const QueryTreeNodePtr & node)
    {
        const auto * function = node->as<FunctionNode>();
        if (!function || function->isConvertedToNullable())
            return function != nullptr;
        if (!key_sizes.contains(subtreeSize(*node, sizes)))
            return false;
        auto [it, inserted] = key_matches.try_emplace(node.get());
        if (inserted)
            it->second = function_key_set.contains(node);
        return it->second;
    };

    std::unordered_set<QueryTreeNodePtr> readers;
    std::vector<const IQueryTreeNode *> nodes{&query_node};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();
        for (const auto & child : node->getChildren())
        {
            if (!child || isQueryOrUnionNode(child) || std::ranges::contains(clauses_before_aggregation, &child))
                continue;

            const auto * function = child->as<FunctionNode>();
            if (function && function->isAggregationCall())
                continue;

            if (function && std::ranges::any_of(function->getArguments().getNodes(), is_key))
                readers.insert(child);

            /// a key is read as a column, nothing inside it runs after aggregation
            if (!is_key(child))
                nodes.push_back(child.get());
        }
    }
    return readers;
}

namespace
{

/// In which way the planner writes the constant in names.
bool hasCastInName(const ConstantNode & node)
{
    if (node.hasSourceExpression())
        return true;

    try
    {
        return ConstantNode::requiresCastCall(applyVisitor(FieldToDataType(), node.getValue()), node.getResultType());
    }
    catch (...)
    {
        /// `FieldToDataType` can throw for arrays of mixed types.
        return true;
    }
}

template <typename Predicate>
bool allConstantsInEqualNodes(const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs, const Predicate & predicate)
{
    checkStackSize();

    if (lhs == rhs)
        return true;

    return std::ranges::equal(
        lhs->getChildren(),
        rhs->getChildren(),
        [&](const auto & lhs_child, const auto & rhs_child)
        {
            if (!lhs_child || !rhs_child)
                return !lhs_child && !rhs_child;

            const auto * lhs_constant = lhs_child->template as<ConstantNode>();
            const auto * rhs_constant = rhs_child->template as<ConstantNode>();
            return lhs_constant && rhs_constant ? predicate(*lhs_constant, *rhs_constant)
                                                : allConstantsInEqualNodes(lhs_child, rhs_child, predicate);
        });
}

/// Equal constants can have types with different time zones, and can be 0 and -0.
bool haveSameValueName(const ConstantNode & lhs, const ConstantNode & rhs)
{
    return lhs.getResultType()->getName() == rhs.getResultType()->getName() && lhs.getValueName({}) == rhs.getValueName({});
}

}

bool areConstantsWrittenAlike(const QueryTreeNodePtr & lhs, const QueryTreeNodePtr & rhs)
{
    return allConstantsInEqualNodes(
        lhs,
        rhs,
        [](const ConstantNode & lhs_constant, const ConstantNode & rhs_constant)
        { return hasCastInName(lhs_constant) == hasCastInName(rhs_constant) && haveSameValueName(lhs_constant, rhs_constant); });
}

bool canBeCalculatedFromKeys(const QueryTreeNodePtr & node, const QueryTreeNodes & group_by_keys)
{
    checkStackSize();

    const auto is_key = [&](const QueryTreeNodePtr & key) { return compareGroupByKeys(node, key) && areConstantsWrittenAlike(key, node); };
    if (std::ranges::any_of(group_by_keys, is_key))
        return true;

    switch (node->getNodeType())
    {
        case QueryTreeNodeType::COLUMN:
        {
            const auto source = node->as<ColumnNode &>().getColumnSourceOrNull();
            return source && source->getNodeType() == QueryTreeNodeType::LAMBDA_ARGS;
        }
        case QueryTreeNodeType::QUERY:
        case QueryTreeNodeType::UNION:
        case QueryTreeNodeType::TABLE:
        case QueryTreeNodeType::TABLE_FUNCTION:
            return true;
        case QueryTreeNodeType::FUNCTION:
        {
            if (node->as<FunctionNode &>().isAggregationCall())
                return true;
            break;
        }
        default:
            break;
    }

    return std::ranges::all_of(
        node->getChildren(), [&](const auto & child) { return !child || canBeCalculatedFromKeys(child, group_by_keys); });
}

}
