#include <Analyzer/Passes/OptimizeKeyExpressionsUtils.h>

#include <algorithm>
#include <array>
#include <limits>
#include <optional>
#include <queue>
#include <vector>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/ValidationUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Names.h>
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

/// The functions that can be equal to a key: equal functions have the same name.
bool hasNameOfKey(const IQueryTreeNode & node, const NameSet & key_names)
{
    const auto * function = node.as<FunctionNode>();
    return function && key_names.contains(function->getFunctionName());
}

/// The tree size of `root`. Only the sizes of the functions that can be a key are asked for, so only they are remembered.
size_t subtreeSize(const IQueryTreeNode & root, const NameSet & key_names, UnorderedMapWithMemoryTracking<const IQueryTreeNode *, size_t> & sizes)
{
    struct Frame
    {
        const IQueryTreeNode * node = nullptr;
        size_t next_child = 0;
        size_t size = 1;
    };

    const auto add = [](size_t lhs, size_t rhs) { return std::min(lhs + rhs, std::numeric_limits<size_t>::max() / 2); };

    if (auto it = sizes.find(&root); it != sizes.end())
        return it->second;

    size_t root_size = 0;
    std::vector<Frame> frames;
    frames.push_back(Frame{.node = &root});
    while (!frames.empty())
    {
        auto & frame = frames.back();
        const auto & children = frame.node->getChildren();
        if (frame.next_child < children.size())
        {
            const auto * child = children[frame.next_child].get();
            ++frame.next_child;
            if (!child)
                continue;

            if (hasNameOfKey(*child, key_names))
            {
                if (auto it = sizes.find(child); it != sizes.end())
                {
                    frame.size = add(frame.size, it->second);
                    continue;
                }
            }

            /// `frame` is not used after this
            frames.push_back(Frame{.node = child});
            continue;
        }

        const auto * node = frame.node;
        const size_t size = frame.size;
        frames.pop_back();

        if (hasNameOfKey(*node, key_names))
            sizes.emplace(node, size);

        if (frames.empty())
            root_size = size;
        else
            frames.back().size = add(frames.back().size, size);
    }
    return root_size;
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
    bool is_deterministic = function_base->isDeterministicInScopeOfExecution() && !function_base->isStateful();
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
                        func_base->isDeterministicInScopeOfExecution() && !func_base->isStateful();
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

std::unordered_set<QueryTreeNodePtr> collectGroupByKeyNodesAfterAggregation(
    const QueryNode & query_node, const std::function<bool(const QueryTreeNodePtr &)> & is_candidate)
{
    auto candidate_keys = getGroupByKeys(query_node);
    std::erase_if(candidate_keys, [&](const auto & key) { return !is_candidate(key); });

    std::unordered_set<QueryTreeNodePtr> result;
    if (candidate_keys.empty())
        return result;

    std::vector<const IQueryTreeNode *> nodes{&query_node};
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();
        for (const auto & child : node->getChildren())
        {
            if (!child || child->getNodeType() == QueryTreeNodeType::QUERY || child->getNodeType() == QueryTreeNodeType::UNION)
                continue;
            if (is_candidate(child) && isGroupByKeyAfterAggregation(child, candidate_keys))
                result.insert(child);
            nodes.push_back(child.get());
        }
    }
    return result;
}

std::unordered_set<QueryTreeNodePtr> collectGroupByKeyReaders(QueryNode & query_node)
{
    auto function_keys = getGroupByKeys(query_node);
    std::erase_if(function_keys, [](const auto & key) { return key->getNodeType() != QueryTreeNodeType::FUNCTION; });
    if (function_keys.empty())
        return {};

    /// compare slots, not nodes: two clauses can share a node
    const std::array clauses_before_aggregation{&query_node.getJoinTreeNode(), &query_node.getPrewhere(), &query_node.getWhere()};

    NameSet key_names;
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, bool> key_matches;
    for (const auto & key : function_keys)
    {
        key_names.insert(key->as<FunctionNode &>().getFunctionName());
        key_matches.emplace(key.get(), true);
    }

    /// Filled when the first function that is not a key itself has the name of a key: most queries have none,
    /// and the sizes and the hashes read the whole keys.
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, size_t> sizes;
    UnorderedSetWithMemoryTracking<size_t> key_sizes;
    std::optional<UnorderedSetWithMemoryTracking<QueryTreeNodePtrWithLocalHashIgnoreAliases>> function_key_set;

    /// The hash reads the whole subtree, so hash only functions with the name and the size of a key and only once,
    /// or deep expressions get quadratic.
    const auto is_key = [&](const QueryTreeNodePtr & node)
    {
        const auto * function = node->as<FunctionNode>();
        if (!function || function->isConvertedToNullable())
            return function != nullptr;
        if (!key_names.contains(function->getFunctionName()))
            return false;

        auto [it, inserted] = key_matches.try_emplace(node.get(), false);
        if (!inserted)
            return it->second;

        if (!function_key_set)
        {
            for (const auto & key : function_keys)
                key_sizes.insert(subtreeSize(*key, key_names, sizes));
            function_key_set.emplace(function_keys.begin(), function_keys.end());
        }

        it->second = key_sizes.contains(subtreeSize(*node, key_names, sizes)) && function_key_set->contains(node);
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

    /// Otherwise a reader shared with where would stop the rewrite there too. The copy replaces only the filters,
    /// which are not walked above, so the readers stay the same nodes.
    if (!readers.empty() && (query_node.hasPrewhere() || query_node.hasWhere()))
        copyFiltersSharingNodes(query_node, /*keep_subqueries=*/ true);

    return readers;
}

}
