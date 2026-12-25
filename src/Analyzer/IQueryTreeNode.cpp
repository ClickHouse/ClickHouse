#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/IQueryTreeNode.h>

#include <typeinfo>
#include <unordered_map>

#include <Common/CurrentThread.h>
#include <Common/SipHash.h>
#include <Common/checkStackSize.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <Parsers/ASTWithAlias.h>
#include <Parsers/IAST.h>

#include <boost/functional/hash.hpp>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
}

/// Thread-local accumulator of nodes visited by getTreeHash (see definition below). Declared
/// here so the definition has a prototype; also forward-declared by LogicalExpressionOptimizerPass.
size_t & getTreeHashWorkCounter();

const char * toString(QueryTreeNodeType type)
{
    switch (type)
    {
        case QueryTreeNodeType::IDENTIFIER: return "IDENTIFIER";
        case QueryTreeNodeType::MATCHER: return "MATCHER";
        case QueryTreeNodeType::TRANSFORMER: return "TRANSFORMER";
        case QueryTreeNodeType::LIST: return "LIST";
        case QueryTreeNodeType::CONSTANT: return "CONSTANT";
        case QueryTreeNodeType::FUNCTION: return "FUNCTION";
        case QueryTreeNodeType::COLUMN: return "COLUMN";
        case QueryTreeNodeType::LAMBDA: return "LAMBDA";
        case QueryTreeNodeType::LAMBDA_ARGS: return "LAMBDA_ARGS";
        case QueryTreeNodeType::SORT: return "SORT";
        case QueryTreeNodeType::INTERPOLATE: return "INTERPOLATE";
        case QueryTreeNodeType::WINDOW: return "WINDOW";
        case QueryTreeNodeType::TABLE: return "TABLE";
        case QueryTreeNodeType::TABLE_FUNCTION: return "TABLE_FUNCTION";
        case QueryTreeNodeType::QUERY: return "QUERY";
        case QueryTreeNodeType::ARRAY_JOIN: return "ARRAY_JOIN";
        case QueryTreeNodeType::CROSS_JOIN: return "CROSS_JOIN";
        case QueryTreeNodeType::JOIN: return "JOIN";
        case QueryTreeNodeType::UNION: return "UNION";
    }
}

IQueryTreeNode::IQueryTreeNode(size_t children_size)
{
    children.resize(children_size);
}

namespace
{

using NodePair = std::pair<const IQueryTreeNode *, const IQueryTreeNode *>;

struct NodePairHash
{
    size_t operator()(const NodePair & node_pair) const
    {
        auto hash = std::hash<const IQueryTreeNode *>();

        size_t result = 0;
        boost::hash_combine(result, hash(node_pair.first));
        boost::hash_combine(result, hash(node_pair.second));

        return result;
    }
};

}

IQueryTreeNode::~IQueryTreeNode()
{
    /// Destroy a deep tree without recursion and without allocations. A child owned only by this node is not destroyed
    /// with its children: it goes to the `pending` list, which is linked through the last child of each node.
    /// The source expression of a constant is not its child, so it takes the place of the constant.
    QueryTreeNodePtr pending;
    QueryTreeNodePtr current_owner;
    QueryTreeNodes * current = &children;

    while (true)
    {
        while (!current->empty())
        {
            QueryTreeNodePtr child = std::move(current->back());
            current->pop_back();

            if (!child || child.use_count() != 1)
                continue;

            if (auto * constant = child->as<ConstantNode>(); constant && constant->hasSourceExpression())
            {
                current->push_back(std::move(constant->getSourceExpression()));
                continue;
            }

            if (child->children.empty())
                continue;

            /// Takes the place of `child`, so it does not allocate.
            current->push_back(std::move(child->children.back()));
            child->children.back() = std::move(pending);
            pending = std::move(child);
        }

        if (!pending)
            break;

        current_owner = std::move(pending);
        pending = std::move(current_owner->children.back());
        current_owner->children.pop_back();
        current = &current_owner->children;
    }
}

bool IQueryTreeNode::isEqual(const IQueryTreeNode & rhs, CompareOptions compare_options) const
{
    if (this == &rhs)
        return true;

    std::vector<NodePair> nodes_to_process;
    std::unordered_set<NodePair, NodePairHash> equals_pairs;

    nodes_to_process.emplace_back(this, &rhs);

    while (!nodes_to_process.empty())
    {
        auto nodes_to_compare = nodes_to_process.back();
        nodes_to_process.pop_back();

        const auto * lhs_node_to_compare = nodes_to_compare.first;
        const auto * rhs_node_to_compare = nodes_to_compare.second;

        chassert(lhs_node_to_compare);
        chassert(rhs_node_to_compare);

        if (equals_pairs.contains(std::make_pair(lhs_node_to_compare, rhs_node_to_compare)))
            continue;

        if (lhs_node_to_compare == rhs_node_to_compare)
        {
            equals_pairs.emplace(lhs_node_to_compare, rhs_node_to_compare);
            continue;
        }

        /// isEqualImpl implementations downcast rhs to their own exact class, so the gate must compare
        /// dynamic types: getNodeType is coarser, all column transformer kinds report TRANSFORMER.
        if (typeid(*lhs_node_to_compare) != typeid(*rhs_node_to_compare) ||
            !lhs_node_to_compare->isEqualImpl(*rhs_node_to_compare, compare_options))
            return false;

        if (compare_options.compare_aliases && lhs_node_to_compare->alias != rhs_node_to_compare->alias)
            return false;

        const auto & lhs_children = lhs_node_to_compare->children;
        const auto & rhs_children = rhs_node_to_compare->children;

        size_t lhs_children_size = lhs_children.size();
        if (lhs_children_size != rhs_children.size())
            return false;

        for (size_t i = 0; i < lhs_children_size; ++i)
        {
            const auto & lhs_child = lhs_children[i];
            const auto & rhs_child = rhs_children[i];

            if (bool(lhs_child) != bool(rhs_child))
                return false;

            if (lhs_child && rhs_child)
                nodes_to_process.emplace_back(lhs_child.get(), rhs_child.get());
        }

        if (const auto * lhs_column_node = lhs_node_to_compare->as<ColumnNode>())
        {
            const auto * rhs_column_node = rhs_node_to_compare->as<ColumnNode>();

            auto lhs_source = lhs_column_node->getColumnSourceOrNull();
            auto rhs_source = rhs_column_node->getColumnSourceOrNull();

            if (bool(lhs_source) != bool(rhs_source))
                return false;

            if (lhs_source && rhs_source)
                nodes_to_process.emplace_back(lhs_source.get(), rhs_source.get());
        }

        equals_pairs.emplace(lhs_node_to_compare, rhs_node_to_compare);
    }

    return true;
}

size_t & getTreeHashWorkCounter()
{
    /// Thread-local accumulator of the number of nodes visited by getTreeHash. It lets a pass
    /// that hashes many subtrees (e.g. optimize_and_compare_chain) bound its own work directly,
    /// without separately measuring tree sizes -- it watches this counter and backs off once it
    /// grows too much. getTreeHash also checks for query cancellation every 65536 visited nodes.
    static thread_local size_t counter = 0;
    return counter;
}

IQueryTreeNode::Hash IQueryTreeNode::getTreeHash(CompareOptions compare_options) const
{
    /** Compute tree hash with this node as root.
      *
      * Some nodes can contain weak pointers to other nodes. Such weak nodes are not necessary
      * part of tree that we try to hash, but we need to update hash state with their content.
      *
      * Algorithm
      * For each node in tree we update hash state with their content.
      * For weak nodes there is special handling. If we visit weak node first time we update hash state with weak node content and register
      * identifier for this node, for subsequent visits of this weak node we hash weak node identifier instead of content.
      */
    HashState hash_state;
    size_t & hashed_nodes = getTreeHashWorkCounter();

    std::unordered_map<const IQueryTreeNode *, size_t> weak_node_to_identifier;

    std::vector<std::pair<const IQueryTreeNode *, bool>> nodes_to_process;
    nodes_to_process.emplace_back(this, false);

    while (!nodes_to_process.empty())
    {
        const auto [node_to_process, is_weak_node] = nodes_to_process.back();
        nodes_to_process.pop_back();

        /// Analysis passes hash trees in per-key loops, so a long analysis observes query cancellation here.
        static constexpr size_t cancellation_check_period = 1 << 16;
        if (++hashed_nodes % cancellation_check_period == 0)
            CurrentThread::checkIfNotCancelled();

        if (is_weak_node)
        {
            auto node_identifier_it = weak_node_to_identifier.find(node_to_process);
            if (node_identifier_it != weak_node_to_identifier.end())
            {
                hash_state.update(node_identifier_it->second);
                continue;
            }

            weak_node_to_identifier.emplace(node_to_process, weak_node_to_identifier.size());
        }

        hash_state.update(static_cast<size_t>(node_to_process->getNodeType()));
        if (compare_options.compare_aliases && !node_to_process->alias.empty())
        {
            hash_state.update(node_to_process->alias.size());
            hash_state.update(node_to_process->alias);
        }

        node_to_process->updateTreeHashImpl(hash_state, compare_options);

        hash_state.update(node_to_process->children.size());

        for (const auto & node_to_process_child : node_to_process->children)
        {
            if (!node_to_process_child)
                continue;

            nodes_to_process.emplace_back(node_to_process_child.get(), false);
        }

        if (const auto * column_node = node_to_process->as<ColumnNode>())
        {
            if (auto source = column_node->getColumnSourceOrNull())
                nodes_to_process.emplace_back(source.get(), true);
        }
    }

    return getSipHash128AsPair(hash_state);
}

QueryTreeNodePtr IQueryTreeNode::clone() const
{
    return cloneAndReplace({});
}

QueryTreeNodePtr IQueryTreeNode::cloneAndReplace(const ReplacementMap & replacement_map) const
{
    /** Clone tree with this node as root.
      *
      * Algorithm
      * For each node we clone state and also create mapping old pointer to new pointer.
      * For each cloned node we update weak pointers array.
      *
      * After that we can update pointer in weak pointers array using old pointer to new pointer mapping.
      */
    std::unordered_map<const IQueryTreeNode *, QueryTreeNodePtr> old_pointer_to_new_pointer;
    std::vector<ColumnNode *> column_nodes_to_update_after_clone;

    QueryTreeNodePtr result_cloned_node_place;

    std::vector<std::pair<const IQueryTreeNode *, QueryTreeNodePtr *>> nodes_to_clone;
    nodes_to_clone.emplace_back(this, &result_cloned_node_place);

    while (!nodes_to_clone.empty())
    {
        const auto [node_to_clone, place_for_cloned_node] = nodes_to_clone.back();
        nodes_to_clone.pop_back();

        auto already_cloned_node_it = old_pointer_to_new_pointer.find(node_to_clone);
        if (already_cloned_node_it != old_pointer_to_new_pointer.end())
        {
            *place_for_cloned_node = already_cloned_node_it->second;
            continue;
        }

        if (const auto * table_expression = node_to_clone->asTableExpression())
        {
            auto it = replacement_map.find(table_expression);
            if (it != replacement_map.end())
            {
                *place_for_cloned_node = it->second;
                continue;
            }
        }

        auto node_clone = node_to_clone->cloneImpl();
        *place_for_cloned_node = node_clone;
        old_pointer_to_new_pointer.emplace(node_to_clone, node_clone);

        node_clone->original_ast = node_to_clone->original_ast;
        node_clone->setAlias(node_to_clone->alias);
        node_clone->parenthesized = node_to_clone->parenthesized;
        node_clone->children = node_to_clone->children;

        for (auto & child : node_clone->children)
        {
            if (!child)
                continue;

            nodes_to_clone.emplace_back(child.get(), &child);
        }

        if (auto * column_node = node_clone->as<ColumnNode>())
            column_nodes_to_update_after_clone.emplace_back(column_node);
    }

    /** Ensure all replacement_map entries are in old_pointer_to_new_pointer.
      * When a node is replaced, its children are not traversed and thus not added
      * to old_pointer_to_new_pointer. If those children are also in the replacement_map
      * (e.g., inner column sources of an ARRAY_JOIN being replaced), their entries
      * must be available for weak pointer updates below.
      */
    for (const auto & [old_ptr, new_ptr] : replacement_map)
        old_pointer_to_new_pointer.emplace(old_ptr, new_ptr);

    /** Update weak pointers to new pointers if they were changed during clone.
      * To do this we check old pointer to new pointer map, if weak pointer
      * strong pointer exists as old pointer in map, reinitialize weak pointer with new pointer.
      */
    for (auto * column_node : column_nodes_to_update_after_clone)
    {
        auto source = column_node->getColumnSourceOrNull();
        if (!source)
            continue;

        auto it = old_pointer_to_new_pointer.find(source.get());

        /** If node had weak pointer to some other node and this node is not part of cloned subtree do not update weak pointer.
          * It will continue to point to previous location and it is expected.
          *
          * Example: SELECT id FROM test_table;
          * During analysis `id` is resolved as column node and `test_table` is column source.
          * If we clone `id` column, result column node weak source pointer will point to the same `test_table` column source.
          */
        if (it == old_pointer_to_new_pointer.end())
            continue;

        column_node->setColumnSource(static_pointer_cast<ITableExpressionNode>(it->second));
    }
    result_cloned_node_place->original_ast = original_ast;

    return result_cloned_node_place;
}

QueryTreeNodePtr IQueryTreeNode::cloneAndReplace(const TableExpressionNodePtr & node_to_replace, TableExpressionNodePtr replacement_node) const
{
    ReplacementMap replacement_map;
    replacement_map.emplace(node_to_replace.get(), std::move(replacement_node));

    return cloneAndReplace(replacement_map);
}

ASTPtr IQueryTreeNode::toAST(const ConvertToASTOptions & options) const
{
    checkStackSize();

    auto converted_node = toASTImpl(options);

    if (auto * /*ast_with_alias*/ _ = dynamic_cast<ASTWithAlias *>(converted_node.get()))
        converted_node->setAlias(alias);

    converted_node->setParenthesized(parenthesized);

    return converted_node;
}

String IQueryTreeNode::formatOriginalASTForErrorMessage() const
{
    if (!original_ast)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Original AST was not set");

    return original_ast->formatForErrorMessage();
}

String IQueryTreeNode::formatConvertedASTForErrorMessage() const
{
    return toAST()->formatForErrorMessage();
}

String IQueryTreeNode::dumpTree() const
{
    WriteBufferFromOwnString buffer;
    dumpTree(buffer);

    return buffer.str();
}

size_t IQueryTreeNode::FormatState::getNodeId(const IQueryTreeNode * node)
{
    auto [it, _] = node_to_id.emplace(node, node_to_id.size());
    return it->second;
}

void IQueryTreeNode::dumpTree(WriteBuffer & buffer) const
{
    FormatState state;
    dumpTreeImpl(buffer, state, 0);
}

}
