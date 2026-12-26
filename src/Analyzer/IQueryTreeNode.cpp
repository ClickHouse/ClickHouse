#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/IQueryTreeNode.h>

#include <optional>
#include <typeinfo>
#include <unordered_map>
#include <map>
#include <functional>

#include <Common/CurrentThread.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <Parsers/ASTWithAlias.h>
#include <Parsers/IAST.h>

#include <boost/functional/hash.hpp>

namespace ProfileEvents
{
    extern const Event QueryTreeHashedNodes;
}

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

IQueryTreeNode::IQueryTreeNode(QueryTreeNodeType node_type, size_t children_size)
    : QueryTreeNodeBase(node_type)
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

/** The correspondence between the column sources of two compared trees.
  *
  * Column sources are compared by content, and they are not necessary part of the compared trees.
  * The correspondence must be a bijection: if a column source of one tree was paired with a column source
  * of the other tree, every other reference to one of them must be paired with the same counterpart.
  * Otherwise `f(a.x, a.x)` is equal to `f(a.x, b.x)` when `a` and `b` have the same content.
  * A column source can be paired with itself, when the two trees refer to the same table expression.
  *
  * This is also what `getTreeHash` does: it hashes the content of a column source on the first reference
  * and the identifier of the column source on the subsequent references.
  */
class ColumnSourcesBijection
{
public:
    enum class AddResult : uint8_t
    {
        /// The pair is new, and it does not contradict the bijection.
        Added,
        /// The pair is already known.
        Exists,
        /// One of the column sources is already paired with a different one.
        Conflict,
    };

    AddResult add(const IQueryTreeNode * lhs_source, const IQueryTreeNode * rhs_source)
    {
        auto [lhs_it, lhs_inserted] = lhs_to_rhs.emplace(lhs_source, rhs_source);
        auto [rhs_it, rhs_inserted] = rhs_to_lhs.emplace(rhs_source, lhs_source);

        if (lhs_it->second != rhs_source || rhs_it->second != lhs_source)
            return AddResult::Conflict;

        if (lhs_source != rhs_source)
            is_identity = false;

        return lhs_inserted ? AddResult::Added : AddResult::Exists;
    }

    /// Every column source is paired with itself.
    [[nodiscard]] bool isIdentity() const { return is_identity; }

private:
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, const IQueryTreeNode *> lhs_to_rhs;
    UnorderedMapWithMemoryTracking<const IQueryTreeNode *, const IQueryTreeNode *> rhs_to_lhs;
    bool is_identity = true;
};

/** The table expressions that are parts of two compared trees: the tables and the subqueries of a subquery
  * that is used as an expression, and the arguments of a lambda.
  *
  * Such a table expression corresponds to the table expression at the same position of the other tree,
  * and the columns that refer to it must agree with this. Otherwise, the subqueries
  * `SELECT l.x FROM t AS l JOIN t AS r` and `SELECT r.x FROM t AS l JOIN t AS r` are equal without
  * the comparison of aliases: the column sources `l` of the first one and `r` of the second one
  * have the same content.
  *
  * A node can be used in several places of a tree, so a table expression can be at several positions.
  * So this is a set of pairs, and not a bijection: `f(a, a)`, where the two arguments are one node with a lambda,
  * is equal to `f(b, c)`, where `b` and `c` are different nodes that are equal to `a`.
  */
class TableExpressionsAtSamePositions
{
public:
    void add(const IQueryTreeNode * lhs_table_expression, const IQueryTreeNode * rhs_table_expression)
    {
        if (!pairs.emplace(lhs_table_expression, rhs_table_expression).second)
            return;

        lhs_table_expressions.emplace(lhs_table_expression);
        rhs_table_expressions.emplace(rhs_table_expression);
    }

    /// Whether one of the two column sources is a table expression inside of its tree,
    /// and the other one is not the table expression at the same position.
    [[nodiscard]] bool contradicts(const IQueryTreeNode * lhs_source, const IQueryTreeNode * rhs_source) const
    {
        if (!lhs_table_expressions.contains(lhs_source) && !rhs_table_expressions.contains(rhs_source))
            return false;

        return !pairs.contains(std::make_pair(lhs_source, rhs_source));
    }

    /// Whether the column source is a table expression inside of one of the trees.
    [[nodiscard]] bool contains(const IQueryTreeNode * lhs_source, const IQueryTreeNode * rhs_source) const
    {
        return lhs_table_expressions.contains(lhs_source) || rhs_table_expressions.contains(rhs_source);
    }

private:
    std::unordered_set<NodePair, NodePairHash> pairs;
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> lhs_table_expressions;
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> rhs_table_expressions;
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
    return isEqualWithColumnSources(rhs, compare_options, ColumnSourcesComparison::ByContent);
}

bool IQueryTreeNode::isEqualLocal(const IQueryTreeNode & rhs, CompareOptions compare_options) const
{
    return isEqualWithColumnSources(rhs, compare_options, ColumnSourcesComparison::ByIdentity);
}

bool IQueryTreeNode::isEqualWithColumnSources(
    const IQueryTreeNode & rhs, CompareOptions compare_options, ColumnSourcesComparison column_sources_comparison) const
{
    if (this == &rhs)
        return true;

    std::vector<NodePair> nodes_to_process;
    std::unordered_set<NodePair, NodePairHash> equals_pairs;

    ColumnSourcesBijection column_sources;

    /** A node that is shared between the two trees is not traversed, because it is equal to itself.
      * But every column source that is referenced from a shared node is paired with itself,
      * and this must not contradict the bijection: `f(a.x, a.x)` is not equal to `f(a.x, b.x)`
      * also when the first argument is the same node in both trees.
      * This is checked after the traversal, and only if some column source was paired with a different one.
      * It is not so in the usual case, when the compared expressions refer to the same table expressions.
      */
    VectorWithMemoryTracking<const IQueryTreeNode *> shared_nodes;

    TableExpressionsAtSamePositions table_expressions;

    /// The pairs of column sources of the compared columns. They are checked against `table_expressions`
    /// after the traversal, when all the table expressions of the trees are known.
    std::unordered_set<NodePair, NodePairHash> column_source_pairs;

    /// The two nodes are the roots, or children at the same position.
    auto add_nodes_at_same_position = [&](const IQueryTreeNode * lhs_node, const IQueryTreeNode * rhs_node)
    {
        if (lhs_node->asTableExpression() && rhs_node->asTableExpression())
            table_expressions.add(lhs_node, rhs_node);

        nodes_to_process.emplace_back(lhs_node, rhs_node);
    };

    add_nodes_at_same_position(this, &rhs);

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
            shared_nodes.push_back(lhs_node_to_compare);
            continue;
        }

        /// isEqualImpl implementations downcast rhs to their own exact class, so the gate must compare
        /// dynamic types: getNodeType is coarser, all column transformer kinds report TRANSFORMER.
        if (!typeidEquals(typeid(*lhs_node_to_compare), typeid(*rhs_node_to_compare)) ||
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
                add_nodes_at_same_position(lhs_child.get(), rhs_child.get());
        }

        if (const auto * lhs_column_node = lhs_node_to_compare->as<ColumnNode>())
        {
            const auto * rhs_column_node = rhs_node_to_compare->as<ColumnNode>();

            auto lhs_source = lhs_column_node->getColumnSourceOrNull();
            auto rhs_source = rhs_column_node->getColumnSourceOrNull();

            if (bool(lhs_source) != bool(rhs_source))
                return false;

            if (column_sources_comparison == ColumnSourcesComparison::ByIdentity)
            {
                if (!lhs_source)
                {
                    /// Both column sources are destroyed, or the columns have no source.
                    /// The weak pointers still identify the column sources.
                    const auto & lhs_weak_source = lhs_column_node->getColumnSourceWeak();
                    const auto & rhs_weak_source = rhs_column_node->getColumnSourceWeak();

                    if (lhs_weak_source.owner_before(rhs_weak_source) || rhs_weak_source.owner_before(lhs_weak_source))
                        return false;
                }
                else
                {
                    /// The comparison does not go from a column to its column source.
                    column_source_pairs.emplace(lhs_source.get(), rhs_source.get());
                }
            }
            else if (lhs_source && rhs_source)
            {
                column_source_pairs.emplace(lhs_source.get(), rhs_source.get());

                auto add_result = column_sources.add(lhs_source.get(), rhs_source.get());

                if (add_result == ColumnSourcesBijection::AddResult::Conflict)
                    return false;

                /// Compare the content of the column sources only once.
                if (add_result == ColumnSourcesBijection::AddResult::Added)
                    nodes_to_process.emplace_back(lhs_source.get(), rhs_source.get());
            }
        }

        equals_pairs.emplace(lhs_node_to_compare, rhs_node_to_compare);
    }

    for (const auto & [lhs_source, rhs_source] : column_source_pairs)
    {
        if (table_expressions.contradicts(lhs_source, rhs_source))
            return false;

        /// The column sources are outside of the trees, so they must be the same table expression.
        if (column_sources_comparison == ColumnSourcesComparison::ByIdentity
            && lhs_source != rhs_source
            && !table_expressions.contains(lhs_source, rhs_source))
            return false;
    }

    if (column_sources_comparison == ColumnSourcesComparison::ByIdentity || column_sources.isIdentity() || shared_nodes.empty())
        return true;

    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> visited_shared_nodes;

    while (!shared_nodes.empty())
    {
        const auto * shared_node = shared_nodes.back();
        shared_nodes.pop_back();

        if (!visited_shared_nodes.emplace(shared_node).second)
            continue;

        for (const auto & child : shared_node->children)
        {
            if (child)
                shared_nodes.push_back(child.get());
        }

        if (const auto * column_node = shared_node->as<ColumnNode>())
        {
            if (auto source = column_node->getColumnSourceOrNull())
            {
                /// A column source that is referenced from a shared node is paired with itself.
                if (column_sources.add(source.get(), source.get()) == ColumnSourcesBijection::AddResult::Conflict)
                    return false;

                shared_nodes.push_back(source.get());
            }
        }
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
    return getTreeHashWithColumnSources(compare_options, ColumnSourcesComparison::ByContent);
}

IQueryTreeNode::Hash IQueryTreeNode::getTreeHashLocal(CompareOptions compare_options) const
{
    return getTreeHashWithColumnSources(compare_options, ColumnSourcesComparison::ByIdentity);
}

IQueryTreeNode::Hash IQueryTreeNode::getTreeHashWithColumnSources(
    CompareOptions compare_options, ColumnSourcesComparison column_sources_comparison) const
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
    size_t & hashed_nodes = getTreeHashWorkCounter();
    const size_t hashed_nodes_before = hashed_nodes;

    /// Analysis passes hash trees in per-key loops, so a long analysis observes query cancellation here.
    static constexpr size_t cancellation_check_period = 1 << 16;

    /// A constant has no children and only `convertToNullable` changes its value, so its hash without the alias is computed once.
    const auto * constant_node = as<ConstantNode>();
    const bool use_constant_hash_cache = constant_node && !(compare_options.compare_aliases && !alias.empty());
    if (use_constant_hash_cache && constant_node->cached_tree_hash)
    {
        /// Counts as one hashed node, as without the cache.
        if (++hashed_nodes % cancellation_check_period == 0)
            CurrentThread::checkIfNotCancelled();
        ProfileEvents::increment(ProfileEvents::QueryTreeHashedNodes);
        return *constant_node->cached_tree_hash;
    }

    HashState hash_state;

    std::unordered_map<const IQueryTreeNode *, size_t> weak_node_to_identifier;

    /// For the comparison of column sources by identity: the column sources of the columns of the tree
    /// in the order of the traversal, and the table expressions that are parts of the tree.
    PODArrayWithStackMemory<const IQueryTreeNode *, 64> column_sources;
    UnorderedSetWithMemoryTracking<const IQueryTreeNode *> table_expressions_in_tree;

    std::vector<std::pair<const IQueryTreeNode *, bool>> nodes_to_process;
    nodes_to_process.emplace_back(this, false);

    while (!nodes_to_process.empty())
    {
        const auto [node_to_process, is_weak_node] = nodes_to_process.back();
        nodes_to_process.pop_back();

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

        if (column_sources_comparison == ColumnSourcesComparison::ByIdentity && node_to_process->asTableExpression())
            table_expressions_in_tree.insert(node_to_process);

        const auto * column_node = node_to_process->as<ColumnNode>();
        if (!column_node)
            continue;

        auto source = column_node->getColumnSourceOrNull();
        if (!source)
            continue;

        if (column_sources_comparison == ColumnSourcesComparison::ByContent)
            nodes_to_process.emplace_back(source.get(), true);
        else
            column_sources.push_back(source.get());
    }

    /** With the comparison by identity, the content of the column sources is not hashed. Equal columns refer either
      * to column sources that are parts of the trees, at the same position, and these are hashed as children,
      * or to the same column source outside of the trees.
      *
      * Of a column source outside of the tree, only the alias is hashed. It tells apart the columns with the same name
      * of different table expressions: the aliases of the table expressions of a query are unique after the analysis.
      * Without it all such columns have the same hash, and a hash table of the columns `x` of a thousand
      * of joined tables is a single chain. It is the same column source for equal columns, so the alias is the same,
      * also when the aliases are not compared.
      */
    for (const auto * source : column_sources)
    {
        if (source->alias.empty() || table_expressions_in_tree.contains(source))
            continue;

        hash_state.update(source->alias.size());
        hash_state.update(source->alias);
    }

    ProfileEvents::increment(ProfileEvents::QueryTreeHashedNodes, hashed_nodes - hashed_nodes_before);

    auto tree_hash = getSipHash128AsPair(hash_state);
    if (use_constant_hash_cache)
        constant_node->cached_tree_hash = tree_hash;
    return tree_hash;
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

namespace
{

/// Child-index trie of the recorded restore positions. Kept local to the clone: a hit has one
/// constant slot and one table node in the common vector-query shape.
struct PathChangeTrie
{
    std::map<UInt32, std::unique_ptr<PathChangeTrie>> children;
    QueryTreeNodePtr replacement;   ///< Node that takes the place of the node at this path.
    QueryTreeNodePtr source;        ///< New column source for the node at this path.
};

}

QueryTreeNodePtr IQueryTreeNode::cloneWithPathChanges(
    const QueryTreeNodePtr & root,
    std::vector<PathReplacement> replacements)
{
    if (!root || replacements.empty())
        return root;

    PathChangeTrie trie;
    for (auto & replacement : replacements)
    {
        PathChangeTrie * node = &trie;
        for (UInt32 index : replacement.path)
        {
            auto & next = node->children[index];
            if (!next)
                next = std::make_unique<PathChangeTrie>();
            node = next.get();
        }
        if (replacement.is_source)
            node->source = std::move(replacement.node);
        else
            node->replacement = std::move(replacement.node);
    }

    std::function<QueryTreeNodePtr(const QueryTreeNodePtr &, const PathChangeTrie &)> rebuild =
        [&](const QueryTreeNodePtr & node, const PathChangeTrie & change) -> QueryTreeNodePtr
    {
        /// A replaced subtree is not traversed: replacements are leaves (a constant or a table
        /// node) and no recorded position sits below one.
        if (change.replacement)
            return change.replacement;

        auto clone = node->cloneImpl();
        clone->original_ast = node->original_ast;
        clone->setAlias(node->alias);
        clone->parenthesized = node->parenthesized;
        clone->children = node->children;

        if (change.source)
        {
            if (auto * column_node = clone->as<ColumnNode>())
            {
                column_node->setColumnSource(static_pointer_cast<ITableExpressionNode>(change.source));
                return clone;
            }
        }

        for (const auto & [index, child_change] : change.children)
        {
            if (index < clone->children.size() && clone->children[index])
                clone->children[index] = rebuild(clone->children[index], *child_change);
        }

        return clone;
    };

    return rebuild(root, trie);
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
