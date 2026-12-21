#include <Processors/QueryPlan/Optimizations/joinOrderPinned.h>

#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Processors/QueryPlan/Optimizations/Cascades/StatisticsBundle.h>
#include <Processors/QueryPlan/Optimizations/joinOrderAlgorithms.h>
#include <Processors/QueryPlan/Optimizations/joinOrderBitSet.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/joinOrderDP.h>
#include <Processors/QueryPlan/Optimizations/calculateStepContentHash.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Storages/IStorage.h>
#include <Storages/StorageSnapshot.h>
#include <Common/SipHash.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinOperator.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <algorithm>
#include <array>
#include <iterator>
#include <memory>
#include <ranges>
#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event JoinOrderPinsApplied;
    extern const Event JoinOrderPinsNotApplied;
    extern const Event JoinOrderImportedRelationsApplied;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// The join symbols of `EXPLAIN` (`joinTypePretty`); the longer ones first, so a symbol with a combining mark is read
/// whole.
constexpr std::array join_symbols{
    "⋉̸", "⋊̸", "⋈", "⟕", "⟖", "⟗", "⋉", "⋊", "×", "⟘", ","};

/// The most relations and the deepest nesting of parentheses of one order. The parser and the walks over the parsed tree
/// recurse once per level, so without a limit a long order could exhaust the stack; a join graph has far fewer relations.
constexpr size_t MAX_ORDER_SIZE = 1000;

struct OrderNode
{
    String name;
    std::unique_ptr<OrderNode> left;
    std::unique_ptr<OrderNode> right;
};

class OrderParser
{
public:
    explicit OrderParser(std::string_view text_) : text(text_) {}

    std::unique_ptr<OrderNode> parse()
    {
        auto result = parseJoin();
        skipSpaces();
        if (pos != text.size())
            fail("an unexpected character");
        return result;
    }

private:
    std::unique_ptr<OrderNode> parseJoin()
    {
        auto left = parseOperand();
        while (true)
        {
            skipSpaces();
            if (!tryReadSymbol())
                return left;
            auto node = std::make_unique<OrderNode>();
            node->left = std::move(left);
            node->right = parseOperand();
            left = std::move(node);
        }
    }

    std::unique_ptr<OrderNode> parseOperand()
    {
        skipSpaces();
        if (pos < text.size() && text[pos] == '(')
        {
            if (++depth > MAX_ORDER_SIZE)
                fail(fmt::format("more than {} nested parentheses", MAX_ORDER_SIZE));
            ++pos;
            auto inner = parseJoin();
            skipSpaces();
            if (pos >= text.size() || text[pos] != ')')
                fail("a missing ')'");
            ++pos;
            --depth;
            return inner;
        }
        const size_t start = pos;
        /// The name of a subquery is the tables that it reads, `{customer, date_dim}`, with spaces and commas inside.
        if (pos < text.size() && text[pos] == '{')
        {
            const size_t end = text.find('}', pos);
            if (end == std::string_view::npos)
                fail("a missing '}'");
            pos = end + 1;
        }
        while (pos < text.size() && !isSpace(text[pos]) && text[pos] != '(' && text[pos] != ')' && text[pos] != '['
               && !startsWithSymbol())
            ++pos;
        if (pos == start)
            fail("a missing relation name");
        if (++relations > MAX_ORDER_SIZE)
            fail(fmt::format("more than {} relations", MAX_ORDER_SIZE));
        auto leaf = std::make_unique<OrderNode>();
        leaf->name = String(text.substr(start, pos - start));
        /// The estimate that `EXPLAIN` prints after a name, `part[132000]`.
        if (pos < text.size() && text[pos] == '[')
        {
            const size_t end = text.find(']', pos);
            if (end == std::string_view::npos)
                fail("a missing ']'");
            pos = end + 1;
        }
        return leaf;
    }

    [[nodiscard]] bool startsWithSymbol() const
    {
        return std::ranges::any_of(join_symbols, [&](std::string_view symbol) { return text.substr(pos).starts_with(symbol); });
    }

    bool tryReadSymbol()
    {
        for (std::string_view symbol : join_symbols)
        {
            if (text.substr(pos).starts_with(symbol))
            {
                pos += symbol.size();
                return true;
            }
        }
        return false;
    }

    static bool isSpace(char c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r'; }

    void skipSpaces()
    {
        while (pos < text.size() && isSpace(text[pos]))
            ++pos;
    }

    [[noreturn]] void fail(std::string_view what) const
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse the join order '{}' of `{}`: {} at position {}",
            text, CascadesParams::JOIN_ORDER, what, pos);
    }

    std::string_view text;
    size_t pos = 0;
    size_t depth = 0;
    size_t relations = 0;
};

void collectNames(const OrderNode & node, VectorWithMemoryTracking<String> & names)
{
    if (!node.left)
    {
        names.push_back(node.name);
        return;
    }
    collectNames(*node.left, names);
    collectNames(*node.right, names);
}

String relationName(const QueryGraph & query_graph, size_t relation)
{
    const auto & name = query_graph.relation_stats[relation].table_name;
    return name.empty() ? fmt::format("R{}", relation) : name;
}

/// The sorted names of the tables of a relation: its own name, or for a relation that is a join made by another join
/// graph of the query (a large query is split into several graphs), the names in its chain.
VectorWithMemoryTracking<String> leafNames(const QueryGraph & query_graph, size_t relation)
{
    VectorWithMemoryTracking<String> names;
    const auto & stats = query_graph.relation_stats[relation];
    if (stats.composite)
        collectNames(*OrderParser(stats.table_name).parse(), names);
    else
        names.push_back(relationName(query_graph, relation));
    std::ranges::sort(names);
    return names;
}

VectorWithMemoryTracking<String> leafNames(const OrderNode & node)
{
    VectorWithMemoryTracking<String> names;
    collectNames(node, names);
    std::ranges::sort(names);
    return names;
}

/// The column name without the table prefix of the query: `__table6.c_customer_sk` -> `c_customer_sk`.
String unqualifiedColumnName(const String & name)
{
    const size_t dot = name.find('.');
    return name.starts_with("__table") && dot != String::npos ? name.substr(dot + 1) : name;
}

/// The imported statistics under the column names of the local relation. Copies of one table in a query (the arms of
/// `INTERSECT`, a CTE used twice) have the same content but other prefixes, so a copy can take another copy's estimate.
UnorderedMapWithMemoryTracking<String, ColumnStats> toLocalColumnNames(
    const UnorderedMapWithMemoryTracking<String, ColumnStats> & imported, const UnorderedMapWithMemoryTracking<String, ColumnStats> & local)
{
    UnorderedMapWithMemoryTracking<String, String> local_names;
    for (const auto & [name, _] : local)
        local_names.emplace(unqualifiedColumnName(name), name);
    UnorderedMapWithMemoryTracking<String, ColumnStats> result;
    for (const auto & [name, column] : imported)
    {
        const auto it = local_names.find(unqualifiedColumnName(name));
        result.emplace(it == local_names.end() ? name : it->second, column);
    }
    return result;
}

[[noreturn]] void failToJoin(
    const QueryGraph & query_graph, const BitSet & left, const BitSet & right, std::string_view order_text, std::string_view reason)
{
    auto names = [&](const BitSet & relations)
    {
        VectorWithMemoryTracking<String> result;
        for (size_t relation = 0; relation < query_graph.relation_stats.size(); ++relation)
            if (relations.test(relation))
                result.push_back(relationName(query_graph, relation));
        return fmt::format("{}", fmt::join(result, ", "));
    };
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot join ({}) with ({}) in the join order '{}' of `{}`: {}",
        names(left), names(right), order_text, CascadesParams::JOIN_ORDER, reason);
}

String leafKey(const VectorWithMemoryTracking<String> & names)
{
    return fmt::format("{}", fmt::join(names, "\n"));
}

/// Whether every relation of the graph (its tables) is a subtree of the order: then the order can be built from them.
bool hasRelationsAsSubtrees(const OrderNode & node, const UnorderedMapWithMemoryTracking<String, size_t> & relation_of_leaves)
{
    if (relation_of_leaves.contains(leafKey(leafNames(node))))
        return true;
    return node.left && hasRelationsAsSubtrees(*node.left, relation_of_leaves) && hasRelationsAsSubtrees(*node.right, relation_of_leaves);
}

/// The subtree of the order with exactly these tables, or null.
const OrderNode * findSubtree(const OrderNode & node, const VectorWithMemoryTracking<String> & names)
{
    const auto own = leafNames(node);
    if (own == names)
        return &node;
    if (!node.left || !std::ranges::includes(own, names))
        return nullptr;
    if (const auto * found = findSubtree(*node.left, names))
        return found;
    return findSubtree(*node.right, names);
}

class PinnedOrderBuilder
{
public:
    PinnedOrderBuilder(QueryGraph & query_graph_, const UnorderedMapWithMemoryTracking<String, size_t> & relation_of_leaves_, std::string_view order_text_)
        : query_graph(query_graph_), relation_of_leaves(relation_of_leaves_), order_text(order_text_)
    {
    }

    /// A subtree with the tables of a relation of the graph is that relation.
    DPJoinEntryPtr build(const OrderNode & node)
    {
        if (auto it = relation_of_leaves.find(leafKey(leafNames(node))); it != relation_of_leaves.end())
        {
            const auto & stats = query_graph.relation_stats[it->second];
            return std::make_shared<DPJoinEntry>(it->second, stats.estimated_rows, stats.column_stats);
        }
        if (!node.left)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot force the join order '{}' of `{}`: '{}' is inside a relation of the join graph that the order splits",
                order_text, CascadesParams::JOIN_ORDER, node.name);

        auto left = build(*node.left);
        auto right = build(*node.right);
        if (areIntersecting(left->relations, right->relations))
            fail(*left, *right, "the order names a relation twice; give the tables aliases");
        auto join_kind = isValidJoinOrder(query_graph, left->relations, right->relations);
        if (!join_kind)
            fail(*left, *right, "the joins of the query do not allow this order");

        /// As the greedy algorithm joins a pair (`joinOrderGreedy.cpp`).
        auto edges = getApplicableExpressions(query_graph, left->relations, right->relations);
        const bool transitively_connected = query_graph.areTransitivelyConnected(left->relations, right->relations);
        /// Without a condition between them the pair becomes a cross join below, as in the greedy algorithm: inner and
        /// cross joins can be reordered freely, a condition is applied at the join where its tables meet.

        auto selectivity = computeSelectivity(query_graph, dp_table, expression_selectivity, edges, left->relations, right->relations);
        const auto cost = computeJoinCost(left, right, selectivity);
        if (join_kind == JoinKind::Inner && edges.empty() && !transitively_connected)
            join_kind = JoinKind::Cross;
        const auto cardinality = estimateJoinCardinality(left, right, selectivity, *join_kind);

        JoinOperator join_operator(*join_kind, JoinStrictness::All, JoinLocality::Unspecified);
        const bool is_inner_step = isInner(*join_kind) || isCrossOrComma(*join_kind);
        for (const auto * edge : edges)
        {
            if (is_inner_step || query_graph.outer_join_conditions.contains(*edge))
                join_operator.expression.push_back(*edge);
            else
                join_operator.residual_filter.push_back(*edge);
        }

        auto entry = std::make_shared<DPJoinEntry>(left, right, cost, selectivity.reported_value, cardinality, std::move(join_operator));
        entry->selectivity_assumes_unique_key = selectivity.assumesUniqueKey();
        dp_table[entry->relations] = entry;
        /// A predicate is applied by one join only.
        for (auto * edge : edges)
            *edge = nullptr;
        return entry;
    }

private:
    [[noreturn]] void fail(const DPJoinEntry & left, const DPJoinEntry & right, std::string_view reason) const
    {
        failToJoin(query_graph, left.relations, right.relations, order_text, reason);
    }

    QueryGraph & query_graph;
    const UnorderedMapWithMemoryTracking<String, size_t> & relation_of_leaves;
    std::string_view order_text;
    PlanMemo dp_table;
    SelectivityCache expression_selectivity;
};

}

namespace
{

/// The tables that the plan of a relation reads, `{customer, date_dim}`; empty if it reads none.
String readTablesName(const QueryPlan::Node & node)
{
    SetWithMemoryTracking<String> tables;
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{&node};
    while (!stack.empty())
    {
        const auto * current = stack.back();
        stack.pop_back();
        if (const auto * source = dynamic_cast<const SourceStepWithFilter *>(current->step.get()); source && source->getStorageSnapshot())
            tables.insert(source->getStorageSnapshot()->storage.getStorageID().getTableName());
        stack.insert(stack.end(), current->children.begin(), current->children.end());
    }
    return tables.empty() ? String{} : fmt::format("{{{}}}", fmt::join(tables, ", "));
}

}

void nameRelations(VectorWithMemoryTracking<RelationStats> & relation_stats, const VectorWithMemoryTracking<QueryPlan::Node *> & inputs)
{
    for (size_t relation = 0; relation < relation_stats.size(); ++relation)
    {
        auto & name = relation_stats[relation].table_name;
        if (name.empty() && relation < inputs.size())
            name = readTablesName(*inputs[relation]);
        if (name.empty())
            name = fmt::format("R{}", relation);
    }

    UnorderedMapWithMemoryTracking<String, size_t> count_of_name;
    for (const auto & stats : relation_stats)
        if (!stats.composite)
            ++count_of_name[stats.table_name];
    UnorderedMapWithMemoryTracking<String, size_t> position_of_name;
    for (auto & stats : relation_stats)
        if (!stats.composite && count_of_name[stats.table_name] > 1)
            stats.table_name = fmt::format("{}#{}", stats.table_name, ++position_of_name[stats.table_name]);
}

namespace
{

UInt64 relationContentHash(const QueryPlan::Node & node, const QueryFoldedConstantsCache * folded_constants)
{
    SipHash hash;
    hash.update(QueryPlanOptimizations::calculateStepContentHash(*node.step, folded_constants));
    hash.update(node.children.size());
    for (const auto * child : node.children)
        hash.update(relationContentHash(*child, folded_constants));
    return hash.get64();
}

}

VectorWithMemoryTracking<UInt64> relationContentHashes(
    const VectorWithMemoryTracking<QueryPlan::Node *> & inputs, const QueryPlanOptimizationSettings & optimization_settings)
{
    VectorWithMemoryTracking<UInt64> result;
    const auto context = CurrentThread::tryGetQueryContext();
    const bool exported = optimization_settings.cascades_choices_report && optimization_settings.cascades_choices_level >= 3;
    const bool imported = context && context->getQueryParameters().contains(CascadesParams::STATISTICS);
    if (!exported && !imported)
        return result;
    for (const auto * input : inputs)
        result.push_back(relationContentHash(*input, optimization_settings.query_folded_constants.get()));
    return result;
}

void applyImportedRelationStatistics(QueryGraph & query_graph, const VectorWithMemoryTracking<UInt64> & relation_hashes)
{
    const auto context = CurrentThread::tryGetQueryContext();
    if (!context)
        return;
    const auto & query_parameters = context->getQueryParameters();
    const auto parameter = query_parameters.find(CascadesParams::STATISTICS);
    if (parameter == query_parameters.end())
        return;
    const auto imported = parseImportedStatistics(parameter->second);

    size_t applied = 0;
    for (const auto & relation : imported.relations)
    {
        for (size_t index = 0; index < query_graph.relation_stats.size(); ++index)
        {
            auto & stats = query_graph.relation_stats[index];
            if (stats.composite || index >= relation_hashes.size() || relation_hashes[index] != relation.hash
                || relationName(query_graph, index) != relation.stats.table_name)
                continue;
            stats.estimated_rows = relation.stats.estimated_rows;
            stats.column_stats = toLocalColumnNames(relation.stats.column_stats, stats.column_stats);
            stats.source = relation.stats.source;
            stats.imprecise_estimate = relation.stats.imprecise_estimate;
            stats.rows_exact = relation.stats.rows_exact;
            stats.estimate_assumes_unique_key = relation.stats.estimate_assumes_unique_key;
            ++applied;
        }
    }
    if (applied)
    {
        ProfileEvents::increment(ProfileEvents::JoinOrderImportedRelationsApplied, applied);
        LOG_DEBUG(getJoinOrderOptimizerLogger(), "Imported the estimates of {} of {} relations of the join graph", applied,
            query_graph.relation_stats.size());
    }
}

namespace
{

/// The relations of the subtree; adds the two sides of each join of the subtree to `joins`, the lowest first.
BitSet collectJoins(
    const QueryGraph & query_graph, const OrderNode & node, const UnorderedMapWithMemoryTracking<String, size_t> & relation_of_leaves,
    std::string_view order_text, VectorWithMemoryTracking<std::pair<BitSet, BitSet>> & joins)
{
    if (auto it = relation_of_leaves.find(leafKey(leafNames(node))); it != relation_of_leaves.end())
        return BitSet().set(it->second);
    if (!node.left)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot force the join order '{}' of `{}`: '{}' is inside a relation of the join graph that the order splits",
            order_text, CascadesParams::JOIN_ORDER, node.name);
    auto left = collectJoins(query_graph, *node.left, relation_of_leaves, order_text, joins);
    auto right = collectJoins(query_graph, *node.right, relation_of_leaves, order_text, joins);
    if (areIntersecting(left, right))
        failToJoin(query_graph, left, right, order_text, "the order names a relation twice; give the tables aliases");
    joins.emplace_back(left, right);
    return left | right;
}

/// A line of a bundle is a JSON object, so a key in double quotes follows `{`. An order can also start with `{`, the name
/// of a subquery without an alias, `{customer, date_dim}`, but such a name never starts with a quote.
bool isBundleLine(std::string_view line)
{
    if (!line.starts_with('{'))
        return false;
    const size_t next = line.find_first_not_of(" \t\r", 1);
    return next != std::string_view::npos && line[next] == '"';
}

/// The orders of the value of `_internal_join_order`: one per line or separated by `;`, and a line of a bundle of
/// `EXPLAIN cascades_choices = 3` (a JSON object) gives its `join_orders`.
VectorWithMemoryTracking<String> parsePinnedJoinOrders(std::string_view value)
{
    VectorWithMemoryTracking<String> orders;
    while (!value.empty())
    {
        const size_t end = value.find('\n');
        const std::string_view line = value.substr(0, end);
        value = end == std::string_view::npos ? std::string_view{} : value.substr(end + 1);
        const size_t start = line.find_first_not_of(" \t\r");
        if (start == std::string_view::npos)
            continue;
        if (isBundleLine(line.substr(start)))
        {
            try
            {
                Poco::JSON::Parser parser;
                const auto bundle = parser.parse(String(line)).extract<Poco::JSON::Object::Ptr>();
                const auto join_orders = bundle->getArray("join_orders");
                for (size_t i = 0; join_orders && i < join_orders->size(); ++i)
                    orders.push_back(join_orders->getElement<String>(static_cast<unsigned>(i)));
            }
            catch (const Poco::Exception & e)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse a bundle line of `{}`: {}", CascadesParams::JOIN_ORDER,
                    e.displayText());
            }
            continue;
        }
        for (std::string_view rest = line; !rest.empty();)
        {
            const size_t separator = rest.find(';');
            const std::string_view order = rest.substr(0, separator);
            rest = separator == std::string_view::npos ? std::string_view{} : rest.substr(separator + 1);
            if (!std::ranges::all_of(order, [](char c) { return c == ' ' || c == '\t' || c == '\r'; }))
                orders.emplace_back(order);
        }
    }
    return orders;
}

/// A graph with outer, semi or anti joins that only DPsub with the conflict detector may reorder: DPsub builds only the
/// joins of the order, and the conflict detector checks each of them and gives its kind.
DPJoinEntryPtr solveWithConflictDetector(
    QueryGraph & query_graph, const OrderNode & order, const UnorderedMapWithMemoryTracking<String, size_t> & relation_of_leaves,
    std::string_view order_text)
{
    if (query_graph.relation_stats.size() > DPSUB_MAX_RELATIONS)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot force the join order '{}' of `{}`: the join graph has outer, semi or anti joins and more than {} relations",
            order_text, CascadesParams::JOIN_ORDER, DPSUB_MAX_RELATIONS);
    ForcedJoinTree tree;
    collectJoins(query_graph, order, relation_of_leaves, order_text, tree.joins);
    if (auto result = solveDPSubJoinOrder(query_graph, &tree))
        return result;
    if (!tree.refused_join)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot force the join order '{}' of `{}`: the join order search could not build it",
            order_text, CascadesParams::JOIN_ORDER);
    const auto & [left, right] = tree.joins[*tree.refused_join];
    failToJoin(query_graph, left, right, order_text, tree.refused_by_join_kinds
        ? "the outer, semi or anti joins of the query do not allow this join here"
        : "no join condition can be applied between them here, and a graph with outer, semi or anti joins cannot have a cross join forced");
}

}

DPJoinEntryPtr tryBuildPinnedJoinOrder(QueryGraph & query_graph)
{
    const auto context = CurrentThread::tryGetQueryContext();
    if (!context)
        return nullptr;
    const auto & query_parameters = context->getQueryParameters();
    const auto parameter = query_parameters.find(CascadesParams::JOIN_ORDER);
    if (parameter == query_parameters.end())
        return nullptr;

    /// An order names a relation by its tables, so two relations with the same tables cannot be told apart. A table can
    /// still be both a relation and a table inside another relation that a lower graph joined.
    UnorderedMapWithMemoryTracking<String, size_t> relation_of_leaves;
    VectorWithMemoryTracking<String> graph_leaves;
    bool relations_repeat = false;
    for (size_t relation = 0; relation < query_graph.relation_stats.size(); ++relation)
    {
        auto leaves = leafNames(query_graph, relation);
        relations_repeat |= !relation_of_leaves.emplace(leafKey(leaves), relation).second;
        std::ranges::move(leaves, std::back_inserter(graph_leaves));
    }
    std::ranges::sort(graph_leaves);

    /// Whether an order names all tables of the graph: then it was meant for the graph, and the graph without an order is
    /// worth a warning.
    bool graph_is_named = false;
    for (const auto & order_text : parsePinnedJoinOrders(parameter->second))
    {
        /// The order can name a larger join than this graph (the query split it): take its part with these tables.
        const auto order = OrderParser(order_text).parse();
        graph_is_named |= std::ranges::includes(leafNames(*order), graph_leaves);
        /// Copies of a CTE make graphs with the same tables; an order of another copy can group them otherwise.
        const OrderNode * subtree = findSubtree(*order, graph_leaves);
        if (!subtree || !hasRelationsAsSubtrees(*subtree, relation_of_leaves))
            continue;

        if (relations_repeat)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot force the join order '{}' of `{}`: two relations of the join graph have the same tables; give them aliases",
                order_text, CascadesParams::JOIN_ORDER);
        if (query_graph.requires_conflict_detector)
        {
            auto result = solveWithConflictDetector(query_graph, *subtree, relation_of_leaves, order_text);
            ProfileEvents::increment(ProfileEvents::JoinOrderPinsApplied);
            LOG_DEBUG(getJoinOrderOptimizerLogger(), "Join order from `{}` with the conflict detector: {}", CascadesParams::JOIN_ORDER,
                order_text);
            return result;
        }

        auto result = PinnedOrderBuilder(query_graph, relation_of_leaves, order_text).build(*subtree);
        auto not_applied = std::views::filter(query_graph.edges, [](const auto & edge) { return bool(edge); });
        if (!not_applied.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The join order '{}' of `{}` leaves join conditions unapplied: [{}]",
                order_text, CascadesParams::JOIN_ORDER,
                fmt::join(not_applied | std::views::take(5) | std::views::transform(&JoinActionRef::dump), ", "));
        ProfileEvents::increment(ProfileEvents::JoinOrderPinsApplied);
        LOG_DEBUG(getJoinOrderOptimizerLogger(), "Join order from `{}`: {}", CascadesParams::JOIN_ORDER, order_text);
        return result;
    }
    if (graph_is_named)
    {
        ProfileEvents::increment(ProfileEvents::JoinOrderPinsNotApplied);
        VectorWithMemoryTracking<String> relations;
        for (size_t relation = 0; relation < query_graph.relation_stats.size(); ++relation)
            relations.push_back(relationName(query_graph, relation));
        LOG_WARNING(getJoinOrderOptimizerLogger(),
            "No order of `{}` can be built from the join graph of the relations [{}], although an order names all of its "
            "tables: the tables of the graph must be one part of the order, and each relation one part of that. The search "
            "chooses the order of this graph",
            CascadesParams::JOIN_ORDER, fmt::join(relations, "], ["));
    }
    return nullptr;
}

}
