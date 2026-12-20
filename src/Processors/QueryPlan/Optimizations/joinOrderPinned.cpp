#include <Processors/QueryPlan/Optimizations/joinOrderPinned.h>

#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Processors/QueryPlan/Optimizations/Cascades/StatisticsBundle.h>
#include <Processors/QueryPlan/Optimizations/joinOrderAlgorithms.h>
#include <Processors/QueryPlan/Optimizations/joinOrderBitSet.h>
#include <Processors/QueryPlan/Optimizations/joinOrderDP.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinOperator.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <array>
#include <memory>
#include <ranges>
#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event JoinOrderPinsApplied;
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
            ++pos;
            auto inner = parseJoin();
            skipSpaces();
            if (pos >= text.size() || text[pos] != ')')
                fail("a missing ')'");
            ++pos;
            return inner;
        }
        const size_t start = pos;
        while (pos < text.size() && !isSpace(text[pos]) && text[pos] != '(' && text[pos] != ')' && text[pos] != '['
               && !startsWithSymbol())
            ++pos;
        if (pos == start)
            fail("a missing relation name");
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

    bool startsWithSymbol() const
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

class PinnedOrderBuilder
{
public:
    PinnedOrderBuilder(QueryGraph & query_graph_, const UnorderedMapWithMemoryTracking<String, size_t> & relation_of_name_, std::string_view order_text_)
        : query_graph(query_graph_), relation_of_name(relation_of_name_), order_text(order_text_)
    {
    }

    DPJoinEntryPtr build(const OrderNode & node)
    {
        if (!node.left)
        {
            const size_t relation = relation_of_name.at(node.name);
            const auto & stats = query_graph.relation_stats[relation];
            return std::make_shared<DPJoinEntry>(relation, stats.estimated_rows, stats.column_stats);
        }

        auto left = build(*node.left);
        auto right = build(*node.right);
        auto join_kind = isValidJoinOrder(query_graph, left->relations, right->relations);
        if (!join_kind)
            fail(*left, *right, "the joins of the query do not allow this order");

        /// As the greedy algorithm joins a pair (`joinOrderGreedy.cpp`).
        auto edges = getApplicableExpressions(query_graph, left->relations, right->relations);
        const bool transitively_connected = query_graph.areTransitivelyConnected(left->relations, right->relations);
        const bool connected = transitively_connected || hasEquiConnection(edges, left->relations, right->relations)
            || std::ranges::any_of(edges, [&](const auto * edge) { return connects(edge, left->relations, right->relations); });
        if (!connected && (*join_kind == JoinKind::Inner || *join_kind == JoinKind::Cross))
            fail(*left, *right, "the query has no join condition between them");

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
        auto names = [&](const DPJoinEntry & entry)
        {
            VectorWithMemoryTracking<String> result;
            for (size_t relation = 0; relation < query_graph.relation_stats.size(); ++relation)
                if (entry.relations.test(relation))
                    result.push_back(relationName(query_graph, relation));
            return fmt::format("{}", fmt::join(result, ", "));
        };
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot join ({}) with ({}) in the join order '{}' of `{}`: {}",
            names(left), names(right), order_text, CascadesParams::JOIN_ORDER, reason);
    }

    QueryGraph & query_graph;
    const UnorderedMapWithMemoryTracking<String, size_t> & relation_of_name;
    std::string_view order_text;
    PlanMemo dp_table;
    SelectivityCache expression_selectivity;
};

}

void applyImportedRelationStatistics(QueryGraph & query_graph)
{
    const auto context = CurrentThread::tryGetQueryContext();
    if (!context)
        return;
    const auto & query_parameters = context->getQueryParameters();
    const auto parameter = query_parameters.find(CascadesParams::STATISTICS);
    if (parameter == query_parameters.end())
        return;
    const auto imported = parseImportedStatistics(parameter->second);
    if (imported.relations.empty())
        return;

    VectorWithMemoryTracking<String> graph_names;
    for (size_t relation = 0; relation < query_graph.relation_stats.size(); ++relation)
        graph_names.push_back(relationName(query_graph, relation));
    VectorWithMemoryTracking<String> sorted_names = graph_names;
    std::ranges::sort(sorted_names);

    size_t applied = 0;
    for (const auto & relation : imported.relations)
    {
        if (relation.graph != sorted_names)
            continue;
        for (size_t index = 0; index < graph_names.size(); ++index)
        {
            if (graph_names[index] != relation.stats.table_name)
                continue;
            auto & stats = query_graph.relation_stats[index];
            stats.estimated_rows = relation.stats.estimated_rows;
            stats.column_stats = relation.stats.column_stats;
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
        LOG_DEBUG(getJoinOrderOptimizerLogger(), "Imported the estimates of {} of {} relations of the join graph", applied, graph_names.size());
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

    UnorderedMapWithMemoryTracking<String, size_t> relation_of_name;
    bool names_repeat = false;
    for (size_t relation = 0; relation < query_graph.relation_stats.size(); ++relation)
        names_repeat |= !relation_of_name.emplace(relationName(query_graph, relation), relation).second;

    std::string_view all_orders = parameter->second;
    while (!all_orders.empty())
    {
        const size_t end = all_orders.find_first_of(";\n");
        const std::string_view order_text = all_orders.substr(0, end);
        all_orders = end == std::string_view::npos ? std::string_view{} : all_orders.substr(end + 1);
        if (std::ranges::all_of(order_text, [](char c) { return c == ' ' || c == '\t' || c == '\r'; }))
            continue;

        auto order = OrderParser(order_text).parse();
        VectorWithMemoryTracking<String> names;
        collectNames(*order, names);
        std::ranges::sort(names);
        VectorWithMemoryTracking<String> graph_names;
        for (size_t relation = 0; relation < query_graph.relation_stats.size(); ++relation)
            graph_names.push_back(relationName(query_graph, relation));
        std::ranges::sort(graph_names);
        if (names != graph_names)
            continue;

        if (names_repeat)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot force the join order '{}' of `{}`: relations of the join graph have the same name; give them aliases",
                order_text, CascadesParams::JOIN_ORDER);
        if (query_graph.requires_conflict_detector)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot force the join order '{}' of `{}`: the join graph has outer, semi or anti joins that only the search "
                "with the conflict detector may reorder",
                order_text, CascadesParams::JOIN_ORDER);

        auto result = PinnedOrderBuilder(query_graph, relation_of_name, order_text).build(*order);
        auto not_applied = std::views::filter(query_graph.edges, [](const auto & edge) { return bool(edge); });
        if (!not_applied.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The join order '{}' of `{}` leaves join conditions unapplied: [{}]",
                order_text, CascadesParams::JOIN_ORDER,
                fmt::join(not_applied | std::views::take(5) | std::views::transform(&JoinActionRef::dump), ", "));
        ProfileEvents::increment(ProfileEvents::JoinOrderPinsApplied);
        LOG_DEBUG(getJoinOrderOptimizerLogger(), "Join order from `{}`: {}", CascadesParams::JOIN_ORDER, order_text);
        return result;
    }
    return nullptr;
}

}
