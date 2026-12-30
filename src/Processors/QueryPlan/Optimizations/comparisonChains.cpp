#include <Processors/QueryPlan/Optimizations/comparisonChains.h>

#include <Columns/ColumnConst.h>
#include <Common/Concepts.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/NaNUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Functions/FunctionFactory.h>
#include <Functions/indexHint.h>
#include <Functions/logical.h>

#include <algorithm>

namespace DB::QueryPlanOptimizations
{

namespace
{

using Node = ActionsDAG::Node;

/// constants of one kind have an order, like all numbers or decimals of one scale
using OrderKind = std::pair<Field::Types::Which, UInt32>;

std::optional<OrderKind> tryGetOrderKind(const Field & value)
{
    return Field::dispatch(
        [&]<typename T>(const T & x) -> std::optional<OrderKind>
        {
            if constexpr (requires { x.getScale(); })
                return OrderKind{Field::Types::Decimal32, x.getScale()};
            else if constexpr (is_arithmetic_v<T>)
                return isNaN(x) ? std::nullopt : std::optional{OrderKind{Field::Types::UInt64, 0}};
            else if constexpr (is_any_of<T, String, UUID, IPv4, IPv6>)
                return OrderKind{value.getType(), 0};
            else
                return {};
        },
        value);
}

/// inputs by name, the index analysis matches columns the same way
using BoundKey = std::tuple<std::string_view, OrderKind, bool>;

struct Bound
{
    const Node * expression;
    const Node * constant;
    Field value;
    OrderKind kind;
    bool is_upper;
    bool is_strict;
    bool is_written;

    [[nodiscard]] BoundKey key() const { return {expression->result_name, kind, !is_upper}; }
};

/// for bounds of one key
bool isTighter(const Bound & lhs, const Bound & rhs)
{
    const auto & [smaller, greater] = lhs.is_upper ? std::tie(lhs, rhs) : std::tie(rhs, lhs);
    if (accurateLess(smaller.value, greater.value))
        return true;
    return !accurateLess(greater.value, smaller.value) && lhs.is_strict && !rhs.is_strict;
}

/// x <= c and x >= c are x = c
bool areEquality(const Bound & upper, const Bound & lower)
{
    return upper.is_upper && !lower.is_upper && !upper.is_strict && !lower.is_strict && !lower.is_written
        && upper.kind == lower.kind && upper.expression->result_name == lower.expression->result_name
        && accurateEquals(upper.value, lower.value);
}

/// a bound of one input passes to the other one
struct Link
{
    const Node * to;
    bool is_strict;
};

/// a < b AND b <= c AND b < 300 AND c < 500
///
///     a --<-- b --<=-- c      comparisons of columns are links
///             |        |
///           < 300    < 500    comparisons with constants are bounds
///
/// an upper bound passes to the left along the links, a lower bound to the right,
/// in any order, and a column keeps only its tightest bound:
///
///     c < 500  =>  b < 500    not tighter than b < 300, stops here
///     b < 300  =>  a < 300    new, goes to the index analysis
struct ComparisonChains
{
    /// by the name of the input and the direction of the bound
    MapWithMemoryTracking<std::pair<std::string_view, bool>, VectorWithMemoryTracking<Link>> links;
    VectorWithMemoryTracking<Bound> written;

    void add(const Node & atom, bool is_hinted)
    {
        /// only comparisons of one order domain make a chain
        if (atom.type != ActionsDAG::ActionType::FUNCTION || atom.children.size() != 2
            || !atom.function_base->getComparisonOrderDomain().isValid())
            return;

        const auto name = atom.function_base->getName();
        const auto * left = atom.children[0]->getWithoutAlias();
        const auto * right = atom.children[1]->getWithoutAlias();
        /// an equality bounds from both sides
        if (name == "less" || name == "lessOrEquals" || name == "equals")
            add(left, right, name == "less", is_hinted);
        if (name == "greater" || name == "greaterOrEquals" || name == "equals")
            add(right, left, name == "greater", is_hinted);
    }

    void add(const Node * lower, const Node * upper, bool is_strict, bool is_hinted)
    {
        const auto is_input = [](const Node * node) { return node->type == ActionsDAG::ActionType::INPUT; };

        if (is_input(lower) && is_input(upper) && !is_hinted)
        {
            links[{upper->result_name, true}].emplace_back(lower, is_strict);
            links[{lower->result_name, false}].emplace_back(upper, is_strict);
        }
        else if (is_input(lower))
            addBound(lower, upper, is_strict, /* is_upper */ true);
        else if (is_input(upper))
            addBound(upper, lower, is_strict, /* is_upper */ false);
    }

    void addBound(const Node * expression, const Node * constant, bool is_strict, bool is_upper)
    {
        if (constant->type != ActionsDAG::ActionType::COLUMN || !constant->column || !isColumnConst(*constant->column))
            return;

        auto value = (*constant->column)[0];
        if (const auto kind = tryGetOrderKind(value))
            written.emplace_back(expression, constant, std::move(value), *kind, is_upper, is_strict, /* is_written */ true);
    }

    MapWithMemoryTracking<BoundKey, Bound> deriveTightest()
    {
        MapWithMemoryTracking<BoundKey, Bound> tightest;
        /// most filters have no chain
        if (links.empty())
            return tightest;

        std::ranges::sort(written, [](const Bound & lhs, const Bound & rhs)
        {
            const auto order = std::tie(lhs.kind, lhs.is_upper) <=> std::tie(rhs.kind, rhs.is_upper);
            return order != 0 ? order < 0 : isTighter(lhs, rhs);
        });

        /// written bounds first, an equal derived one must not replace them
        for (const auto & bound : written)
            tightest.try_emplace(bound.key(), bound);

        VectorWithMemoryTracking<const Bound *> changed;
        for (const auto & bound : written)
        {
            changed.push_back(&tightest.at(bound.key()));
            while (!changed.empty())
            {
                /// a copy: a cycle can replace the bound
                const auto from = *changed.back();
                changed.pop_back();

                const auto it = links.find({from.expression->result_name, from.is_upper});
                if (it == links.end())
                    continue;

                for (const auto & link : it->second)
                {
                    auto passed = from;
                    passed.expression = link.to;
                    passed.is_strict |= link.is_strict;
                    passed.is_written = false;

                    const auto [entry, is_first] = tightest.try_emplace(passed.key(), passed);
                    if (!is_first && !isTighter(passed, entry->second))
                        continue;

                    entry->second = std::move(passed);
                    changed.push_back(&entry->second);
                }
            }
        }
        return tightest;
    }
};

}

const ActionsDAG::Node & addBoundsOfComparisonChains(ActionsDAG & dag, const ActionsDAG::Node & filter, const ContextPtr & context)
{
    ComparisonChains chains;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(&filter))
    {
        const auto * hint = atom->type == ActionsDAG::ActionType::FUNCTION ? FunctionIndexHint::tryGet(atom->function_base) : nullptr;
        if (!hint)
            chains.add(*atom, /* is_hinted */ false);
        else if (hint->isImplied())
            /// the filter implies the conditions of the hint
            for (const auto * condition : atom->children)
                for (const auto * hinted : ActionsDAG::extractConjunctionAtoms(condition))
                    chains.add(*hinted, /* is_hinted */ true);
    }

    ActionsDAG::NodeRawConstPtrs conjuncts{&filter};
    const auto add = [&](const Bound & bound, const String & function)
    {
        conjuncts.push_back(&dag.addFunction(FunctionFactory::instance().get(function, context), {bound.expression, bound.constant}, {}));
    };

    const auto tightest = chains.deriveTightest();
    for (auto it = tightest.begin(); it != tightest.end(); ++it)
    {
        const auto & bound = it->second;
        if (bound.is_written)
            continue;

        /// the lower bound of an input follows its upper bound
        if (const auto next = std::next(it); next != tightest.end() && areEquality(bound, next->second))
        {
            add(bound, "equals");
            ++it;
        }
        else if (bound.is_upper)
            add(bound, bound.is_strict ? "less" : "lessOrEquals");
        else
            add(bound, bound.is_strict ? "greater" : "greaterOrEquals");
    }

    if (conjuncts.size() == 1)
        return filter;
    return dag.addFunction(createInternalFunctionAndOverloadResolver(), std::move(conjuncts), {});
}

}
