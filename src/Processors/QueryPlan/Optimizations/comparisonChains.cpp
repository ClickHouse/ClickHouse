#include <Processors/QueryPlan/Optimizations/comparisonChains.h>

#include <Columns/ColumnConst.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <DataTypes/Utils.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionFactory.h>
#include <Functions/indexHint.h>
#include <Functions/logical.h>
#include <Interpreters/castColumn.h>

#include <algorithm>

namespace DB::QueryPlanOptimizations
{

namespace
{

using Node = ActionsDAG::Node;

/// the order of two constants in their common type, if the conversions to it keep the order
std::optional<int> compareConstants(const Node * lhs, const Node * rhs)
{
    const auto & left = assert_cast<const ColumnConst &>(*lhs->column).getDataColumnPtr();
    const auto & right = assert_cast<const ColumnConst &>(*rhs->column).getDataColumnPtr();
    if (lhs->result_type->equals(*rhs->result_type))
        return left->compareAt(0, 0, *right, /* nan_direction_hint */ 1);

    const auto type = tryGetLeastSupertype(DataTypes{lhs->result_type, rhs->result_type});
    /// a float is the common type only of the integers that it holds exactly
    const auto keeps_order = [&](const DataTypePtr & from)
    {
        return (isInteger(from) && isFloat(type)) || conversionPreservesOrder(*from, *type);
    };
    if (!type || !keeps_order(lhs->result_type) || !keeps_order(rhs->result_type))
        return {};

    return castColumn({left, lhs->result_type, {}}, type)
        ->compareAt(0, 0, *castColumn({right, rhs->result_type, {}}, type), /* nan_direction_hint */ 1);
}

struct Bound
{
    const Node * expression;
    const Node * constant;
    bool is_upper;
    bool is_strict;
    bool is_written;
};

/// the tightest bounds of one input
struct Bounds
{
    std::optional<Bound> upper;
    std::optional<Bound> lower;
};

/// for bounds of one direction, constants without a common order are not tighter
bool isTighter(const Bound & lhs, const Bound & rhs)
{
    const auto order = compareConstants(lhs.constant, rhs.constant);
    if (!order)
        return false;
    if (*order == 0)
        return lhs.is_strict && !rhs.is_strict;
    return lhs.is_upper == (*order < 0);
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
        /// a comparison with a Nullable result compares nested values at run time, without one order
        if (atom.result_type->isNullable())
            return;
        /// an equality bounds from both sides, so its types need an order
        if (!std::ranges::all_of(atom.children, [](const Node * child) { return child->result_type->isComparable(); }))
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
        if (constant->type == ActionsDAG::ActionType::COLUMN && constant->column && isColumnConst(*constant->column))
            written.emplace_back(expression, constant, is_upper, is_strict, /* is_written */ true);
    }

    /// inputs by name, the index analysis matches columns the same way
    [[nodiscard]] MapWithMemoryTracking<std::string_view, Bounds> deriveTightest() const
    {
        MapWithMemoryTracking<std::string_view, Bounds> tightest;
        /// most filters have no chain
        if (links.empty())
            return tightest;

        /// the kept bound, if it is the first or the tightest one of its input and direction
        const auto tighten = [&](const Bound & bound) -> const Bound *
        {
            auto & bounds = tightest[bound.expression->result_name];
            auto & kept = bound.is_upper ? bounds.upper : bounds.lower;
            if (kept && !isTighter(bound, *kept))
                return nullptr;

            kept = bound;
            return &*kept;
        };

        /// written bounds first, an equal derived one must not replace them
        VectorWithMemoryTracking<const Bound *> changed;
        for (const auto & bound : written)
            if (const auto * kept = tighten(bound))
                changed.push_back(kept);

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

                if (const auto * kept = tighten(passed))
                    changed.push_back(kept);
            }
        }
        return tightest;
    }
};

}

const ActionsDAG::Node * addBoundsOfComparisonChains(ActionsDAG & dag, const ActionsDAG::Node * filter, const ContextPtr & context)
{
    ComparisonChains chains;
    for (const auto * atom : ActionsDAG::extractConjunctionAtoms(filter))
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

    ActionsDAG::NodeRawConstPtrs conjuncts{filter};
    const auto add = [&](const Bound & bound, const String & function)
    {
        conjuncts.push_back(&dag.addFunction(FunctionFactory::instance().get(function, context), {bound.expression, bound.constant}, {}));
    };

    const auto derived = [](const std::optional<Bound> & bound) { return bound && !bound->is_written ? &*bound : nullptr; };
    for (const auto & [_, bounds] : chains.deriveTightest())
    {
        const auto * upper = derived(bounds.upper);
        const auto * lower = derived(bounds.lower);
        /// x <= c and x >= c are x = c
        if (upper && lower && !upper->is_strict && !lower->is_strict && compareConstants(upper->constant, lower->constant) == 0)
        {
            add(*upper, "equals");
            continue;
        }
        if (upper)
            add(*upper, upper->is_strict ? "less" : "lessOrEquals");
        if (lower)
            add(*lower, lower->is_strict ? "greater" : "greaterOrEquals");
    }

    if (conjuncts.size() == 1)
        return filter;
    return &dag.addFunction(createInternalFunctionAndOverloadResolver(), std::move(conjuncts), {});
}

}
