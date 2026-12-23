#include <Processors/QueryPlan/Optimizations/comparisonChains.h>

#include <Columns/ColumnConst.h>
#include <Common/Concepts.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/NaNUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/indexHint.h>
#include <Functions/logical.h>

#include <algorithm>
#include <array>
#include <span>

namespace DB::QueryPlanOptimizations
{

namespace
{

using Node = ActionsDAG::Node;

/// a chain has the smallest relation of its comparisons
enum class Relation : uint8_t
{
    Less,
    LessOrEquals,
    Equals,
};

using enum Relation;

struct Operator
{
    std::string_view name;
    Relation relation;
    /// less takes the lower side first, greater takes the upper side first
    bool lower_first;
};

const Operator * tryGetOperator(const Node & node)
{
    static constexpr std::array<Operator, 5> operators{{
        {"less", Less, true},
        {"greater", Less, false},
        {"lessOrEquals", LessOrEquals, true},
        {"greaterOrEquals", LessOrEquals, false},
        {"equals", Equals, true},
    }};

    if (node.type != ActionsDAG::ActionType::FUNCTION || node.children.size() != 2
        || !typeid_cast<const FunctionToFunctionBaseAdaptor *>(node.function_base.get()))
        return nullptr;

    const auto it = std::ranges::find(operators, node.function_base->getName(), &Operator::name);
    /// only comparisons of one order domain make a chain
    return it != operators.end() && node.function_base->getComparisonOrderDomain().isValid() ? &*it : nullptr;
}

bool isConstant(const Node & node)
{
    return node.type == ActionsDAG::ActionType::COLUMN && node.column && isColumnConst(*node.column);
}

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

struct Bound
{
    const Node * expression;
    const Node * constant;
    Relation relation;
    /// the comparison of the filter whose function compares the sides
    const Node * atom;
    OrderKind kind;
    Field value;
    bool is_upper;
    bool is_written;
};

/// a bound of one expression passes to the other one
struct Link
{
    const Node * to;
    Relation relation;
    const Node * atom;
};

/// with one value, strict is tighter than an equality, an equality than non-strict
int strength(Relation relation)
{
    return relation == Less ? 0 : relation == Equals ? 1 : 2;
}

bool isTighter(const Bound & lhs, const Bound & rhs)
{
    const auto & [smaller, greater] = lhs.is_upper ? std::tie(lhs, rhs) : std::tie(rhs, lhs);
    if (accurateLess(smaller.value, greater.value))
        return true;
    return !accurateLess(greater.value, smaller.value) && strength(lhs.relation) < strength(rhs.relation);
}

class ComparisonChains
{
public:
    explicit ComparisonChains(const ActionsDAG::NodeRawConstPtrs & atoms)
    {
        for (const auto * atom : atoms)
        {
            const auto * hint = atom->type == ActionsDAG::ActionType::FUNCTION ? FunctionIndexHint::tryGet(atom->function_base) : nullptr;
            if (!hint)
                add(*atom, /* is_bound_only */ false);
            else if (hint->isImplied())
                /// the filter implies the conditions of the hint
                for (const auto * condition : atom->children)
                    for (const auto * hinted : ActionsDAG::extractConjunctionAtoms(condition))
                        add(*hinted, /* is_bound_only */ true);
        }
    }

    VectorWithMemoryTracking<Bound> derive()
    {
        VectorWithMemoryTracking<Bound> result;
        /// most filters have no chain
        if (links[true].empty())
            return result;

        for (const bool is_upper : {true, false})
        {
            auto & bounds = written[is_upper];
            std::ranges::sort(bounds, [](const Bound & lhs, const Bound & rhs)
            {
                return lhs.kind != rhs.kind ? lhs.kind < rhs.kind : isTighter(lhs, rhs);
            });

            for (auto begin = bounds.begin(); begin != bounds.end();)
            {
                const auto end = std::find_if(begin, bounds.end(), [&](const Bound & bound) { return bound.kind != begin->kind; });
                deriveFromOneKind({begin, end}, result);
                begin = end;
            }
        }
        return result;
    }

private:
    /// inputs by name, the index analysis matches columns the same way
    UnorderedMapWithMemoryTracking<std::string_view, const Node *> inputs;
    /// in the order of the filter
    VectorWithMemoryTracking<const Node *> expressions;
    /// by the direction of the bound: lower, upper
    std::array<UnorderedMapWithMemoryTracking<const Node *, VectorWithMemoryTracking<Link>>, 2> links;
    std::array<VectorWithMemoryTracking<Bound>, 2> written;

    const Node * tryGetInput(const Node & node)
    {
        if (node.type != ActionsDAG::ActionType::INPUT)
            return nullptr;

        const auto [it, is_new] = inputs.try_emplace(node.result_name, &node);
        if (is_new)
            expressions.push_back(&node);
        return it->second;
    }

    void add(const Node & atom, bool is_bound_only)
    {
        const auto * op = tryGetOperator(atom);
        if (!op)
            return;

        const auto & lower = *atom.children[!op->lower_first]->getWithoutAlias();
        const auto & upper = *atom.children[op->lower_first]->getWithoutAlias();
        const auto * lower_input = tryGetInput(lower);
        const auto * upper_input = tryGetInput(upper);

        if (lower_input && upper_input && !is_bound_only)
            addLinks(lower_input, upper_input, op->relation, atom);
        else if (lower_input && isConstant(upper))
            addBound(lower_input, upper, op->relation, atom, /* is_upper */ true);
        else if (upper_input && isConstant(lower))
            addBound(upper_input, lower, op->relation, atom, /* is_upper */ false);
    }

    void addLinks(const Node * lower, const Node * upper, Relation relation, const Node & atom)
    {
        links[true][upper].emplace_back(lower, relation, &atom);
        links[false][lower].emplace_back(upper, relation, &atom);
        /// an equality bounds from both sides
        if (relation == Equals)
        {
            links[true][lower].emplace_back(upper, relation, &atom);
            links[false][upper].emplace_back(lower, relation, &atom);
        }
    }

    void addBound(const Node * expression, const Node & constant, Relation relation, const Node & atom, bool is_upper)
    {
        auto value = (*constant.column)[0];
        const auto kind = tryGetOrderKind(value);
        if (!kind)
            return;

        written[is_upper].emplace_back(expression, &constant, relation, &atom, *kind, value, is_upper, /* is_written */ true);
        if (relation == Equals)
            written[!is_upper].emplace_back(expression, &constant, relation, &atom, *kind, value, !is_upper, /* is_written */ true);
    }

    void deriveFromOneKind(std::span<const Bound> bounds, VectorWithMemoryTracking<Bound> & result) const
    {
        const bool is_upper = bounds.front().is_upper;
        UnorderedMapWithMemoryTracking<const Node *, Bound> tightest;
        VectorWithMemoryTracking<const Node *> changed;
        const auto take = [&](const Bound & bound)
        {
            const auto [it, is_first] = tightest.try_emplace(bound.expression, bound);
            if (!is_first)
            {
                if (!isTighter(bound, it->second))
                    return;
                it->second = bound;
            }
            changed.push_back(bound.expression);
        };

        /// written bounds first, an equal derived one must not replace them
        for (const auto & bound : bounds)
            tightest.try_emplace(bound.expression, bound);

        for (const auto & bound : bounds)
        {
            changed.push_back(bound.expression);
            while (!changed.empty())
            {
                const auto * from = changed.back();
                changed.pop_back();

                const auto it = links[is_upper].find(from);
                if (it == links[is_upper].end())
                    continue;

                /// a copy: take can rehash
                const auto bound_of_from = tightest.at(from);
                for (const auto & link : it->second)
                {
                    auto passed = bound_of_from;
                    passed.expression = link.to;
                    passed.is_written = false;
                    if (link.relation < passed.relation)
                    {
                        passed.relation = link.relation;
                        passed.atom = link.atom;
                    }
                    take(passed);
                }
            }
        }

        for (const auto * expression : expressions)
        {
            const auto it = tightest.find(expression);
            /// an equality is among the upper bounds already
            if (it != tightest.end() && !it->second.is_written && (is_upper || it->second.relation != Equals))
                result.push_back(it->second);
        }
    }
};

const Node & addComparison(ActionsDAG & dag, const Bound & bound)
{
    /// the function of the query keeps its settings
    const auto & function = typeid_cast<const FunctionToFunctionBaseAdaptor &>(*bound.atom->function_base).getFunction();
    const bool expression_first = tryGetOperator(*bound.atom)->lower_first == bound.is_upper;
    return dag.addFunction(
        std::make_shared<FunctionToOverloadResolverAdaptor>(function),
        expression_first ? ActionsDAG::NodeRawConstPtrs{bound.expression, bound.constant}
                         : ActionsDAG::NodeRawConstPtrs{bound.constant, bound.expression},
        {});
}

}

const ActionsDAG::Node & addBoundsOfComparisonChains(ActionsDAG & dag, const ActionsDAG::Node & filter)
{
    ActionsDAG::NodeRawConstPtrs conjuncts{&filter};
    for (const auto & bound : ComparisonChains(ActionsDAG::extractConjunctionAtoms(&filter)).derive())
        conjuncts.push_back(&addComparison(dag, bound));

    if (conjuncts.size() == 1)
        return filter;
    return dag.addFunction(createInternalFunctionAndOverloadResolver(), std::move(conjuncts), {});
}

}
