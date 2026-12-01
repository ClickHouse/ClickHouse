#include <Processors/QueryPlan/Optimizations/comparisonChains.h>

#include <Columns/ColumnConst.h>
#include <Common/Concepts.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/NaNUtils.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/indexHint.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Interpreters/convertFieldToType.h>

#include <algorithm>
#include <ranges>

namespace DB::QueryPlanOptimizations
{

/// The conjuncts make a graph: a comparison of two expressions is an edge, a comparison with a constant is a bound.
/// A bound goes along the edges to every expression that it reaches. An expression takes only its tightest bound,
/// so the work and the result are linear in the number of the conjuncts.

namespace
{

using Node = ActionsDAG::Node;
using enum ComparisonRelation;

struct Operator
{
    std::string_view name;
    ComparisonRelation relation;
    /// `less` takes the lower side first, `greater` takes the upper side first.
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

    const auto name = node.function_base->getName();
    const auto it = std::ranges::find(operators, name, &Operator::name);
    return it == operators.end() ? nullptr : &*it;
}

std::optional<Comparison> tryGetComparison(const Node & node)
{
    const auto * op = tryGetOperator(node);
    if (!op)
        return {};

    const auto * first = node.children[0]->getWithoutAlias();
    const auto * second = node.children[1]->getWithoutAlias();
    return Comparison{op->lower_first ? first : second, op->lower_first ? second : first, op->relation, &node};
}

bool isConstant(const Node * node)
{
    return node->type == ActionsDAG::ActionType::COLUMN && node->column;
}

/// `x = 5` is also `5 = x`.
Comparison flipped(const Comparison & equality)
{
    return {equality.upper, equality.lower, equality.relation, equality.atom};
}

/// One form for `x = 5` and `5 = x`, so one bound is known once.
Comparison canonical(const Comparison & comparison)
{
    return comparison.relation == Equals && isConstant(comparison.lower) ? flipped(comparison) : comparison;
}

/// Every use of the expression in a row gives one value.
bool hasOneValueInRow(const Node * expression)
{
    static constexpr auto changes_between_calls = [](const IFunctionBase & function)
    {
        return function.isStateful() || !function.isDeterministicInScopeOfQuery();
    };

    return allReachableNodes({expression}, [](const Node * node)
    {
        return node->type != ActionsDAG::ActionType::PLACEHOLDER
            && !(node->type == ActionsDAG::ActionType::FUNCTION && changes_between_calls(*node->function_base))
            && !ActionsDAG::hasUnsafeHiddenLambdaBody(*node, changes_between_calls);
    });
}

/// By name: `DateTime` types with different time zones are equal, but read a string differently.
bool hasSameType(const Node * lhs, const Node * rhs)
{
    return removeLowCardinality(lhs->result_type)->getName() == removeLowCardinality(rhs->result_type)->getName();
}

/// The values of one kind have an order. All numbers are one kind, decimals of one scale are one kind.
using OrderKind = std::pair<Field::Types::Which, UInt32>;

/// The order of the values of one kind is the order of the comparisons. NaN has no place in it.
/// Values of different kinds are never bounds of one chain. The kind only keeps them apart in the sort:
/// decimals of different scales can overflow when they are compared.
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

/// A comparison of an expression with a constant, and the constant as a value that orders the bounds.
struct Bound
{
    Comparison comparison;
    Field value;
};

/// The constant as the comparison reads it, if it has a place in the order of the bounds.
std::optional<Field> tryGetValueOfBound(const Node & expression, const Node & constant, const Node & atom)
{
    auto value = constant.column->getField();
    /// Without a common order of the two types, the comparison converts the constant to the type of the expression.
    if (!atom.function_base->getComparisonOrderDomain().isValid())
        value = tryConvertConstantOfComparison(value, constant.result_type, expression.result_type);
    return tryGetOrderKind(value) ? std::optional{std::move(value)} : std::nullopt;
}

/// The tightest bound first: the smaller upper bound, the greater lower bound, then the stronger relation.
void sortTightestFirst(VectorWithMemoryTracking<Bound> & bounds, bool is_upper)
{
    std::ranges::sort(bounds, [&](const Bound & lhs, const Bound & rhs)
    {
        if (const auto order = *tryGetOrderKind(lhs.value) <=> *tryGetOrderKind(rhs.value); order != 0)
            return order < 0;
        const auto & [smaller, greater] = is_upper ? std::tie(lhs, rhs) : std::tie(rhs, lhs);
        if (accurateLess(smaller.value, greater.value))
            return true;
        return !accurateLess(greater.value, smaller.value) && lhs.comparison.relation < rhs.comparison.relation;
    });
}

class ComparisonChains
{
public:
    explicit ComparisonChains(const ActionsDAG::NodeRawConstPtrs & atoms)
    {
        for (const auto * atom : atoms | std::views::transform(&Node::getWithoutAlias))
        {
            if (addHintedBounds(*atom))
                continue;

            const auto comparison = tryGetComparison(*atom);
            if (!comparison || !hasOneValueInRow(atom) || !hasSettingsOfChain(*atom))
                continue;

            const bool lower_is_constant = isConstant(comparison->lower);
            if (lower_is_constant != isConstant(comparison->upper))
                addBound(*comparison);
            else if (!lower_is_constant && atom->function_base->getComparisonOrderDomain().isValid())
                addEdge(*comparison);
        }
    }

    VectorWithMemoryTracking<Comparison> derive()
    {
        VectorWithMemoryTracking<Comparison> result;
        derive(upper_bounds, below, true, result);
        derive(lower_bounds, above, false, result);
        return result;
    }

private:
    using Edges = UnorderedMapWithMemoryTracking<const Node *, VectorWithMemoryTracking<Comparison>>;

    /// The comparisons of two expressions that have the key on the upper side.
    Edges below;
    /// The comparisons of two expressions that have the key on the lower side.
    Edges above;
    /// The constant is on the upper side.
    VectorWithMemoryTracking<Bound> upper_bounds;
    /// The constant is on the lower side.
    VectorWithMemoryTracking<Bound> lower_bounds;
    /// Lower side, upper side and relation of the bounds that the filter has and of the derived ones.
    SetWithMemoryTracking<std::tuple<const Node *, const Node *, ComparisonRelation>> known;
    /// The same for the bounds that the analyzer derived within one conjunction and added as implied hints.
    /// A hint has its own DAG, so its sides go by name.
    SetWithMemoryTracking<std::tuple<std::string_view, std::string_view, ComparisonRelation>> hinted;
    /// A derived comparison has the function of one comparison and the constant of another one.
    /// The settings of a function say how it reads a constant, so all comparisons of a chain must have the same.
    std::optional<UInt64> settings_of_chain;

    bool addHintedBounds(const Node & atom)
    {
        const auto * hint = atom.type == ActionsDAG::ActionType::FUNCTION ? FunctionIndexHint::tryGet(atom.function_base) : nullptr;
        if (!hint || !hint->isImplied())
            return false;

        for (const auto * output : hint->getActions().getOutputs())
        {
            for (const auto * condition : ActionsDAG::extractConjunctionAtoms(output))
            {
                if (const auto comparison = tryGetComparison(*condition->getWithoutAlias()))
                {
                    const auto bound = canonical(*comparison);
                    hinted.emplace(bound.lower->result_name, bound.upper->result_name, bound.relation);
                }
            }
        }
        return true;
    }

    bool hasSettingsOfChain(const Node & atom)
    {
        SipHash hash;
        atom.function_base->updateHash(hash);
        const auto settings = hash.get64();
        if (!settings_of_chain)
            settings_of_chain = settings;
        return *settings_of_chain == settings;
    }

    void addEdge(const Comparison & comparison)
    {
        below[comparison.upper].push_back(comparison);
        above[comparison.lower].push_back(comparison);
        if (comparison.relation == Equals)
        {
            below[comparison.lower].push_back(flipped(comparison));
            above[comparison.upper].push_back(flipped(comparison));
        }
    }

    void addBound(const Comparison & comparison)
    {
        const bool is_upper = isConstant(comparison.upper);
        const auto [expression, constant] = is_upper ? std::pair{comparison.lower, comparison.upper} : std::pair{comparison.upper, comparison.lower};
        const auto value = tryGetValueOfBound(*expression, *constant, *comparison.atom);
        if (!value)
            return;

        markKnown(comparison);
        /// An equality bounds from both sides.
        const bool is_equality = comparison.relation == Equals;
        if (is_upper || is_equality)
            upper_bounds.emplace_back(is_upper ? comparison : flipped(comparison), *value);
        if (!is_upper || is_equality)
            lower_bounds.emplace_back(is_upper ? flipped(comparison) : comparison, *value);
    }

    /// Returns false if the filter, a hint of the analyzer or an earlier derivation has the bound already.
    bool markKnown(const Comparison & comparison)
    {
        const auto bound = canonical(comparison);
        return !hinted.contains({bound.lower->result_name, bound.upper->result_name, bound.relation})
            && known.emplace(bound.lower, bound.upper, bound.relation).second;
    }

    void derive(VectorWithMemoryTracking<Bound> & bounds, const Edges & edges, bool is_upper, VectorWithMemoryTracking<Comparison> & result)
    {
        const auto expression_of = [&](const Comparison & comparison) { return is_upper ? comparison.lower : comparison.upper; };

        /// An expression takes the first bound that comes to it, a later one follows from it.
        sortTightestFirst(bounds, is_upper);

        UnorderedSetWithMemoryTracking<const Node *> bounded;
        /// The derived comparisons to go on from.
        VectorWithMemoryTracking<Comparison> reached;
        for (const auto & bound : bounds | std::views::transform(&Bound::comparison))
        {
            if (!bounded.insert(expression_of(bound)).second)
                continue;

            /// The comparison converts its constant to the type of the expression, so the bound holds for that type only.
            const bool for_same_type_only = !bound.atom->function_base->getComparisonOrderDomain().isValid();

            reached.push_back(bound);
            while (!reached.empty())
            {
                const auto from = reached.back();
                reached.pop_back();

                const auto it = edges.find(expression_of(from));
                if (it == edges.end())
                    continue;

                for (const auto & edge : it->second)
                {
                    const auto * to = expression_of(edge);
                    if (!bounded.insert(to).second)
                        continue;

                    /// The chain has the strongest relation of its comparisons.
                    const auto & strongest = std::ranges::min(from, edge, {}, &Comparison::relation);
                    const auto derived = is_upper ? Comparison{to, from.upper, strongest.relation, strongest.atom}
                                                  : Comparison{from.lower, to, strongest.relation, strongest.atom};
                    reached.push_back(derived);

                    if ((!for_same_type_only || hasSameType(to, expression_of(bound))) && markKnown(derived))
                        result.push_back(derived);
                }
            }
        }
    }
};

}

bool hasComparisonOfExpressions(const ActionsDAG::NodeRawConstPtrs & roots)
{
    return anyReachableNode(roots, [](const Node * node)
    {
        const auto comparison = tryGetComparison(*node);
        return comparison && !isConstant(comparison->lower) && !isConstant(comparison->upper);
    });
}

VectorWithMemoryTracking<Comparison> deriveBoundsFromComparisonChains(const ActionsDAG::NodeRawConstPtrs & atoms)
{
    return ComparisonChains(atoms).derive();
}

const ActionsDAG::Node & addComparison(ActionsDAG & dag, const Comparison & comparison)
{
    /// The function of the query keeps its settings.
    const auto & function = typeid_cast<const FunctionToFunctionBaseAdaptor &>(*comparison.atom->function_base).getFunction();
    const bool lower_first = tryGetOperator(*comparison.atom)->lower_first;
    return dag.addFunction(
        std::make_shared<FunctionToOverloadResolverAdaptor>(function),
        lower_first ? ActionsDAG::NodeRawConstPtrs{comparison.lower, comparison.upper}
                    : ActionsDAG::NodeRawConstPtrs{comparison.upper, comparison.lower},
        {});
}

}
