#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Columns/ColumnConst.h>
#include <Common/Concepts.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/NaNUtils.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/indexHint.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/convertFieldToType.h>

#include <algorithm>
#include <ranges>

namespace DB::QueryPlanOptimizations
{

/// A chain of comparisons bounds every expression in it: `a < b AND b < 5` gives `a < 5`.
/// Expressions are the same when they are one node, so the DAG must have no equal subtrees.

namespace
{

using Node = ActionsDAG::Node;

/// `lower < upper`, `lower <= upper` or `lower = upper`. A smaller value is a stronger relation.
enum class Relation : uint8_t
{
    Less,
    LessOrEquals,
    Equals,
};

/// The other side of a comparison of two expressions.
struct Edge
{
    const Node * to;
    Relation relation;
    /// The comparison. Its function builds the derived comparison.
    const Node * atom;
};

using Edges = UnorderedMapWithMemoryTracking<const Node *, VectorWithMemoryTracking<Edge>>;

/// The values of one kind have an order. All numbers are one kind, decimals of one scale are one kind.
using OrderKind = std::pair<Field::Types::Which, UInt32>;

/// A comparison of an expression with a constant.
struct Bound
{
    const Node * expression;
    const Node * constant;
    Relation relation;
    const Node * atom;
    /// The constant as a value of the type of `expression`. It orders the bounds of its kind.
    Field value;
    OrderKind kind;
    /// The comparison converts the constant to the type of `expression`, so the bound holds for exactly that type only.
    bool for_same_type_only;
};

struct DerivedBound
{
    const Node * expression;
    const Node * constant;
    bool is_upper;
    /// The comparison with the strongest relation on the way from the constant.
    const Node * atom;
};

struct Comparison
{
    Relation relation;
    /// `less` takes the lower side first, `greater` takes the upper side first.
    bool lower_first;
};

std::optional<Comparison> tryGetComparison(const Node & node)
{
    using enum Relation;
    using Named = std::pair<std::string_view, Comparison>;
    static constexpr std::array<Named, 5> comparisons{{
        {"less", {Less, true}},
        {"greater", {Less, false}},
        {"lessOrEquals", {LessOrEquals, true}},
        {"greaterOrEquals", {LessOrEquals, false}},
        {"equals", {Equals, true}},
    }};

    if (node.type != ActionsDAG::ActionType::FUNCTION || node.children.size() != 2
        || !typeid_cast<const FunctionToFunctionBaseAdaptor *>(node.function_base.get()))
        return {};

    const auto name = node.function_base->getName();
    const auto it = std::ranges::find(comparisons, name, &Named::first);
    return it == comparisons.end() ? std::nullopt : std::optional{it->second};
}

/// The lower side and the upper side of a comparison.
std::pair<const Node *, const Node *> getSides(const Node & atom, const Comparison & comparison)
{
    const auto * first = atom.children[0]->getWithoutAlias();
    const auto * second = atom.children[1]->getWithoutAlias();
    return comparison.lower_first ? std::pair{first, second} : std::pair{second, first};
}

bool isConstant(const Node * node)
{
    return node->type == ActionsDAG::ActionType::COLUMN && node->column;
}

/// Every use of the node in a row gives one value.
bool hasOneValueInRow(const Node * node, UnorderedMapWithMemoryTracking<const Node *, bool> & cache)
{
    if (auto it = cache.find(node); it != cache.end())
        return it->second;

    checkStackSize();

    static constexpr auto changes_between_calls = [](const IFunctionBase & function)
    {
        return function.isStateful() || !function.isDeterministicInScopeOfQuery();
    };

    bool result = node->type != ActionsDAG::ActionType::PLACEHOLDER
        && !(node->type == ActionsDAG::ActionType::FUNCTION && changes_between_calls(*node->function_base))
        && !ActionsDAG::hasUnsafeHiddenLambdaBody(*node, changes_between_calls)
        && std::ranges::all_of(node->children, [&](const Node * child) { return hasOneValueInRow(child, cache); });

    cache.emplace(node, result);
    return result;
}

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

/// A comparison converts such a constant to the type of the other side once, before it compares.
bool isConvertedToOtherSide(const DataTypePtr & constant_type, const DataTypePtr & other_type)
{
    if (isStringOrFixedString(constant_type))
        return !isStringOrFixedString(other_type);

    const auto * other_date_time64 = typeid_cast<const DataTypeDateTime64 *>(other_type.get());
    if (!other_date_time64)
        return false;
    const auto * constant_date_time64 = typeid_cast<const DataTypeDateTime64 *>(constant_type.get());
    return isDateTime(constant_type) || (constant_date_time64 && constant_date_time64->getScale() < other_date_time64->getScale());
}

class ComparisonChains
{
public:
    explicit ComparisonChains(const ActionsDAG::NodeRawConstPtrs & atoms)
    {
        UnorderedMapWithMemoryTracking<const Node *, bool> one_value_cache;
        for (const auto * atom : atoms | std::views::transform(&Node::getWithoutAlias))
        {
            if (addHintedBounds(*atom))
                continue;

            const auto comparison = tryGetComparison(*atom);
            if (!comparison || !hasSettingsOfChain(*atom))
                continue;

            const auto [lower, upper] = getSides(*atom, *comparison);
            if (isConstant(lower) == isConstant(upper))
            {
                if (!isConstant(lower) && atom->function_base->getComparisonOrderDomain().isValid()
                    && hasOneValueInRow(lower, one_value_cache) && hasOneValueInRow(upper, one_value_cache))
                    addEdge(lower, upper, comparison->relation, atom);
                continue;
            }

            const bool is_upper = isConstant(upper);
            const auto [expression, constant] = is_upper ? std::pair{lower, upper} : std::pair{upper, lower};
            if (!hasOneValueInRow(expression, one_value_cache))
                continue;

            /// An equality bounds from both sides.
            const bool is_equality = comparison->relation == Relation::Equals;
            if (auto bound = tryGetBound(expression, constant, comparison->relation, atom))
            {
                known.emplace(expression, constant, comparison->relation, is_upper || is_equality);
                if (is_upper || is_equality)
                    upper_bounds.push_back(*bound);
                if (!is_upper || is_equality)
                    lower_bounds.push_back(*bound);
            }
        }
    }

    VectorWithMemoryTracking<DerivedBound> derive()
    {
        VectorWithMemoryTracking<DerivedBound> result;
        derive(upper_bounds, below, true, result);
        derive(lower_bounds, above, false, result);
        return result;
    }

private:
    /// The expressions that a key is not less than.
    Edges below;
    /// The expressions that a key is not greater than.
    Edges above;
    VectorWithMemoryTracking<Bound> upper_bounds;
    VectorWithMemoryTracking<Bound> lower_bounds;
    /// Expression, constant, relation and `is_upper` of the bounds the filter has and of the derived ones.
    /// An equality counts as an upper bound.
    SetWithMemoryTracking<std::tuple<const Node *, const Node *, Relation, bool>> known;
    /// The same for the bounds that the analyzer derived within one conjunction and added as implied hints.
    /// A hint has its own DAG, so its expression and constant go by name.
    SetWithMemoryTracking<std::tuple<Relation, bool, std::string_view, std::string_view>> hinted;

    bool addHintedBounds(const Node & atom)
    {
        const auto * hint = atom.type == ActionsDAG::ActionType::FUNCTION ? FunctionIndexHint::tryGet(atom.function_base) : nullptr;
        if (!hint || !hint->isImplied())
            return false;

        for (const auto * output : hint->getActions().getOutputs())
        {
            for (const auto * condition : ActionsDAG::extractConjunctionAtoms(output) | std::views::transform(&Node::getWithoutAlias))
            {
                const auto comparison = tryGetComparison(*condition);
                if (!comparison)
                    continue;

                const auto [lower, upper] = getSides(*condition, *comparison);
                if (isConstant(lower) == isConstant(upper))
                    continue;

                const bool is_upper = isConstant(upper);
                const auto [expression, constant] = is_upper ? std::pair{lower, upper} : std::pair{upper, lower};
                hinted.emplace(
                    comparison->relation, is_upper || comparison->relation == Relation::Equals, expression->result_name, constant->result_name);
            }
        }
        return true;
    }

    /// A derived comparison has the function of one comparison and the constant of another one.
    /// The settings of a function say how it reads a constant, so all comparisons of a chain must have the same.
    std::optional<UInt64> settings_of_chain;

    bool hasSettingsOfChain(const Node & atom)
    {
        SipHash hash;
        atom.function_base->updateHash(hash);
        const auto settings = hash.get64();
        if (!settings_of_chain)
            settings_of_chain = settings;
        return *settings_of_chain == settings;
    }

    void addEdge(const Node * lower, const Node * upper, Relation relation, const Node * atom)
    {
        below[upper].emplace_back(lower, relation, atom);
        above[lower].emplace_back(upper, relation, atom);
        if (relation == Relation::Equals)
        {
            below[lower].emplace_back(upper, relation, atom);
            above[upper].emplace_back(lower, relation, atom);
        }
    }

    static std::optional<Bound> tryGetBound(const Node * expression, const Node * constant, Relation relation, const Node * atom)
    {
        auto value = constant->column->getField();
        const bool is_converted = !atom->function_base->getComparisonOrderDomain().isValid();
        if (is_converted)
        {
            const auto expression_type = removeLowCardinality(expression->result_type);
            const auto constant_type = removeLowCardinality(constant->result_type);
            if (expression_type->isNullable() || !isConvertedToOtherSide(constant_type, expression_type))
                return {};
            /// A time point that does not fit the scale of the expression is not a bound.
            value = isStringOrFixedString(constant_type)
                ? tryConvertFieldToType(value, *expression_type, constant_type.get())
                : tryConvertFieldToTypeExact(value, *expression_type, constant_type.get());
        }

        return tryGetOrderKind(value).transform([&](OrderKind kind)
        {
            return Bound{
                .expression = expression,
                .constant = constant,
                .relation = relation,
                .atom = atom,
                .value = std::move(value),
                .kind = kind,
                .for_same_type_only = is_converted};
        });
    }

    void derive(VectorWithMemoryTracking<Bound> & bounds, const Edges & edges, bool is_upper, VectorWithMemoryTracking<DerivedBound> & result)
    {
        /// The tightest bound first: an expression takes the first bound that comes to it, a later one follows from it.
        std::ranges::sort(bounds, [&](const Bound & lhs, const Bound & rhs)
        {
            if (const auto order = lhs.kind <=> rhs.kind; order != 0)
                return order < 0;
            /// The smaller upper bound and the greater lower bound are the tighter ones, then the stronger relation.
            const auto & [smaller, greater] = is_upper ? std::tie(lhs, rhs) : std::tie(rhs, lhs);
            if (accurateLess(smaller.value, greater.value))
                return true;
            return !accurateLess(greater.value, smaller.value) && lhs.relation < rhs.relation;
        });

        UnorderedSetWithMemoryTracking<const Node *> bounded;
        /// The expressions to go on from, each with the strongest relation on the way to it.
        VectorWithMemoryTracking<Edge> reached;
        for (const auto & bound : bounds)
        {
            if (!bounded.insert(bound.expression).second)
                continue;

            reached.emplace_back(bound.expression, bound.relation, bound.atom);
            while (!reached.empty())
            {
                const auto from = reached.back();
                reached.pop_back();

                const auto it = edges.find(from.to);
                if (it == edges.end())
                    continue;

                for (const auto & edge : it->second)
                {
                    if (!bounded.insert(edge.to).second)
                        continue;

                    const auto & strongest = std::ranges::min(from, edge, {}, &Edge::relation);
                    reached.emplace_back(edge.to, strongest.relation, strongest.atom);

                    /// By name: `DateTime` types with different time zones are equal, but read a string differently.
                    if (bound.for_same_type_only
                        && removeLowCardinality(edge.to->result_type)->getName() != removeLowCardinality(bound.expression->result_type)->getName())
                        continue;

                    const bool is_known_as_upper = is_upper || strongest.relation == Relation::Equals;
                    if (!hinted.contains({strongest.relation, is_known_as_upper, edge.to->result_name, bound.constant->result_name})
                        && known.emplace(edge.to, bound.constant, strongest.relation, is_known_as_upper).second)
                        result.emplace_back(edge.to, bound.constant, is_upper, strongest.atom);
                }
            }
        }
    }
};

const Node & addComparison(ActionsDAG & dag, const DerivedBound & bound)
{
    /// The function of the query keeps its settings.
    const auto & function = typeid_cast<const FunctionToFunctionBaseAdaptor &>(*bound.atom->function_base).getFunction();
    const bool expression_first = bound.is_upper == tryGetComparison(*bound.atom)->lower_first;
    return dag.addFunction(
        std::make_shared<FunctionToOverloadResolverAdaptor>(function),
        expression_first ? ActionsDAG::NodeRawConstPtrs{bound.expression, bound.constant}
                         : ActionsDAG::NodeRawConstPtrs{bound.constant, bound.expression},
        {});
}

const Node & addConjunction(ActionsDAG & dag, ActionsDAG::NodeRawConstPtrs conjuncts)
{
    return dag.addFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>()), std::move(conjuncts), {});
}

bool isConjunction(const Node & node)
{
    return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == "and";
}

/// Returns `node` with the derived bounds in the conjunctions below it, like in a branch of `OR`.
/// A conjunction keeps its value with its bounds, so the result is equal to `node`.
const Node * addBoundsToConjunctions(ActionsDAG & dag, const Node * node, UnorderedMapWithMemoryTracking<const Node *, const Node *> & with_bounds)
{
    node = node->getWithoutAlias();
    if (node->type != ActionsDAG::ActionType::FUNCTION)
        return node;
    if (auto it = with_bounds.find(node); it != with_bounds.end())
        return it->second;

    checkStackSize();

    auto children = isConjunction(*node) ? ActionsDAG::extractConjunctionAtoms(node) : node->children;
    const auto bounds = isConjunction(*node) ? ComparisonChains(children).derive() : VectorWithMemoryTracking<DerivedBound>{};

    bool changed = !bounds.empty();
    for (auto & child : children)
    {
        const auto * child_with_bounds = addBoundsToConjunctions(dag, child, with_bounds);
        changed |= child_with_bounds != child->getWithoutAlias();
        child = child_with_bounds;
    }
    for (const auto & bound : bounds)
        children.push_back(&addComparison(dag, bound));

    const auto * result = node;
    if (changed)
        result = isConjunction(*node) ? &addConjunction(dag, std::move(children)) : &dag.addFunction(node->function_base, std::move(children), {});
    with_bounds.emplace(node, result);
    return result;
}

/// A chain has a comparison of two expressions. Most filters have none, and need no further work.
bool hasComparisonOfExpressions(const ActionsDAG::NodeRawConstPtrs & filters)
{
    UnorderedSetWithMemoryTracking<const Node *> visited;
    VectorWithMemoryTracking<const Node *> nodes(std::from_range, filters);
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();
        if (!visited.insert(node).second)
            continue;

        if (tryGetComparison(*node) && std::ranges::none_of(node->children, isConstant, &Node::getWithoutAlias))
            return true;
        nodes.append_range(node->children);
    }
    return false;
}

}

std::optional<ActionsDAG> deriveComparisonBounds(const ActionsDAG::NodeRawConstPtrs & filters)
{
    if (!hasComparisonOfExpressions(filters))
        return {};

    auto dag = ActionsDAG::buildFilterActionsDAG(filters);
    if (!dag)
        return {};
    dag->deduplicateSubtrees();

    /// The filters are in the index analysis already, so take only what is new.
    UnorderedMapWithMemoryTracking<const Node *, const Node *> with_bounds;
    const auto atoms = ActionsDAG::extractConjunctionAtoms(dag->getOutputs().front());
    ActionsDAG::NodeRawConstPtrs conjuncts;
    for (const auto * atom : atoms)
        if (const auto * atom_with_bounds = addBoundsToConjunctions(*dag, atom, with_bounds); atom_with_bounds != atom->getWithoutAlias())
            conjuncts.push_back(atom_with_bounds);
    for (const auto & bound : ComparisonChains(atoms).derive())
        conjuncts.push_back(&addComparison(*dag, bound));
    if (conjuncts.empty())
        return {};

    const auto * condition = conjuncts.front();
    if (conjuncts.size() > 1)
        condition = &addConjunction(*dag, std::move(conjuncts));

    dag->getOutputs() = {condition};
    dag->removeUnusedActions();
    return dag;
}

}
