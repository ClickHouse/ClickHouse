#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Columns/ColumnConst.h>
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

/// A comparison of an expression with a constant.
struct Bound
{
    const Node * expression;
    const Node * constant;
    Relation relation;
    const Node * atom;
    /// The constant as a value of the type of `expression`. It orders the bounds.
    Field value;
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
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.children.size() != 2
        || !typeid_cast<const FunctionToFunctionBaseAdaptor *>(node.function_base.get()))
        return {};

    const auto name = node.function_base->getName();
    if (name == "less")
        return Comparison{Relation::Less, true};
    if (name == "greater")
        return Comparison{Relation::Less, false};
    if (name == "lessOrEquals")
        return Comparison{Relation::LessOrEquals, true};
    if (name == "greaterOrEquals")
        return Comparison{Relation::LessOrEquals, false};
    if (name == "equals")
        return Comparison{Relation::Equals, true};
    return {};
}

bool isConstant(const Node & node)
{
    return node.type == ActionsDAG::ActionType::COLUMN && node.column;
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

/// The order of the values is the order of the comparisons. NaN has no place in it.
bool hasOrder(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::Float64:
            return !isNaN(value.safeGet<Float64>());
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::UInt128:
        case Field::Types::Int128:
        case Field::Types::UInt256:
        case Field::Types::Int256:
        case Field::Types::Bool:
        case Field::Types::Decimal32:
        case Field::Types::Decimal64:
        case Field::Types::Decimal128:
        case Field::Types::Decimal256:
        case Field::Types::String:
        case Field::Types::UUID:
        case Field::Types::IPv4:
        case Field::Types::IPv6:
            return true;
        default:
            return false;
    }
}

/// Values of different kinds are never bounds of one chain. The kind only keeps them apart in the sort:
/// decimals of different scales can overflow when they are compared.
std::pair<size_t, UInt32> getOrderKind(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::Decimal32:
            return {1, value.safeGet<DecimalField<Decimal32>>().getScale()};
        case Field::Types::Decimal64:
            return {1, value.safeGet<DecimalField<Decimal64>>().getScale()};
        case Field::Types::Decimal128:
            return {1, value.safeGet<DecimalField<Decimal128>>().getScale()};
        case Field::Types::Decimal256:
            return {1, value.safeGet<DecimalField<Decimal256>>().getScale()};
        case Field::Types::String:
            return {2, 0};
        case Field::Types::UUID:
            return {3, 0};
        case Field::Types::IPv4:
            return {4, 0};
        case Field::Types::IPv6:
            return {5, 0};
        default:
            return {0, 0};
    }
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
        for (const auto * atom : atoms)
        {
            atom = atom->getWithoutAlias();
            if (addHintedBounds(*atom))
                continue;

            const auto comparison = tryGetComparison(*atom);
            if (!comparison || !hasSettingsOfChain(*atom))
                continue;

            const auto * lower = atom->children[comparison->lower_first ? 0 : 1]->getWithoutAlias();
            const auto * upper = atom->children[comparison->lower_first ? 1 : 0]->getWithoutAlias();
            if (isConstant(*lower) == isConstant(*upper))
            {
                if (!isConstant(*lower) && atom->function_base->getComparisonOrderDomain().isValid()
                    && hasOneValueInRow(lower, one_value_cache) && hasOneValueInRow(upper, one_value_cache))
                    addEdge(lower, upper, comparison->relation, atom);
                continue;
            }

            const bool is_upper = isConstant(*upper);
            const auto * expression = is_upper ? lower : upper;
            if (!hasOneValueInRow(expression, one_value_cache))
                continue;

            /// An equality bounds from both sides.
            const bool is_equality = comparison->relation == Relation::Equals;
            if (auto bound = tryGetBound(expression, is_upper ? upper : lower, comparison->relation, atom))
            {
                known.emplace(expression, bound->constant, bound->relation, is_upper || is_equality);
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
            for (const auto * condition : ActionsDAG::extractConjunctionAtoms(output))
            {
                condition = condition->getWithoutAlias();
                const auto comparison = tryGetComparison(*condition);
                if (!comparison)
                    continue;

                const auto * lower = condition->children[comparison->lower_first ? 0 : 1]->getWithoutAlias();
                const auto * upper = condition->children[comparison->lower_first ? 1 : 0]->getWithoutAlias();
                if (isConstant(*lower) == isConstant(*upper))
                    continue;

                const bool is_upper = isConstant(*upper);
                hinted.emplace(
                    comparison->relation,
                    is_upper || comparison->relation == Relation::Equals,
                    (is_upper ? lower : upper)->result_name,
                    (is_upper ? upper : lower)->result_name);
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
        below[upper].push_back({lower, relation, atom});
        above[lower].push_back({upper, relation, atom});
        if (relation == Relation::Equals)
        {
            below[lower].push_back({upper, relation, atom});
            above[upper].push_back({lower, relation, atom});
        }
    }

    static std::optional<Bound> tryGetBound(const Node * expression, const Node * constant, Relation relation, const Node * atom)
    {
        Bound bound{expression, constant, relation, atom, constant->column->getField(), false};
        if (!atom->function_base->getComparisonOrderDomain().isValid())
        {
            const auto expression_type = removeLowCardinality(expression->result_type);
            const auto constant_type = removeLowCardinality(constant->result_type);
            if (expression_type->isNullable() || !isConvertedToOtherSide(constant_type, expression_type))
                return {};
            /// A time point that does not fit the scale of the expression is not a bound.
            bound.value = isStringOrFixedString(constant_type)
                ? tryConvertFieldToType(bound.value, *expression_type, constant_type.get())
                : tryConvertFieldToTypeExact(bound.value, *expression_type, constant_type.get());
            bound.for_same_type_only = true;
        }

        if (!hasOrder(bound.value))
            return {};
        return bound;
    }

    void derive(VectorWithMemoryTracking<Bound> & bounds, const Edges & edges, bool is_upper, VectorWithMemoryTracking<DerivedBound> & result)
    {
        /// The tightest bound first: an expression takes the first bound that comes to it, a later one follows from it.
        std::ranges::sort(bounds, [&](const Bound & lhs, const Bound & rhs)
        {
            const auto lhs_kind = getOrderKind(lhs.value);
            const auto rhs_kind = getOrderKind(rhs.value);
            if (lhs_kind != rhs_kind)
                return lhs_kind < rhs_kind;
            /// The smaller upper bound and the greater lower bound are the tighter ones, then the stronger relation.
            const auto & smaller = is_upper ? lhs : rhs;
            const auto & greater = is_upper ? rhs : lhs;
            if (accurateLess(smaller.value, greater.value))
                return true;
            return !accurateLess(greater.value, smaller.value) && lhs.relation < rhs.relation;
        });

        struct Step
        {
            const Node * expression;
            Relation relation;
            const Node * atom;
        };

        UnorderedSetWithMemoryTracking<const Node *> bounded;
        VectorWithMemoryTracking<Step> steps;
        for (const auto & bound : bounds)
        {
            if (!bounded.insert(bound.expression).second)
                continue;

            steps.push_back({bound.expression, bound.relation, bound.atom});
            while (!steps.empty())
            {
                const auto step = steps.back();
                steps.pop_back();

                auto it = edges.find(step.expression);
                if (it == edges.end())
                    continue;

                for (const auto & edge : it->second)
                {
                    if (!bounded.insert(edge.to).second)
                        continue;

                    const bool edge_is_stronger = edge.relation < step.relation;
                    const Step next{edge.to, edge_is_stronger ? edge.relation : step.relation, edge_is_stronger ? edge.atom : step.atom};
                    steps.push_back(next);

                    /// By name: `DateTime` types with different time zones are equal, but read a string differently.
                    if (bound.for_same_type_only
                        && removeLowCardinality(edge.to->result_type)->getName() != removeLowCardinality(bound.expression->result_type)->getName())
                        continue;

                    const bool is_known_as_upper = is_upper || next.relation == Relation::Equals;
                    if (!hinted.contains({next.relation, is_known_as_upper, edge.to->result_name, bound.constant->result_name})
                        && known.emplace(edge.to, bound.constant, next.relation, is_known_as_upper).second)
                        result.push_back({edge.to, bound.constant, is_upper, next.atom});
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
    VectorWithMemoryTracking<const Node *> nodes(filters.begin(), filters.end());
    while (!nodes.empty())
    {
        const auto * node = nodes.back();
        nodes.pop_back();
        if (!visited.insert(node).second)
            continue;

        if (tryGetComparison(*node) && !isConstant(*node->children[0]->getWithoutAlias()) && !isConstant(*node->children[1]->getWithoutAlias()))
            return true;
        nodes.insert(nodes.end(), node->children.begin(), node->children.end());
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
