#include <Interpreters/ComparisonGraph.h>

#include <Parsers/IAST.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTFunction.h>

#include <Common/FieldAccurateComparison.h>
#include <Common/NaNUtils.h>

#include <Analyzer/FunctionNode.h>
#include <Analyzer/ConstantNode.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/Utils.h>
#include <DataTypes/hasNullable.h>

#include <Functions/FunctionFactory.h>

#include <Interpreters/convertFieldToType.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int VIOLATED_CONSTRAINT;
}

namespace
{

/// Make function a > b or a >= b
ASTPtr normalizeAtom(const ASTPtr & atom, ContextPtr)
{
    static const std::map<std::string, std::string> inverse_relations =
    {
        {"lessOrEquals", "greaterOrEquals"},
        {"less", "greater"},
    };

    ASTPtr res = atom->clone();
    if (const auto * func = res->as<ASTFunction>())
    {
        if (const auto it = inverse_relations.find(func->name); it != std::end(inverse_relations))
        {
            /// The AST here is not analyzed, so a malformed comparison with the wrong number of
            /// arguments (e.g. `less(x)` from a fuzzed constraint expression) can reach this point.
            /// Only binary comparisons can be normalized by swapping their arguments; anything else
            /// is left unchanged and ignored later, where `arguments.size() == 2` is checked.
            if (func->arguments && func->arguments->children.size() == 2)
            {
                auto new_func = makeASTOperator(it->second, func->arguments->children[1]->clone(), func->arguments->children[0]->clone());
                new_func->setIsOperator(func->isOperator());
                res = new_func;
            }
        }
    }

    return res;
}

QueryTreeNodePtr normalizeAtom(const QueryTreeNodePtr & atom, const ContextPtr & context)
{
    static const std::map<std::string, std::string> inverse_relations =
    {
        {"lessOrEquals", "greaterOrEquals"},
        {"less", "greater"},
    };

    if (const auto * function_node = atom->as<FunctionNode>())
    {
        if (const auto it = inverse_relations.find(function_node->getFunctionName()); it != inverse_relations.end())
        {
            auto inverted_node = function_node->clone();
            auto * inverted_function_node = inverted_node->as<FunctionNode>();
            auto function_resolver = FunctionFactory::instance().get(it->second, context);
            auto & arguments = inverted_function_node->getArguments().getNodes();
            chassert(arguments.size() == 2);
            std::swap(arguments[0], arguments[1]);
            inverted_function_node->resolveAsFunction(function_resolver);
            return inverted_node;
        }
    }

    return atom;
}

const FunctionNode * tryGetFunctionNode(const QueryTreeNodePtr & node)
{
    return node->as<FunctionNode>();
}

const ASTFunction * tryGetFunctionNode(const ASTPtr & node)
{
    return node->as<ASTFunction>();
}

std::string functionName(const QueryTreeNodePtr & node)
{
    return node->as<FunctionNode &>().getFunctionName();
}

std::string functionName(const ASTPtr & node)
{
    return node->as<ASTFunction &>().name;
}

std::optional<Field> tryGetConstantValue(const QueryTreeNodePtr & node)
{
    if (const auto * constant = node->as<ConstantNode>())
        return constant->getValue();

    return {};
}

std::optional<Field> tryGetConstantValue(const ASTPtr & node)
{
    if (const auto * constant = node->as<ASTLiteral>())
        return constant->value;

    return {};
}

template <typename Node>
Field getConstantValue(const Node & node)
{
    const auto constant = tryGetConstantValue(node);
    chassert(constant);
    return std::move(*constant);
}

const auto & getNode(const Analyzer::CNFAtomicFormula & atom)
{
    return atom.node_with_hash.node;
}

const auto & getNode(const CNFQueryAtomicFormula & atom)
{
    return atom.ast;
}

std::string nodeToString(const ASTPtr & ast)
{
    return ast->formatWithSecretsOneLine();
}

std::string nodeToString(const QueryTreeNodePtr & node)
{
    return node->toAST()->formatWithSecretsOneLine();
}

const auto & getArguments(const ASTFunction * function)
{
    return function->arguments->children;
}

const auto & getArguments(const FunctionNode * function)
{
    return function->getArguments().getNodes();
}

/// `accurateLess` and `accurateEquals` compare a `Field` with a `Field` of the same type, and two numbers of any types.
/// A query also compares other pairs, like an `IPv4` and an `IPv6`, after a conversion that the graph does not do.
/// A decimal and a float compare after the decimal is rounded to `Float64`, so the order of the bounds is not exact.
/// `accurateLess` puts a `NaN` after all numbers, but each ordered comparison with a `NaN` is false.
bool canCompare(const Field & lhs, const Field & rhs)
{
    auto is_nan = [](const Field & field)
    {
        return field.getType() == Field::Types::Float64 && isNaN(field.safeGet<Float64>());
    };
    if (is_nan(lhs) || is_nan(rhs))
        return false;

    auto is_float = [](const Field & field) { return field.getType() == Field::Types::Float64; };
    auto is_decimal = [](const Field & field) { return Field::isDecimal(field.getType()); };
    if ((is_decimal(lhs) && is_float(rhs)) || (is_float(lhs) && is_decimal(rhs)))
        return false;

    auto is_number = [](Field::Types::Which type)
    {
        switch (type)
        {
            case Field::Types::Bool:
            case Field::Types::UInt64:
            case Field::Types::Int64:
            case Field::Types::Float64:
            case Field::Types::UInt128:
            case Field::Types::Int128:
            case Field::Types::UInt256:
            case Field::Types::Int256:
                return true;
            default:
                return Field::isDecimal(type);
        }
    };
    return lhs.getType() == rhs.getType() || (is_number(lhs.getType()) && is_number(rhs.getType()));
}

bool less(const Field & lhs, const Field & rhs)
{
    return accurateLess(lhs, rhs);
}

bool greater(const Field & lhs, const Field & rhs)
{
    return less(rhs, lhs);
}

bool equals(const Field & lhs, const Field & rhs)
{
    return accurateEquals(lhs, rhs);
}

ComparisonGraphCompareResult functionNameToCompareResult(const std::string & name)
{
    using enum ComparisonGraphCompareResult;
    static const std::unordered_map<std::string, ComparisonGraphCompareResult> relation_to_compare =
    {
        {"equals", EQUAL},
        {"notEquals", NOT_EQUAL},
        {"less", LESS},
        {"lessOrEquals", LESS_OR_EQUAL},
        {"greaterOrEquals", GREATER_OR_EQUAL},
        {"greater", GREATER},
    };

    const auto it = relation_to_compare.find(name);
    return it == std::end(relation_to_compare) ? UNKNOWN : it->second;
}

ComparisonGraphCompareResult inverseCompareResult(ComparisonGraphCompareResult result)
{
    using enum ComparisonGraphCompareResult;
    static const std::unordered_map<ComparisonGraphCompareResult, ComparisonGraphCompareResult> inverse_relations =
    {
        {NOT_EQUAL, EQUAL},
        {EQUAL, NOT_EQUAL},
        {GREATER_OR_EQUAL, LESS},
        {GREATER, LESS_OR_EQUAL},
        {LESS, GREATER_OR_EQUAL},
        {LESS_OR_EQUAL, GREATER},
        {UNKNOWN, UNKNOWN},
    };
    return inverse_relations.at(result);
}

}

bool comparesStringConstantWithOtherType(const QueryTreeNodePtr & left, const QueryTreeNodePtr & right)
{
    auto is_string = [](const QueryTreeNodePtr & node)
    {
        return isStringOrFixedString(removeLowCardinalityAndNullable(node->getResultType()));
    };
    auto is_string_constant = [&](const QueryTreeNodePtr & node) { return node->as<ConstantNode>() && is_string(node); };
    return (is_string_constant(left) && !is_string(right)) || (is_string_constant(right) && !is_string(left));
}

bool comparesDifferentTypes(const QueryTreeNodePtr & left, const QueryTreeNodePtr & right)
{
    auto needs_equal_types = [](const DataTypePtr & type)
    {
        return anyInTypeTree(
            *type, [](const IDataType & nested) { return isFixedString(nested) || isArray(nested) || isMap(nested) || isInterval(nested); });
    };
    const auto left_type = removeLowCardinalityAndNullable(left->getResultType());
    const auto right_type = removeLowCardinalityAndNullable(right->getResultType());
    return (needs_equal_types(left_type) || needs_equal_types(right_type)) && !left_type->equals(*right_type);
}

bool comparesDateWithDateTime(const QueryTreeNodePtr & left, const QueryTreeNodePtr & right)
{
    auto has_date = [](const QueryTreeNodePtr & node)
    {
        return anyInTypeTree(*node->getResultType(), [](const IDataType & type) { return isDateOrDate32(type); });
    };
    auto has_date_time = [](const QueryTreeNodePtr & node)
    {
        return anyInTypeTree(*node->getResultType(), [](const IDataType & type) { return isDateTimeOrDateTime64(type); });
    };
    return (has_date(left) && has_date_time(right)) || (has_date_time(left) && has_date(right));
}

bool comparesDecimalWithFloat(const QueryTreeNodePtr & left, const QueryTreeNodePtr & right)
{
    auto has_decimal = [](const QueryTreeNodePtr & node)
    {
        return anyInTypeTree(*node->getResultType(), [](const IDataType & type) { return isDecimal(type) || isDateTime64(type); });
    };
    auto has_float = [](const QueryTreeNodePtr & node)
    {
        return anyInTypeTree(*node->getResultType(), [](const IDataType & type) { return isFloat(type); });
    };
    return (has_decimal(left) && has_float(right)) || (has_float(left) && has_decimal(right));
}

bool hasDynamicArgument(const QueryTreeNodePtr & left, const QueryTreeNodePtr & right)
{
    auto has_dynamic = [](const QueryTreeNodePtr & node)
    {
        return anyInTypeTree(*node->getResultType(), [](const IDataType & type) { return isDynamic(type) || isVariant(type); });
    };
    return has_dynamic(left) || has_dynamic(right);
}

template <ComparisonGraphNodeType Node>
ComparisonGraph<Node>::ComparisonGraph(const NodeContainer & atomic_formulas, ContextPtr context)
{
    if (atomic_formulas.empty())
        return;

    static const std::unordered_map<std::string, typename Graph::Edge::Type> relation_to_enum =
    {
        {"equals", Graph::Edge::EQUAL},
        {"greater", Graph::Edge::GREATER},
        {"greaterOrEquals", Graph::Edge::GREATER_OR_EQUAL},
    };

    /// Firstly build an intermediate graph,
    /// in which each vertex corresponds to one expression.
    /// That means that if we have edge (A, B) with type GREATER, then always A > B.
    /// If we have EQUAL relation, then we add both edges (A, B) and (B, A).

    Graph g;
    for (const auto & atom_raw : atomic_formulas)
    {
        const auto atom = normalizeAtom(atom_raw, context);

        auto get_index = [](const Node & node, Graph & nodes_graph) -> std::optional<size_t>
        {
            const auto it = nodes_graph.node_hash_to_component.find(Graph::getHash(node));
            if (it != std::end(nodes_graph.node_hash_to_component))
            {
                if (!std::any_of(
                        std::cbegin(nodes_graph.vertices[it->second].nodes),
                        std::cend(nodes_graph.vertices[it->second].nodes),
                        [node](const Node & constraint_node)
                        {
                            if constexpr (with_ast)
                                return constraint_node->getTreeHash(/*ignore_aliases=*/ true) == node->getTreeHash(/*ignore_aliases=*/ true)
                                    && constraint_node->getColumnName() == node->getColumnName();
                            else
                                return constraint_node->isEqual(*node);
                        }))
                {
                    return {};
                }

                return it->second;
            }

            nodes_graph.node_hash_to_component[Graph::getHash(node)] = nodes_graph.vertices.size();
            nodes_graph.vertices.push_back({{node}, std::nullopt});
            nodes_graph.edges.emplace_back();
            return nodes_graph.vertices.size() - 1;
        };

        const auto * function_node = tryGetFunctionNode(atom);
        if (function_node)
        {
            const auto & arguments = getArguments(function_node);
            if (arguments.size() == 2)
            {
                auto index_left = get_index(arguments[0], g);
                auto index_right = get_index(arguments[1], g);

                if (index_left && index_right)
                {
                    if (const auto it = relation_to_enum.find(functionName(atom)); it != std::end(relation_to_enum))
                    {
                        g.edges[*index_left].push_back({it->second, *index_right});
                        if (it->second == Graph::Edge::EQUAL)
                            g.edges[*index_right].push_back({it->second, *index_left});
                    }
                }
            }
        }
    }

    /// Now expressions A and B are equal, if and only if
    /// we have both paths from A to B and from B to A in graph.
    /// That means that equivalence classes of expressions
    /// are the same as strongly connected components in graph.
    /// So, we find such components and build graph on them.
    /// All expressions from one equivalence class will be stored
    /// in the corresponding vertex of new graph.

    graph = buildGraphFromNodesGraph(g);
    dists = buildDistsFromGraph(graph);
    std::tie(node_const_lower_bound, node_const_upper_bound) = buildConstBounds();

    /// Find expressions that are known to be unequal.
    static const std::unordered_set<String> not_equals_functions = {"notEquals", "greater"};

    /// Explicitly save unequal components.
    /// TODO: Build a graph for unequal components.
    for (const auto & atom_raw : atomic_formulas)
    {
        const auto atom = normalizeAtom(atom_raw, context);

        const auto * function_node = tryGetFunctionNode(atom);
        if (function_node && not_equals_functions.contains(functionName(atom)))
        {
            const auto & arguments = getArguments(function_node);
            if (arguments.size() == 2)
            {
                auto index_left = graph.node_hash_to_component.at(Graph::getHash(arguments[0]));
                auto index_right = graph.node_hash_to_component.at(Graph::getHash(arguments[1]));

                if (index_left == index_right)
                {
                    throw Exception(ErrorCodes::VIOLATED_CONSTRAINT,
                        "Found expression '{}', but its arguments considered equal according to constraints",
                        nodeToString(atom));
                }

                not_equal.emplace(index_left, index_right);
                not_equal.emplace(index_right, index_left);
            }
        }
    }
}

template <ComparisonGraphNodeType Node>
ComparisonGraphCompareResult ComparisonGraph<Node>::pathToCompareResult(Path path, bool inverse)
{
    switch (path)
    {
        case Path::GREATER: return inverse ? ComparisonGraphCompareResult::LESS : ComparisonGraphCompareResult::GREATER;
        case Path::GREATER_OR_EQUAL: return inverse ? ComparisonGraphCompareResult::LESS_OR_EQUAL : ComparisonGraphCompareResult::GREATER_OR_EQUAL;
    }
}

template <ComparisonGraphNodeType Node>
std::optional<typename ComparisonGraph<Node>::Path> ComparisonGraph<Node>::findPath(size_t start, size_t finish) const
{
    const auto it = dists.find(std::make_pair(start, finish));
    if (it == std::end(dists))
        return {};

    /// Since path can be only GREATER or GREATER_OR_EQUALS,
    /// we can strengthen the condition.
    return not_equal.contains({start, finish}) ? Path::GREATER : it->second;
}

template <ComparisonGraphNodeType Node>
ComparisonGraphCompareResult ComparisonGraph<Node>::compare(const Node & left, const Node & right) const
{
    /// An `Enum` compared with a string orders by the `Enum` value, or by the name in an array. The graph has no
    /// relations in these orders, and it compares the constant bounds of the two sides by their `Field`s directly.
    /// A string constant compared with another type is a value of that type, which the bounds do not know.
    /// A `FixedString` compared with another string type is padded with zero bytes. A `Dynamic` compares by its active type.
    /// Intervals of different kinds are converted to one unit, but their bounds are counts of their own units.
    /// A `Date` compared with a `DateTime` is converted to a time, but its bounds count days.
    /// A decimal compared with a float is rounded to `Float64`, but its relations in the graph are exact.
    if constexpr (!with_ast)
    {
        if (mixesEnumAndString(left->getResultType(), right->getResultType()) || comparesStringConstantWithOtherType(left, right)
            || comparesDifferentTypes(left, right) || hasDynamicArgument(left, right) || comparesDateWithDateTime(left, right)
            || comparesDecimalWithFloat(left, right))
            return ComparisonGraphCompareResult::UNKNOWN;
    }

    size_t start = 0;
    size_t finish = 0;

    /// TODO: check full ast
    const auto it_left = graph.node_hash_to_component.find(Graph::getHash(left));
    const auto it_right = graph.node_hash_to_component.find(Graph::getHash(right));

    if (it_left == std::end(graph.node_hash_to_component) || it_right == std::end(graph.node_hash_to_component))
    {
        auto result = ComparisonGraphCompareResult::UNKNOWN;
        {
            const auto left_bound = getConstLowerBound(left);
            const auto right_bound = getConstUpperBound(right);

            if (left_bound && right_bound && canCompare(left_bound->first, right_bound->first))
            {
                if (greater(left_bound->first, right_bound->first))
                    result = ComparisonGraphCompareResult::GREATER;
                else if (equals(left_bound->first, right_bound->first))
                    result = left_bound->second || right_bound->second
                        ? ComparisonGraphCompareResult::GREATER : ComparisonGraphCompareResult::GREATER_OR_EQUAL;
            }
        }
        {
            const auto left_bound = getConstUpperBound(left);
            const auto right_bound = getConstLowerBound(right);

            if (left_bound && right_bound && canCompare(left_bound->first, right_bound->first))
            {
                if (less(left_bound->first, right_bound->first))
                    result = ComparisonGraphCompareResult::LESS;
                else if (equals(left_bound->first, right_bound->first))
                    result = left_bound->second || right_bound->second
                        ? ComparisonGraphCompareResult::LESS : ComparisonGraphCompareResult::LESS_OR_EQUAL;
            }
        }

        return result;
    }

    start = it_left->second;
    finish = it_right->second;


    if (start == finish)
    {
        /// `CHECK a < b` holds for `a = (0, NULL)` and `b = (1, 0)`, but `a = a` is NULL. An equality of two terms holds only without such elements.
        if constexpr (!with_ast)
        {
            const auto type = removeLowCardinalityAndNullable(left->getResultType());
            if (graph.vertices[start].nodes.size() == 1 && isTuple(type) && (hasTypeThatCanContainNulls(type) || hasTypeThatCanContainFloat(type)))
                return ComparisonGraphCompareResult::UNKNOWN;
        }
        return ComparisonGraphCompareResult::EQUAL;
    }

    if (auto path = findPath(start, finish))
        return pathToCompareResult(*path, /*inverse=*/ false);

    if (auto path = findPath(finish, start))
        return pathToCompareResult(*path, /*inverse=*/ true);

    if (not_equal.contains({start, finish}))
        return ComparisonGraphCompareResult::NOT_EQUAL;

    return ComparisonGraphCompareResult::UNKNOWN;
}

template <ComparisonGraphNodeType Node>
bool ComparisonGraph<Node>::isPossibleCompare(ComparisonGraphCompareResult expected, const Node & left, const Node & right) const
{
    using enum ComparisonGraphCompareResult;

    /// See `isAlwaysCompare`: an atom the graph does not know rules nothing out, and comparing its
    /// arguments would fail the query where they cannot be ordered against a constraint's bound.
    if (expected == UNKNOWN)
        return true;

    const auto result = compare(left, right);

    if (result == UNKNOWN)
        return true;

    if (expected == result)
        return true;

    static const std::set<std::pair<ComparisonGraphCompareResult, ComparisonGraphCompareResult>> possible_pairs =
    {
        {EQUAL, LESS_OR_EQUAL},
        {EQUAL, GREATER_OR_EQUAL},
        {LESS_OR_EQUAL, LESS},
        {LESS_OR_EQUAL, EQUAL},
        {LESS_OR_EQUAL, GREATER_OR_EQUAL},
        {LESS_OR_EQUAL, NOT_EQUAL},
        {GREATER_OR_EQUAL, GREATER},
        {GREATER_OR_EQUAL, EQUAL},
        {GREATER_OR_EQUAL, LESS_OR_EQUAL},
        {GREATER_OR_EQUAL, NOT_EQUAL},
        {LESS, LESS},
        {LESS, LESS_OR_EQUAL},
        {LESS, NOT_EQUAL},
        {GREATER, GREATER},
        {GREATER, GREATER_OR_EQUAL},
        {GREATER, NOT_EQUAL},
        {NOT_EQUAL, LESS},
        {NOT_EQUAL, GREATER},
        {NOT_EQUAL, LESS_OR_EQUAL},
        {NOT_EQUAL, GREATER_OR_EQUAL},
    };

    return possible_pairs.contains({expected, result});
}

template <ComparisonGraphNodeType Node>
bool ComparisonGraph<Node>::isAlwaysCompare(ComparisonGraphCompareResult expected, const Node & left, const Node & right) const
{
    using enum ComparisonGraphCompareResult;

    /// The atom is not one of the comparisons the graph knows - `a IN (5, 8, 12)` is one such atom -
    /// so nothing follows from it either way. Answering before the arguments are compared also keeps
    /// their constants out of `compare`, which has no order to put an `IN` list and the scalar bound
    /// of a constraint in and would fail the whole query over it.
    if (expected == UNKNOWN)
        return false;

    const auto result = compare(left, right);

    if (result == UNKNOWN)
        return false;

    if (expected == result)
        return true;

    static const std::set<std::pair<ComparisonGraphCompareResult, ComparisonGraphCompareResult>> possible_pairs =
    {
        {LESS_OR_EQUAL, LESS},
        {LESS_OR_EQUAL, EQUAL},
        {GREATER_OR_EQUAL, GREATER},
        {GREATER_OR_EQUAL, EQUAL},
        {NOT_EQUAL, GREATER},
        {NOT_EQUAL, LESS},
    };

    return possible_pairs.contains({expected, result});
}


template <ComparisonGraphNodeType Node>
typename ComparisonGraph<Node>::NodeContainer ComparisonGraph<Node>::getEqual(const Node & node) const
{
    const auto res = getComponentId(node);
    if (!res)
        return {};
    return getComponent(res.value());
}

template <ComparisonGraphNodeType Node>
std::optional<size_t> ComparisonGraph<Node>::getComponentId(const Node & node) const
{
    const auto hash_it = graph.node_hash_to_component.find(Graph::getHash(node));
    if (hash_it == std::end(graph.node_hash_to_component))
        return {};

    const size_t index = hash_it->second;
    if (std::any_of(
        std::cbegin(graph.vertices[index].nodes),
        std::cend(graph.vertices[index].nodes),
        [node](const Node & constraint_node)
        {
            if constexpr (with_ast)
                return constraint_node->getTreeHash(/*ignore_aliases=*/ true) == node->getTreeHash(/*ignore_aliases=*/ true)
                    && constraint_node->getColumnName() == node->getColumnName();
            else
                return constraint_node->getTreeHash() == node->getTreeHash();
        }))
    {
        return index;
    }

    return {};
}

template <ComparisonGraphNodeType Node>
bool ComparisonGraph<Node>::hasPath(size_t left, size_t right) const
{
    return findPath(left, right) || findPath(right, left);
}

template <ComparisonGraphNodeType Node>
typename ComparisonGraph<Node>::NodeContainer ComparisonGraph<Node>::getComponent(size_t id) const
{
    return graph.vertices[id].nodes;
}

template <ComparisonGraphNodeType Node>
bool GraphComponent<Node>::EqualComponent::hasConstant() const
{
    return constant_index.has_value();
}

template <ComparisonGraphNodeType Node>
Node GraphComponent<Node>::EqualComponent::getConstant() const
{
    chassert(constant_index);
    return nodes[*constant_index];
}

template <ComparisonGraphNodeType Node>
void GraphComponent<Node>::EqualComponent::buildConstants()
{
    constant_index.reset();
    for (size_t i = 0; i < nodes.size(); ++i)
    {
        if (tryGetConstantValue(nodes[i]))
        {
            constant_index = i;
            return;
        }
    }
}

template <ComparisonGraphNodeType Node>
ComparisonGraphCompareResult ComparisonGraph<Node>::atomToCompareResult(const Formula & atom)
{
    const auto & node = getNode(atom);
    if (tryGetFunctionNode(node) != nullptr)
    {
        auto expected = functionNameToCompareResult(functionName(node));
        if (atom.negative)
            expected = inverseCompareResult(expected);
        return expected;
    }

    return ComparisonGraphCompareResult::UNKNOWN;
}

template <ComparisonGraphNodeType Node>
std::optional<Node> ComparisonGraph<Node>::getEqualConst(const Node & node) const
{
    const auto hash_it = graph.node_hash_to_component.find(Graph::getHash(node));
    if (hash_it == std::end(graph.node_hash_to_component))
        return std::nullopt;

    const size_t index = hash_it->second;

    if (!graph.vertices[index].hasConstant())
        return std::nullopt;

    if constexpr (with_ast)
        return graph.vertices[index].getConstant();
    else
    {
        const auto & equal_constant = graph.vertices[index].getConstant();

        /// `CHECK f = 0` holds for `f = -0`, but `1 / f` is `-inf` and `1 / 0` is `inf`.
        if (hasTypeThatCanContainFloat(node->getResultType()))
            return std::nullopt;

        /// `CHECK e = n AND n = '9'` makes `e` equal to the number 9, but '9' cast to the `Enum` of `e` is the name '9'.
        if (mixesEnumAndString(equal_constant->getResultType(), node->getResultType()))
            return std::nullopt;

        /// `CHECK e = 1.0` gives `e` a `Float64` constant, which has no exact conversion to the `Enum` of `e`.
        const auto type = node->getResultType();
        Field constant = tryConvertFieldToTypeExact(getConstantValue(equal_constant), *type, equal_constant->getResultType().get());
        if (constant.isNull())
            return std::nullopt;

        /// The value already has the type of `node`. A second conversion is not supported for some types, like intervals.
        return std::make_shared<ConstantNode>(ConstantValue(constant, type));
    }
}

template <ComparisonGraphNodeType Node>
std::optional<std::pair<Field, bool>> ComparisonGraph<Node>::getConstUpperBound(const Node & node) const
{
    if (const auto constant = tryGetConstantValue(node))
        return std::make_pair(*constant, false);

    const auto it = graph.node_hash_to_component.find(Graph::getHash(node));
    if (it == std::end(graph.node_hash_to_component))
        return std::nullopt;

    const size_t to = it->second;
    const ssize_t from = node_const_upper_bound[to];
    if (from == -1)
        return  std::nullopt;

    return std::make_pair(getConstantValue(graph.vertices[from].getConstant()), dists.at({from, to}) == Path::GREATER);
}

template <ComparisonGraphNodeType Node>
std::optional<std::pair<Field, bool>> ComparisonGraph<Node>::getConstLowerBound(const Node & node) const
{
    if (const auto constant = tryGetConstantValue(node))
        return std::make_pair(*constant, false);

    const auto it = graph.node_hash_to_component.find(Graph::getHash(node));
    if (it == std::end(graph.node_hash_to_component))
        return std::nullopt;

    const size_t from = it->second;
    const ssize_t to = node_const_lower_bound[from];
    if (to == -1)
        return std::nullopt;

    return std::make_pair(getConstantValue(graph.vertices[to].getConstant()), dists.at({from, to}) == Path::GREATER);
}

template <ComparisonGraphNodeType Node>
void ComparisonGraph<Node>::dfsOrder(const Graph & nodes_graph, size_t v, std::vector<bool> & visited, std::vector<size_t> & order)
{
    visited[v] = true;
    for (const auto & edge : nodes_graph.edges[v])
        if (!visited[edge.to])
            dfsOrder(nodes_graph, edge.to, visited, order);

    order.push_back(v);
}

template <ComparisonGraphNodeType Node>
typename ComparisonGraph<Node>::Graph ComparisonGraph<Node>::reverseGraph(const Graph & nodes_graph)
{
    Graph g;
    g.node_hash_to_component = nodes_graph.node_hash_to_component;
    g.vertices = nodes_graph.vertices;
    g.edges.resize(g.vertices.size());

    for (size_t v = 0; v < nodes_graph.vertices.size(); ++v)
        for (const auto & edge : nodes_graph.edges[v])
            g.edges[edge.to].push_back({edge.type, v});

    return g;
}

template <ComparisonGraphNodeType Node>
std::vector<typename ComparisonGraph<Node>::NodeContainer> ComparisonGraph<Node>::getVertices() const
{
    std::vector<NodeContainer> result;
    for (const auto & vertex : graph.vertices)
    {
        result.emplace_back();
        for (const auto & node : vertex.nodes)
            result.back().push_back(node);
    }
    return result;
}

template <ComparisonGraphNodeType Node>
void ComparisonGraph<Node>::dfsComponents(
    const Graph & reversed_graph, size_t v,
    OptionalIndices & components, size_t component)
{
    components[v] = component;
    for (const auto & edge : reversed_graph.edges[v])
        if (!components[edge.to])
            dfsComponents(reversed_graph, edge.to, components, component);
}

template <ComparisonGraphNodeType Node>
typename ComparisonGraph<Node>::Graph ComparisonGraph<Node>::buildGraphFromNodesGraph(const Graph & nodes_graph)
{
    /// Find strongly connected component by using 2 dfs traversals.
    /// https://en.wikipedia.org/wiki/Kosaraju%27s_algorithm
    const auto n = nodes_graph.vertices.size();

    std::vector<size_t> order;
    {
        std::vector<bool> visited(n, false);
        for (size_t v = 0; v < n; ++v)
        {
            if (!visited[v])
                dfsOrder(nodes_graph, v, visited, order);
        }
    }

    OptionalIndices components(n);
    size_t component = 0;
    {
        const Graph reversed_graph = reverseGraph(nodes_graph);
        for (auto it = order.rbegin(); it != order.rend(); ++it)
        {
            if (!components[*it])
            {
                dfsComponents(reversed_graph, *it, components, component);
                ++component;
            }
        }
    }

    Graph result;
    result.vertices.resize(component);
    result.edges.resize(component);
    for (const auto & [hash, index] : nodes_graph.node_hash_to_component)
    {
        chassert(components[index]);
        result.node_hash_to_component[hash] = *components[index];
        result.vertices[*components[index]].nodes.insert(
            std::end(result.vertices[*components[index]].nodes),
            std::begin(nodes_graph.vertices[index].nodes),
            std::end(nodes_graph.vertices[index].nodes)); // asts_graph has only one ast per vertex
    }

    /// Calculate constants
    for (auto & vertex : result.vertices)
        vertex.buildConstants();

    /// For each edge in initial graph, we add an edge between components in condensation graph.
    for (size_t v = 0; v < n; ++v)
    {
        for (const auto & edge : nodes_graph.edges[v])
            result.edges[*components[v]].push_back({edge.type, *components[edge.to]});

        /// TODO: make edges unique (left most strict)
    }

    /// If we have constansts in two components, we can compare them and add and extra edge.
    for (size_t v = 0; v < result.vertices.size(); ++v)
    {
        for (size_t u = 0; u < result.vertices.size(); ++u)
        {
            if (v != u && result.vertices[v].hasConstant() && result.vertices[u].hasConstant())
            {
                const auto left = getConstantValue(result.vertices[v].getConstant());
                const auto right = getConstantValue(result.vertices[u].getConstant());

                /// Only GREATER. Equal constant fields = equal literals so it was already considered above.
                if (canCompare(left, right) && greater(left, right))
                    result.edges[v].push_back({Graph::Edge::GREATER, u});
            }
        }
    }

    return result;
}

template <ComparisonGraphNodeType Node>
std::map<std::pair<size_t, size_t>, typename ComparisonGraph<Node>::Path> ComparisonGraph<Node>::buildDistsFromGraph(const Graph & g)
{
    /// Min path : -1 means GREATER, 0 means GREATER_OR_EQUALS.
    /// We use Floyd–Warshall algorithm to find distances between all pairs of vertices.
    /// https://en.wikipedia.org/wiki/Floyd–Warshall_algorithm

    constexpr auto inf = std::numeric_limits<Int8>::max();
    const size_t n = g.vertices.size();
    std::vector<std::vector<Int8>> results(n, std::vector<Int8>(n, inf));

    for (size_t v = 0; v < n; ++v)
    {
        results[v][v] = 0;
        for (const auto & edge : g.edges[v])
            results[v][edge.to] = std::min(results[v][edge.to], static_cast<Int8>(edge.type == Graph::Edge::GREATER ? -1 : 0));
    }

    for (size_t k = 0; k < n; ++k)
        for (size_t v = 0; v < n; ++v)
            for (size_t u = 0; u < n; ++u)
                if (results[v][k] != inf && results[k][u] != inf)
                    results[v][u] = std::min({results[v][u], results[v][k], results[k][u]});

    std::map<std::pair<size_t, size_t>, Path> path;
    for (size_t v = 0; v < n; ++v)
        for (size_t u = 0; u < n; ++u)
            if (results[v][u] != inf)
                path[std::make_pair(v, u)] = (results[v][u] == -1 ? Path::GREATER : Path::GREATER_OR_EQUAL);

    return path;
}

template <ComparisonGraphNodeType Node>
std::pair<std::vector<ssize_t>, std::vector<ssize_t>> ComparisonGraph<Node>::buildConstBounds() const
{
    const size_t n = graph.vertices.size();
    std::vector<ssize_t> lower(n, -1);
    std::vector<ssize_t> upper(n, -1);

    auto get_value = [this](const size_t vertex) -> Field
    {
        return getConstantValue(graph.vertices[vertex].getConstant());
    };

    for (const auto & [edge, path] : dists)
    {
        const auto [from, to] = edge;

        if (graph.vertices[to].hasConstant())
        {
            /// Each bound holds, so a bound that cannot be compared with the current one does not replace it.
            if (lower[from] == -1
                || (canCompare(get_value(to), get_value(lower[from]))
                    && (greater(get_value(to), get_value(lower[from]))
                        || (equals(get_value(to), get_value(lower[from])) && path == Path::GREATER))))
                lower[from] = to;
        }

        if (graph.vertices[from].hasConstant())
        {
            if (upper[to] == -1
                || (canCompare(get_value(from), get_value(upper[to]))
                    && (less(get_value(from), get_value(upper[to]))
                        || (equals(get_value(from), get_value(upper[to])) && path == Path::GREATER))))
                upper[to] = from;
        }
    }

    return {std::move(lower), std::move(upper)};
}

template struct GraphComponent<ASTPtr>;
template struct GraphComponent<QueryTreeNodePtr>;
template class ComparisonGraph<ASTPtr>;
template class ComparisonGraph<QueryTreeNodePtr>;

}
