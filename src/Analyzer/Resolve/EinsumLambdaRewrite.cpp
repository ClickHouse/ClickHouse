#include <Analyzer/Resolve/EinsumLambdaRewrite.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/IdentifierNode.h>
#include <Analyzer/LambdaNode.h>
#include <Analyzer/ListNode.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <base/scope_guard.h>

#include <functional>
#include <optional>
#include <set>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// An element of a tensor in the expression: a chain of subscripts where some subscripts are indices.
struct TensorElement
{
    /// The array with the subscripts that are not indices applied to it.
    QueryTreeNodePtr tensor;
    /// The indices in the remaining subscripts, in their order.
    std::vector<size_t> indices;
};

void collectIdentifierNames(const IQueryTreeNode & node, std::unordered_set<String> & names)
{
    checkStackSize();

    /// An alias is a name in the scope of the lambda function as well, a generated name must not clash with it.
    if (node.hasAlias())
        names.insert(node.getAlias());

    if (const auto * identifier = node.as<IdentifierNode>())
    {
        names.insert(identifier->getIdentifier().getFullName());
        for (const auto & part : identifier->getIdentifier().getParts())
            names.insert(part);
    }
    if (const auto * column = node.as<ColumnNode>())
        names.insert(column->getColumnName());
    if (const auto * lambda = node.as<LambdaNode>())
        for (const auto & name : lambda->getArguments().getNames())
            names.insert(name);

    for (const auto & child : node.getChildren())
        if (child)
            collectIdentifierNames(*child, names);
}

/// Whether an alias can bind a name to a function: the analyzer looks up the names of functions among the aliases of lambda
/// functions and of identifiers, because an identifier, like `f` in `f AS g`, can refer to a lambda function.
bool isFunctionAliasExpression(const IQueryTreeNode & node)
{
    return node.getNodeType() == QueryTreeNodeType::LAMBDA || node.getNodeType() == QueryTreeNodeType::IDENTIFIER;
}

/// Whether the name can be bound to a function by an alias anywhere in the expression,
/// like `((x, y) -> x + y) AS arrayElement` or `f AS arrayElement`.
bool hasFunctionAlias(const IQueryTreeNode & node, const String & name)
{
    checkStackSize();

    if (node.getAlias() == name && isFunctionAliasExpression(node))
        return true;
    for (const auto & child : node.getChildren())
        if (child && hasFunctionAlias(*child, name))
            return true;
    return false;
}

/// A name that is not in `used_names`, for a parameter of a lambda function that must not shadow anything.
String getUnusedName(const String & prefix, const std::unordered_set<String> & used_names)
{
    String name = prefix;
    for (size_t suffix = 1; used_names.contains(name); ++suffix)
        name = prefix + std::to_string(suffix);
    return name;
}

const FunctionNode * asArrayElement(const IQueryTreeNode & node)
{
    const auto * function = node.as<FunctionNode>();
    if (function && function->getFunctionName() == "arrayElement" && function->getArguments().getNodes().size() == 2)
        return function;
    return nullptr;
}

/// Collects the names in the lambda functions bound in the query outside of the lambda function of einsum, and in the SQL user
/// defined functions, that are called in the expression, also transitively: their expressions are resolved where they are called,
/// so a generated parameter with the same name as a free name in them would capture it.
void collectNamesOfCalledFunctions(
    const IQueryTreeNode & node,
    const ScopedFunctionLookup & get_called_lambda,
    std::unordered_set<String> & names,
    std::unordered_set<String> & visited_functions)
{
    checkStackSize();

    /// A function is called by its name, like `f(x)`, or passed to a higher-order function by an identifier, like `arrayMap(f, arr)`.
    String called_name;
    if (const auto * function = node.as<FunctionNode>())
        called_name = function->getFunctionName();
    else if (const auto * identifier = node.as<IdentifierNode>(); identifier && identifier->getIdentifier().isShort())
        called_name = identifier->getIdentifier().getFullName();

    if (!called_name.empty() && visited_functions.insert(called_name).second)
    {
        if (auto called_lambda = get_called_lambda(called_name))
        {
            collectIdentifierNames(*called_lambda, names);
            collectNamesOfCalledFunctions(*called_lambda, get_called_lambda, names, visited_functions);
        }
    }

    for (const auto & child : node.getChildren())
        if (child)
            collectNamesOfCalledFunctions(*child, get_called_lambda, names, visited_functions);
}

/// Collects the names that a called function binds: the parameters of its lambda functions and its aliases, also in the
/// functions that it calls, transitively. A lambda function passed to it as an argument is resolved where it is called,
/// so a free name of the argument with one of these names refers to the binding inside the called function.
void collectBoundNamesOfCalledFunction(
    const IQueryTreeNode & node,
    const ScopedFunctionLookup & get_called_lambda,
    std::unordered_set<String> & names,
    std::unordered_set<String> & visited_functions)
{
    checkStackSize();

    if (node.hasAlias())
        names.insert(node.getAlias());
    if (const auto * lambda = node.as<LambdaNode>())
        for (const auto & name : lambda->getArguments().getNames())
            names.insert(name);

    String called_name;
    if (const auto * function = node.as<FunctionNode>())
        called_name = function->getFunctionName();
    else if (const auto * identifier = node.as<IdentifierNode>(); identifier && identifier->getIdentifier().isShort())
        called_name = identifier->getIdentifier().getFullName();

    if (!called_name.empty() && visited_functions.insert(called_name).second)
        if (auto called_lambda = get_called_lambda(called_name))
            collectBoundNamesOfCalledFunction(*called_lambda, get_called_lambda, names, visited_functions);

    for (const auto & child : node.getChildren())
        if (child)
            collectBoundNamesOfCalledFunction(*child, get_called_lambda, names, visited_functions);
}

/// Collects every name that an expression uses: its identifiers, the names of the functions that it calls, and the same names
/// in the lambda functions bound in the query and in the SQL user defined functions that it calls, also transitively, because
/// their expressions are resolved where they are called. Used to check that none of them is bound by a called function.
void collectNamesUsedByExpression(
    const IQueryTreeNode & node,
    const ScopedFunctionLookup & get_called_lambda,
    std::unordered_set<String> & names,
    std::unordered_set<String> & visited_functions)
{
    checkStackSize();

    if (node.hasAlias())
        names.insert(node.getAlias());
    if (const auto * column = node.as<ColumnNode>())
        names.insert(column->getColumnName());
    if (const auto * lambda = node.as<LambdaNode>())
        for (const auto & name : lambda->getArguments().getNames())
            names.insert(name);

    String called_name;
    if (const auto * function = node.as<FunctionNode>())
    {
        called_name = function->getFunctionName();
        names.insert(called_name);
    }
    else if (const auto * identifier = node.as<IdentifierNode>())
    {
        names.insert(identifier->getIdentifier().getFullName());
        for (const auto & part : identifier->getIdentifier().getParts())
            names.insert(part);
        if (identifier->getIdentifier().isShort())
            called_name = identifier->getIdentifier().getFullName();
    }

    if (!called_name.empty() && visited_functions.insert(called_name).second)
        if (auto called_lambda = get_called_lambda(called_name))
            collectNamesUsedByExpression(*called_lambda, get_called_lambda, names, visited_functions);

    for (const auto & child : node.getChildren())
        if (child)
            collectNamesUsedByExpression(*child, get_called_lambda, names, visited_functions);
}

/// Whether the expression has a lambda function inside, like a function composition `(x -> a[i]) | (y -> y)`.
bool containsLambda(const IQueryTreeNode & node)
{
    checkStackSize();

    if (node.getNodeType() == QueryTreeNodeType::LAMBDA)
        return true;
    for (const auto & child : node.getChildren())
        if (child && containsLambda(*child))
            return true;
    return false;
}

QueryTreeNodePtr makeFunction(const String & name, QueryTreeNodes arguments)
{
    auto function = std::make_shared<FunctionNode>(name);
    function->getArguments().getNodes() = std::move(arguments);
    return function;
}

/** Applies the subscripts to the array, where `nullptr` means all elements of a dimension, like `arr[][1]` does.
  * The trailing `nullptr` subscripts are omitted: arr[1][][] is arr[1].
  */
QueryTreeNodePtr applySubscripts(QueryTreeNodePtr array, std::span<const QueryTreeNodePtr> subscripts, size_t depth = 0)
{
    checkStackSize();

    for (size_t i = 0; i < subscripts.size(); ++i)
    {
        if (subscripts[i])
        {
            array = makeFunction("arrayElement", {std::move(array), subscripts[i]->clone()});
            continue;
        }

        auto rest = subscripts.subspan(i + 1);
        if (std::all_of(rest.begin(), rest.end(), [](const QueryTreeNodePtr & subscript) { return !subscript; }))
            return array;

        std::unordered_set<String> used_names;
        for (const auto & subscript : rest)
            if (subscript)
                collectIdentifierNames(*subscript, used_names);
        /// Different names for the nested lambdas, so that they are readable.
        static constexpr std::array<std::string_view, 4> names{"x", "y", "z", "w"};
        String name = getUnusedName(String(names[depth % names.size()]), used_names);

        auto body = applySubscripts(std::make_shared<IdentifierNode>(Identifier{name}), rest, depth + 1);
        auto lambda = std::make_shared<LambdaNode>(std::make_shared<LambdaArgumentsNode>(Names{name}), std::move(body), /*is_operator=*/ true);
        return makeFunction("arrayMap", {std::move(lambda), std::move(array)});
    }
    return array;
}

/// Whether the subscript can have a free name that is not visible in its syntax: a call of a function can be a call
/// of a lambda function, like `f` in `WITH y -> y + x AS f`, whose expression is resolved where it is called.
bool containsFunction(const IQueryTreeNode & node)
{
    checkStackSize();

    switch (node.getNodeType())
    {
        case QueryTreeNodeType::FUNCTION:
        case QueryTreeNodeType::LAMBDA:
        case QueryTreeNodeType::QUERY:
        case QueryTreeNodeType::UNION:
            return true;
        default:
            break;
    }
    for (const auto & child : node.getChildren())
        if (child && containsFunction(*child))
            return true;
    return false;
}

/** Like `applySubscripts`, but the subscripts after the first `nullptr` that are not constants are calculated outside
  * of the generated lambda functions, if one of them contains a function, so that a generated parameter cannot capture a free name:
  *   arr[][f(0)] -> arrayMap((b, s1) -> arrayMap(x -> x[s1], b), [arr], [f(0)])[1]
  * Then the generated lambda functions contain only the generated names.
  */
/// Whether `applySubscriptsWithoutCapture` calculates the subscripts outside of the generated lambda functions,
/// wrapping them and the array in the calls of `array`.
bool subscriptsAreHoisted(std::span<const QueryTreeNodePtr> subscripts)
{
    auto first_empty = std::find(subscripts.begin(), subscripts.end(), nullptr);
    return std::any_of(first_empty, subscripts.end(),
        [](const QueryTreeNodePtr & subscript) { return subscript && containsFunction(*subscript); });
}

QueryTreeNodePtr applySubscriptsWithoutCapture(QueryTreeNodePtr array, std::span<const QueryTreeNodePtr> subscripts)
{
    if (!subscriptsAreHoisted(subscripts))
        return applySubscripts(std::move(array), subscripts);

    auto first_empty = std::find(subscripts.begin(), subscripts.end(), nullptr);
    array = applySubscripts(std::move(array), subscripts.first(first_empty - subscripts.begin()));

    Names names{"b"};
    QueryTreeNodes arguments{nullptr, makeFunction("array", {std::move(array)})};
    QueryTreeNodes rest;
    for (auto it = first_empty; it != subscripts.end(); ++it)
    {
        if (!*it || (*it)->getNodeType() == QueryTreeNodeType::CONSTANT)
        {
            rest.push_back(*it);
            continue;
        }
        names.push_back("s" + std::to_string(names.size()));
        arguments.push_back(makeFunction("array", {(*it)->clone()}));
        rest.push_back(std::make_shared<IdentifierNode>(Identifier{names.back()}));
    }

    auto body = applySubscripts(std::make_shared<IdentifierNode>(Identifier{"b"}), rest);
    arguments[0] = std::make_shared<LambdaNode>(std::make_shared<LambdaArgumentsNode>(names), std::move(body), /*is_operator=*/ true);
    return makeFunction("arrayElement", {makeFunction("arrayMap", std::move(arguments)), std::make_shared<ConstantNode>(Field(UInt64(1)))});
}

bool isSubquery(const IQueryTreeNode & node)
{
    return node.getNodeType() == QueryTreeNodeType::QUERY || node.getNodeType() == QueryTreeNodeType::UNION;
}

/// The aliases of a scope of the lambda function of einsum or of a lambda function inside it.
/// An alias defined inside a nested lambda function is visible only there, and the parameters of a nested lambda function
/// hide the aliases with the same names from the outer scopes.
struct AliasScope
{
    /// The nodes are owned, because the elements of tensors are replaced in the expression while the scope is used.
    std::unordered_map<String, QueryTreeNodePtr> aliases;
    std::unordered_set<String> parameters;
    /// The parameters are known to be values, not functions: the lambda function is an argument of a builtin function.
    /// The analyzer does not look at such a parameter when it resolves the name of a called function.
    bool parameters_are_scalars = false;
    /// The indices of einsum, in the scope of the lambda function of einsum.
    const Names * indices = nullptr;
    const AliasScope * parent = nullptr;
};

/// Collects the aliases of the scope, without the nested lambda functions and subqueries, which have their own scopes.
void collectScopeAliases(const QueryTreeNodePtr & node, AliasScope & scope)
{
    checkStackSize();

    if (node->hasAlias())
        scope.aliases.emplace(node->getAlias(), node);
    if (node->getNodeType() == QueryTreeNodeType::LAMBDA || isSubquery(*node))
        return;
    for (const auto & child : node->getChildren())
        if (child)
            collectScopeAliases(child, scope);
}

/// The scope of the expression of a nested lambda function inside `parent`.
AliasScope makeLambdaScope(const LambdaNode & lambda, const AliasScope & parent)
{
    AliasScope scope;
    scope.parent = &parent;
    for (const auto & name : lambda.getArguments().getNames())
        scope.parameters.insert(name);
    collectScopeAliases(lambda.getExpression(), scope);
    return scope;
}

/// The scope of a subquery inside `parent`: the aliases inside the subquery are visible only there.
AliasScope makeSubqueryScope(const IQueryTreeNode & subquery, const AliasScope & parent)
{
    AliasScope scope;
    scope.parent = &parent;
    for (const auto & child : subquery.getChildren())
        if (child)
            collectScopeAliases(child, scope);
    return scope;
}

/// The expression of the alias visible in `scope` and the scope where it is defined, or nullptr if the name is not an alias.
std::pair<const IQueryTreeNode *, const AliasScope *> findAlias(const String & name, const AliasScope & scope)
{
    for (const AliasScope * current = &scope; current; current = current->parent)
    {
        if (current->parameters.contains(name))
            return {nullptr, nullptr};
        if (auto it = current->aliases.find(name); it != current->aliases.end())
            return {it->second.get(), current};
    }
    return {nullptr, nullptr};
}

/// What a call of a function with a name refers to in a scope inside the lambda function of einsum.
struct FunctionBinding
{
    /// The name refers to a lambda function, not to a builtin function.
    bool is_lambda = false;
    /// The name is bound by an alias inside the lambda function of einsum, so it means something else outside of it.
    bool is_local = false;
    /// The name is a parameter of a nested lambda function, and it is unknown if the parameter is a function or a value,
    /// like `f` in `invoke(f -> f(0), x -> [x])` with `(g, h) -> g(h) AS invoke`. It is assumed to be a function.
    bool is_ambiguous_parameter = false;
    /// The lambda function inside the lambda function of einsum, if the name refers to it.
    const IQueryTreeNode * lambda = nullptr;
    /// The name of the function bound outside of the lambda function of einsum (or of a builtin function) which is called,
    /// if the name refers to it: the name itself, or the identifier of a local alias, like `f` in `f AS g`.
    String outer_name;
};

FunctionBinding resolveFunctionNameImpl(
    const String & name,
    const AliasScope & scope,
    const ScopedFunctionLookup & is_scoped_function,
    std::unordered_set<const IQueryTreeNode *> & visited)
{
    for (const AliasScope * current = &scope; current; current = current->parent)
    {
        /// A parameter of a nested lambda function can be a lambda function, like `f` in `invoke(f -> f(0), x -> [x])`.
        /// A parameter that is a value, like `x` in `arrayMap(x -> ..., arr)`, does not hide a function, as in the analyzer.
        if (current->parameters.contains(name) && !current->parameters_are_scalars)
        {
            FunctionBinding binding;
            binding.is_lambda = true;
            binding.is_local = true;
            binding.is_ambiguous_parameter = true;
            return binding;
        }

        auto it = current->aliases.find(name);
        if (it == current->aliases.end() || !isFunctionAliasExpression(*it->second))
            continue;

        const IQueryTreeNode * expression = it->second.get();
        if (expression->getNodeType() == QueryTreeNodeType::LAMBDA)
        {
            FunctionBinding binding;
            binding.is_lambda = true;
            binding.is_local = true;
            binding.lambda = expression;
            return binding;
        }

        /// An alias of an identifier, the identifier is looked up as a function in the scope of the alias.
        const auto & identifier = expression->as<const IdentifierNode &>().getIdentifier();
        if (!identifier.isShort() || !visited.insert(expression).second)
        {
            FunctionBinding binding;
            binding.is_local = true;
            return binding;
        }

        auto target = resolveFunctionNameImpl(identifier.getFullName(), *current, is_scoped_function, visited);
        if (target.is_local || target.is_lambda)
        {
            target.is_local = true;
            return target;
        }

        /// The identifier is not a function, like a value `x` in `arrayMap(x -> (x AS g) + g(0), arr)`,
        /// so the analyzer does not use the alias and looks up the name further.
    }

    FunctionBinding binding;
    binding.is_lambda = is_scoped_function(name) != nullptr;
    binding.outer_name = name;
    return binding;
}

/** Looks up the name of a function like the analyzer does: among the aliases of lambda functions and of identifiers
  * (see `isFunctionAliasExpression`), following the chains of aliases like `f AS g, g AS multiply`, and then among the functions
  * bound in the query outside of the lambda function of einsum (`is_scoped_function`). A scalar alias with the name of a function
  * does not hide the function, and neither does an alias of an identifier which is not a function.
  */
FunctionBinding resolveFunctionName(
    const String & name, const AliasScope & scope, const ScopedFunctionLookup & is_scoped_function)
{
    std::unordered_set<const IQueryTreeNode *> visited;
    return resolveFunctionNameImpl(name, scope, is_scoped_function, visited);
}

/// Whether the name is a parameter of a nested lambda function or an alias visible in `scope`.
/// The aliases of the scopes are only looked up by their names here, the expressions are not used.
bool isLocalName(const String & name, const AliasScope & scope)
{
    for (const AliasScope * current = &scope; current; current = current->parent)
        if (current->parameters.contains(name) || current->aliases.contains(name))
            return true;
    return false;
}

/// Whether the name is an index of einsum: a parameter of the lambda function of einsum.
/// The nested lambda functions cannot have parameters with the names of the indices.
bool isIndexName(const String & name, const AliasScope & scope)
{
    for (const AliasScope * current = &scope; current; current = current->parent)
        if (current->indices && std::find(current->indices->begin(), current->indices->end(), name) != current->indices->end())
            return true;
    return false;
}

/** The expressions of the called functions are expanded at every call, so a function that calls another one twice,
  * and so on, makes the number of visited nodes grow exponentially with the size of the query. It is limited
  * by `max_expanded_ast_elements`, like the size of the query tree after the expansion in the analyzer.
  * The limit is for the whole rewrite, because the called functions are expanded at every call, and there can be many calls.
  */
struct ExpansionBudget
{
    size_t visited_nodes = 0;
    size_t max_visited_nodes = 0;

    void visitNode()
    {
        ++visited_nodes;
        if (visited_nodes > max_visited_nodes)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Query tree is too big. Maximum: {}", max_visited_nodes);
    }
};

/// The names bound inside an expression while its free names are collected: the parameters of the lambda functions
/// and the aliases of the scopes (of the lambda functions and of the subqueries) around the current node.
struct BoundNames
{
    explicit BoundNames(ExpansionBudget & budget_) : budget(budget_) {}

    /// The number of bindings of a name, because a name can be bound in several nested scopes.
    std::unordered_map<String, size_t> values;
    /// The names that are bound as functions as well: the parameters and the aliases of lambda functions and of identifiers
    /// (see `isFunctionAliasExpression`). A scalar alias with the name of a function does not hide the function.
    std::unordered_map<String, size_t> functions;
    /// The nodes whose aliases are bound now.
    std::unordered_set<const IQueryTreeNode *> aliased_nodes;
    /// The lambda functions that are arguments of builtin functions: their parameters are values, not functions,
    /// and the analyzer does not look at them when it resolves the name of a called function (see `AliasScope::parameters_are_scalars`).
    std::unordered_set<const IQueryTreeNode *> lambdas_with_scalar_parameters;
    /// The called functions that are being expanded now, to stop at a recursion.
    std::unordered_set<String> expanded_functions;
    /// For the lambda functions bound in the query which are expanded at a call now: whether each of their parameters
    /// can be a function, by the argument of the call. The analyzer does not look at a parameter when it resolves the name
    /// of a called function if the argument is a value, like `x` in `x -> ((x AS g) + g(0))` called as `f(0)`.
    std::unordered_map<const IQueryTreeNode *, std::vector<bool>> called_lambda_function_parameters;
    ExpansionBudget & budget;

    void visitNode() { budget.visitNode(); }

    void bindScalarParameter(const String & name)
    {
        ++values[name];
    }

    void unbindScalarParameter(const String & name)
    {
        --values[name];
    }

    [[nodiscard]] bool hasValue(const String & name) const
    {
        auto it = values.find(name);
        return it != values.end() && it->second;
    }

    [[nodiscard]] bool hasFunction(const String & name) const
    {
        auto it = functions.find(name);
        return it != functions.end() && it->second;
    }

    void bindParameter(const String & name)
    {
        ++values[name];
        ++functions[name];
    }

    void unbindParameter(const String & name)
    {
        --values[name];
        --functions[name];
    }

    /// Enters the scope of the alias of a node and binds it. It is bound as a function if the node is a lambda function,
    /// or an identifier which is bound as a function itself, like `f` in `f AS g` with a parameter `f` of a lambda function
    /// passed to a lambda function bound in the query. The analyzer looks up the identifier of the alias of a called function
    /// as a function, and if it is not a function, like a scalar `x` in `x -> ((x AS g) + g(0))`, then `g` is looked up further
    /// and calls the outer function. `identifier_is_outer_function` is for an identifier which is not bound inside and names
    /// a function bound in the query outside, like `h` in `h AS g` with `WITH x -> 7 AS h`: then the alias is a function as well,
    /// and the free names of that function are collected where its identifier is used.
    void enterAliasScope(const IQueryTreeNode & node, bool identifier_is_outer_function = false)
    {
        bool is_function = node.getNodeType() == QueryTreeNodeType::LAMBDA;
        if (const auto * identifier = node.as<IdentifierNode>(); identifier && identifier->getIdentifier().isShort())
            is_function = identifier_is_outer_function || hasFunction(identifier->getIdentifier().getFullName());

        alias_is_function[&node].push_back(is_function);
        bindAlias(node);
    }

    void leaveAliasScope(const IQueryTreeNode & node)
    {
        unbindAlias(node);
        auto it = alias_is_function.find(&node);
        it->second.pop_back();
        if (it->second.empty())
            alias_is_function.erase(it);
    }

    /// Binds the alias of a node again inside its scope, after its own expression.
    void bindAlias(const IQueryTreeNode & node)
    {
        ++values[node.getAlias()];
        if (alias_is_function.at(&node).back())
            ++functions[node.getAlias()];
    }

    /// Unbinds the alias of a node inside its own expression.
    void unbindAlias(const IQueryTreeNode & node)
    {
        --values[node.getAlias()];
        if (alias_is_function.at(&node).back())
            --functions[node.getAlias()];
    }

private:
    /// Whether the alias of a node is bound as a function, see `enterAliasScope`. It is decided when the scope is entered,
    /// so that the alias is unbound and bound again in the same way. A stack, because the expression of a called function
    /// is visited at every call, also at a call inside of it, with the names bound at the place of the call.
    std::unordered_map<const IQueryTreeNode *, std::vector<bool>> alias_is_function;
};

/** Whether each argument of a call of a lambda function bound in the query can be a function: a lambda function, or the name
  * of a function bound as a function (see `BoundNames::functions`) or bound in the query. Other arguments are values, and the
  * analyzer does not look at the parameters for them when it resolves the name of a called function. An identifier which is
  * a function bound in a scope that is not tracked here is taken as a value: then the call of the parameter is expanded
  * as the outer function with the same name, and the function in the argument is expanded where it is passed,
  * so no free names are missed.
  */
std::vector<bool> getFunctionArgumentsOfCall(const FunctionNode & call, const BoundNames & bound, const ScopedFunctionLookup & get_called_lambda)
{
    std::vector<bool> res;
    for (const auto & argument : call.getArguments().getNodes())
    {
        bool is_function = argument->getNodeType() == QueryTreeNodeType::LAMBDA;
        if (const auto * identifier = argument->as<IdentifierNode>(); identifier && identifier->getIdentifier().isShort())
        {
            const auto & name = identifier->getIdentifier().getFullName();
            is_function = bound.hasFunction(name) || (!bound.hasValue(name) && get_called_lambda(name));
        }
        res.push_back(is_function);
    }
    return res;
}

/// Collects the nodes with aliases of a scope, without the insides of the nested lambda functions and subqueries,
/// which have their own scopes (like `collectScopeAliases`).
void collectAliasedNodes(const IQueryTreeNode & node, std::vector<const IQueryTreeNode *> & aliased_nodes)
{
    checkStackSize();

    if (node.hasAlias())
        aliased_nodes.push_back(&node);
    if (node.getNodeType() == QueryTreeNodeType::LAMBDA || isSubquery(node))
        return;
    for (const auto & child : node.getChildren())
        if (child)
            collectAliasedNodes(*child, aliased_nodes);
}

/** Collects the free names in the expression: the first parts of the identifiers, the names of the columns and of the called
  * functions, which are not bound inside the expression (`bound`): neither the parameters of the lambda functions,
  * nor the aliases defined in the expression. The aliases have the same lexical scopes as in the analyzer:
  * an alias is visible in the whole lambda function (or subquery) where it is defined, including the lambda functions inside it,
  * but not outside of it, like `i` in `x -> ((1 AS i) + i)`, which is not a free name.
  *
  * The expressions of the called functions found by `get_called_lambda` (the lambda functions bound in the query outside
  * of the lambda function of einsum and the SQL user defined functions) are resolved where they are called, so their free names
  * are collected as well, with the names bound at the place of the call: `i` in `WITH x -> i AS g` called as `i -> g(0)`
  * is the parameter of the caller and not a free name.
  */
void collectFreeNames(
    const IQueryTreeNode & node,
    BoundNames & bound,
    std::unordered_set<String> & names,
    std::unordered_set<String> & value_names,
    const ScopedFunctionLookup & get_called_lambda)
{
    checkStackSize();
    bound.visitNode();

    /// The alias does not bind its name inside its own expression: `i` in `(i + 1) AS i` is a name from outside.
    bool is_bound_alias = bound.aliased_nodes.contains(&node);
    if (is_bound_alias)
        bound.unbindAlias(node);

    /// The free name of a function, or of an identifier, which can be a function passed to a higher-order function by its name,
    /// like `g` in `arrayMap(g, arr)`.
    String called_name;
    if (const auto * function = node.as<FunctionNode>())
    {
        const auto & function_name = function->getFunctionName();
        if (!bound.hasFunction(function_name))
        {
            names.insert(function_name);
            called_name = function_name;
        }

        /// A builtin function calls its lambda function with values, as in `findLambdasWithScalarParameters`.
        if (!bound.hasFunction(function_name) && !get_called_lambda(function_name))
            for (const auto & argument : function->getArguments().getNodes())
                if (argument->getNodeType() == QueryTreeNodeType::LAMBDA && !argument->hasAlias())
                    bound.lambdas_with_scalar_parameters.insert(argument.get());
    }
    if (const auto * identifier = node.as<IdentifierNode>(); identifier && !bound.hasValue(identifier->getIdentifier()[0]))
    {
        names.insert(identifier->getIdentifier()[0]);
        value_names.insert(identifier->getIdentifier()[0]);
        if (identifier->getIdentifier().isShort())
            called_name = identifier->getIdentifier().getFullName();
    }
    if (const auto * column = node.as<ColumnNode>(); column && !bound.hasValue(column->getColumnName()))
    {
        names.insert(column->getColumnName());
        value_names.insert(column->getColumnName());
    }

    if (!called_name.empty() && !bound.expanded_functions.contains(called_name))
    {
        if (auto called_lambda = get_called_lambda(called_name))
        {
            /// The parameters of a function called with arguments are functions only if the arguments are functions:
            /// lambda functions, or the names of functions passed by an identifier.
            const auto * call = node.as<FunctionNode>();
            std::optional<std::vector<bool>> previous_function_parameters;
            if (call && called_lambda->getNodeType() == QueryTreeNodeType::LAMBDA)
            {
                auto function_parameters = getFunctionArgumentsOfCall(*call, bound, get_called_lambda);
                auto [it, inserted] = bound.called_lambda_function_parameters.try_emplace(called_lambda.get());
                if (!inserted)
                    previous_function_parameters = std::move(it->second);
                it->second = std::move(function_parameters);
            }

            bound.expanded_functions.insert(called_name);
            collectFreeNames(*called_lambda, bound, names, value_names, get_called_lambda);
            bound.expanded_functions.erase(called_name);

            if (call && called_lambda->getNodeType() == QueryTreeNodeType::LAMBDA)
            {
                if (previous_function_parameters)
                    bound.called_lambda_function_parameters[called_lambda.get()] = std::move(*previous_function_parameters);
                else
                    bound.called_lambda_function_parameters.erase(called_lambda.get());
            }
        }
    }

    const auto * lambda = node.as<LambdaNode>();
    if (lambda || isSubquery(node))
    {
        /// A new scope with its parameters and aliases.
        Names parameters;
        std::vector<const IQueryTreeNode *> scope_aliases;
        if (lambda)
        {
            parameters = lambda->getArguments().getNames();
            collectAliasedNodes(*lambda->getExpression(), scope_aliases);
        }
        else
        {
            for (const auto & child : node.getChildren())
                if (child)
                    collectAliasedNodes(*child, scope_aliases);
        }

        /// Whether each parameter can be a function: not for a lambda function passed to a builtin function,
        /// and for a called function, only if the argument of the call is a function.
        std::vector<bool> parameters_are_functions(parameters.size(), !(lambda && bound.lambdas_with_scalar_parameters.contains(lambda)));
        if (auto it = bound.called_lambda_function_parameters.find(&node); it != bound.called_lambda_function_parameters.end())
            for (size_t i = 0; i < parameters.size(); ++i)
                parameters_are_functions[i] = parameters_are_functions[i] && i < it->second.size() && it->second[i];

        for (size_t i = 0; i < parameters.size(); ++i)
        {
            if (parameters_are_functions[i])
                bound.bindParameter(parameters[i]);
            else
                bound.bindScalarParameter(parameters[i]);
        }
        /// The aliases of lambda functions and of other expressions are bound first, so that an alias of an identifier
        /// with the name of another alias of the scope knows whether it is a function, like `f AS g` with `(x -> 1) AS f` in the same scope.
        std::vector<const IQueryTreeNode *> identifier_aliases;
        for (const auto * aliased_node : scope_aliases)
        {
            if (aliased_node->getNodeType() == QueryTreeNodeType::IDENTIFIER)
            {
                identifier_aliases.push_back(aliased_node);
            }
            else
            {
                bound.enterAliasScope(*aliased_node);
                bound.aliased_nodes.insert(aliased_node);
            }
        }
        /// The aliases of identifiers are visible in the whole scope, so a chain of them can refer forward, like `h AS g`
        /// before `f AS h` with `(y -> 7) AS f`. The aliases whose identifiers are functions are bound until none is left,
        /// so that the order of the definitions does not matter, and then the others are bound as values.
        /// An identifier is a function if it is bound as a function, or if it is not bound inside at all (neither bound
        /// as a value, nor the name of an alias of an identifier of this scope that is not bound yet) and names a function
        /// bound in the query outside, like `h` in `h AS g` with `WITH x -> 7 AS h`.
        for (bool bound_function_alias = true; bound_function_alias;)
        {
            bound_function_alias = false;
            std::unordered_set<String> pending_alias_names;
            for (const auto * aliased_node : identifier_aliases)
                pending_alias_names.insert(aliased_node->getAlias());
            for (auto it = identifier_aliases.begin(); it != identifier_aliases.end();)
            {
                const auto & identifier = (*it)->as<const IdentifierNode &>().getIdentifier();
                bool is_function = false;
                bool is_outer_function = false;
                if (identifier.isShort())
                {
                    const auto & name = identifier.getFullName();
                    is_function = bound.hasFunction(name);
                    is_outer_function = !is_function && !bound.hasValue(name) && !pending_alias_names.contains(name)
                        && get_called_lambda(name) != nullptr;
                }
                if (is_function || is_outer_function)
                {
                    bound.enterAliasScope(**it, is_outer_function);
                    bound.aliased_nodes.insert(*it);
                    it = identifier_aliases.erase(it);
                    bound_function_alias = true;
                }
                else
                {
                    ++it;
                }
            }
        }
        for (const auto * aliased_node : identifier_aliases)
        {
            bound.enterAliasScope(*aliased_node);
            bound.aliased_nodes.insert(aliased_node);
        }

        if (lambda)
        {
            collectFreeNames(*lambda->getExpression(), bound, names, value_names, get_called_lambda);
        }
        else
        {
            for (const auto & child : node.getChildren())
                if (child)
                    collectFreeNames(*child, bound, names, value_names, get_called_lambda);
        }

        for (const auto * aliased_node : scope_aliases)
        {
            bound.aliased_nodes.erase(aliased_node);
            bound.leaveAliasScope(*aliased_node);
        }
        for (size_t i = 0; i < parameters.size(); ++i)
        {
            if (parameters_are_functions[i])
                bound.unbindParameter(parameters[i]);
            else
                bound.unbindScalarParameter(parameters[i]);
        }
    }
    else
    {
        for (const auto & child : node.getChildren())
            if (child)
                collectFreeNames(*child, bound, names, value_names, get_called_lambda);
    }

    if (is_bound_alias)
        bound.bindAlias(node);
}

/** The expression of a lambda function bound in the query outside of the lambda function of einsum, or of a SQL user defined function,
  * is resolved where it is called, so its free names are bound at the place of the call, like `a` in `WITH x -> a[x] AS get_a`
  * called as `arrayMap(a -> get_a(1)[i], arrays)`. Returns a free name of the called function, also transitively
  * (with the names bound in the callers, see `collectFreeNames`), for which `is_wanted` is true, or an empty string.
  * `is_wanted` gets whether the name is used as a value, and not only as the name of a called function, like `plus` in `plus(x, 1)`.
  * The names for which `is_skipped` is true are not looked at. `call` is the call of the function with its arguments, if it is called,
  * and not passed by its name: its parameters are functions only for the arguments that are functions (see `getFunctionArgumentsOfCall`).
  */
String findFreeNameInCalledFunction(
    const String & called_name,
    const FunctionNode * call,
    const std::function<bool(const String &)> & is_skipped,
    const std::function<bool(const String &, bool)> & is_wanted,
    const ScopedFunctionLookup & get_called_lambda,
    ExpansionBudget & budget)
{
    auto called_lambda = get_called_lambda(called_name);
    if (!called_lambda)
        return {};

    BoundNames bound(budget);
    bound.expanded_functions.insert(called_name);
    if (call && called_lambda->getNodeType() == QueryTreeNodeType::LAMBDA)
        bound.called_lambda_function_parameters[called_lambda.get()] = getFunctionArgumentsOfCall(*call, bound, get_called_lambda);
    std::unordered_set<String> free_names;
    std::unordered_set<String> free_value_names;
    collectFreeNames(*called_lambda, bound, free_names, free_value_names, get_called_lambda);
    /// The names are sorted to have the same error message every time.
    std::vector<String> sorted_names(free_names.begin(), free_names.end());
    std::sort(sorted_names.begin(), sorted_names.end());
    for (const auto & name : sorted_names)
        if (!is_skipped(name) && is_wanted(name, free_value_names.contains(name)))
            return name;
    return {};
}

/// A free name of the called function, also transitively, that is bound inside the lambda function of einsum (see `isLocalName`)
/// or is an index of einsum (see `isIndexName`), or an empty string.
String findLocalNameInCalledFunction(
    const String & called_name,
    const FunctionNode * call,
    const AliasScope & scope,
    const std::unordered_set<String> & inner_parameters,
    const ScopedFunctionLookup & get_called_lambda,
    ExpansionBudget & budget)
{
    return findFreeNameInCalledFunction(
        called_name,
        call,
        /// A parameter of a lambda function inside the element is computed together with the element.
        [&](const String & name) { return inner_parameters.contains(name); },
        /// An index is a value: a builtin function calls the lambda function of einsum, so the index does not hide a function.
        [&](const String & name, bool is_value) { return isLocalName(name, scope) || (is_value && isIndexName(name, scope)); },
        get_called_lambda,
        budget);
}

/** A name in the expression that is bound inside the lambda function of einsum (see `isLocalName`), or an empty string.
  * The parameters of the lambda functions inside the expression itself, in `inner_parameters`, are bound in the expression.
  * Only the parameters in `inner_function_parameters` hide the functions with the same names: the parameters of the lambda functions
  * in `lambdas_with_scalar_parameters` (the arguments of builtin functions) are values, and the analyzer does not look at them
  * when it resolves the name of a called function, like `g` in `arrayMap(g -> g(0), arr)`, which calls the function `g` from outside.
  * The free names of the functions called in the expression are checked as well, see `findLocalNameInCalledFunction`.
  */
String findLocalName(
    const IQueryTreeNode & node,
    const AliasScope & scope,
    std::unordered_set<String> & inner_parameters,
    std::unordered_multiset<String> & inner_function_parameters,
    const std::unordered_set<const IQueryTreeNode *> & lambdas_with_scalar_parameters,
    const ScopedFunctionLookup & is_scoped_function,
    const ScopedFunctionLookup & get_called_lambda,
    ExpansionBudget & budget)
{
    checkStackSize();

    /// A function can be bound to a lambda function by an alias, like `f` in `(x -> [x]) AS f`, which is a local name as well.
    if (const auto * function = node.as<FunctionNode>())
    {
        const auto & name = function->getFunctionName();
        if (!inner_function_parameters.contains(name))
        {
            if (resolveFunctionName(name, scope, is_scoped_function).is_local)
                return name;
            if (String res = findLocalNameInCalledFunction(name, function, scope, inner_parameters, get_called_lambda, budget); !res.empty())
                return res;
        }
    }

    if (const auto * identifier = node.as<IdentifierNode>())
    {
        const auto & name = identifier->getIdentifier()[0];
        if (inner_parameters.contains(name))
            return {};
        if (isLocalName(name, scope))
            return name;
        /// A function passed to a higher-order function by its name, like `g` in `arrayMap(g, arr)`.
        if (identifier->getIdentifier().isShort())
            return findLocalNameInCalledFunction(name, nullptr, scope, inner_parameters, get_called_lambda, budget);
        return {};
    }

    if (const auto * lambda = node.as<LambdaNode>())
    {
        const auto & parameters = lambda->getArguments().getNames();
        bool parameters_are_functions = !lambdas_with_scalar_parameters.contains(lambda);
        Names added;
        for (const auto & name : parameters)
            if (inner_parameters.insert(name).second)
                added.push_back(name);
        if (parameters_are_functions)
            for (const auto & name : parameters)
                inner_function_parameters.insert(name);
        String res = findLocalName(
            *lambda->getExpression(), scope, inner_parameters, inner_function_parameters, lambdas_with_scalar_parameters,
            is_scoped_function, get_called_lambda, budget);
        if (parameters_are_functions)
            for (const auto & name : parameters)
                inner_function_parameters.erase(inner_function_parameters.find(name));
        for (const auto & name : added)
            inner_parameters.erase(name);
        return res;
    }

    for (const auto & child : node.getChildren())
    {
        if (!child)
            continue;
        if (String res = findLocalName(
                *child, scope, inner_parameters, inner_function_parameters, lambdas_with_scalar_parameters,
                is_scoped_function, get_called_lambda, budget);
            !res.empty())
            return res;
    }
    return {};
}

class EinsumLambdaRewriter
{
public:
    EinsumLambdaRewriter(
        const LambdaNode & lambda_,
        const ScopedFunctionLookup & is_scoped_function_,
        const ScopedFunctionLookup & get_called_lambda_,
        size_t max_expanded_nodes_)
        : lambda(lambda_), indices(lambda.getArguments().getNames()), is_scoped_function(is_scoped_function_)
        , get_called_lambda(get_called_lambda_)
    {
        budget.max_visited_nodes = max_expanded_nodes_;
        if (indices.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The lambda function of einsum must have at least one index as an argument");

        /// The names of the functions in the expression can be bound to lambda functions in the query, like
        /// `WITH (x, y) -> x + y AS multiply`, or to the aliases of lambda functions in the expression.
        /// Then they are not the builtin functions. The aliases inside the expression are checked in their scopes, see `isMultiply`.
        if (is_scoped_function("arrayElement") || hasFunctionAlias(*lambda.getExpression(), "arrayElement"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The lambda form of einsum is not supported when the name 'arrayElement' is bound to another function in the query");
    }

    QueryTreeNodePtr rewrite(const QueryTreeNodes & extra_arguments)
    {
        QueryTreeNodePtr body = lambda.getExpression()->clone();

        std::unordered_set<String> used_names;
        collectIdentifierNames(*body, used_names);
        {
            std::unordered_set<String> visited_functions;
            collectNamesOfCalledFunctions(*body, get_called_lambda, used_names, visited_functions);
        }
        value_prefix = "x";
        while (std::any_of(used_names.begin(), used_names.end(), [&](const String & name) { return isValueName(name); }))
            value_prefix += "_";

        {
            /// The names of the aliases are used before the elements are replaced, the expressions of the aliases are not.
            AliasScope scope;
            scope.indices = &indices;
            collectScopeAliases(body, scope);
            findLambdasWithScalarParameters(*body, scope);
            replaceTensorElements(body, scope);
            checkAliasedCallbacks();
        }

        for (size_t index = 0; index < indices.size(); ++index)
        {
            bool is_used = std::any_of(elements.begin(), elements.end(),
                [&](const TensorElement & element) { return std::find(element.indices.begin(), element.indices.end(), index) != element.indices.end(); });
            if (!is_used)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Index '{}' of einsum is not used as an array subscript, so its range is unknown", indices[index]);
        }

        for (size_t i = 0; i < extra_arguments.size(); ++i)
        {
            bool is_tensor = std::any_of(arrays.begin(), arrays.end(),
                [&](const QueryTreeNodePtr & array) { return array->isEqual(*extra_arguments[i], {.compare_aliases = false}); });
            if (!is_tensor)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Argument {} of einsum is not an array subscripted by the indices in the lambda function", i + 2);
        }

        AliasScope body_scope;
        collectScopeAliases(body, body_scope);
        findSummationIndices(body, body_scope);

        /// If the expression is a product of elements, the elements are multiplied by einsum without a lambda function.
        QueryTreeNodes factors;
        flattenProduct(body, body_scope, factors);
        std::vector<size_t> product_operands;
        for (const auto & factor : factors)
        {
            auto element = getValueNumber(*factor);
            if (!element)
            {
                product_operands.clear();
                break;
            }
            product_operands.push_back(*element);
        }

        bool is_product = !product_operands.empty();
        std::vector<size_t> operands = std::move(product_operands);
        if (!is_product)
            for (size_t i = 0; i < elements.size(); ++i)
                operands.push_back(i);

        /// The letters for the indices: the names of the indices if they are letters, otherwise a, b, c, ...
        std::vector<char> letters;
        bool names_are_letters = std::all_of(indices.begin(), indices.end(), [](const String & name) { return name.size() == 1 && isAlphaASCII(name[0]); });
        for (size_t index = 0; index < indices.size(); ++index)
        {
            if (names_are_letters)
                letters.push_back(indices[index][0]);
            else if (index < 26)
                letters.push_back(static_cast<char>('a' + index));
            else if (index < 52)
                letters.push_back(static_cast<char>('A' + index - 26));
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many indices in the lambda function of einsum, the maximum is 52");
        }

        String subscripts;
        QueryTreeNodes arguments;
        arguments.push_back(nullptr);
        for (size_t i = 0; i < operands.size(); ++i)
        {
            if (i)
                subscripts += ',';
            for (size_t index : elements[operands[i]].indices)
                subscripts += letters[index];
        }
        subscripts += "->";
        for (size_t index = 0; index < indices.size(); ++index)
            if (!is_summation[index])
                subscripts += letters[index];
        arguments[0] = std::make_shared<ConstantNode>(Field(subscripts));

        if (!is_product)
        {
            Names value_names;
            for (size_t i = 0; i < elements.size(); ++i)
                value_names.push_back(getValueName(i));
            arguments.push_back(std::make_shared<LambdaNode>(std::make_shared<LambdaArgumentsNode>(value_names), std::move(body), /*is_operator=*/ true));
        }

        for (size_t operand : operands)
            arguments.push_back(elements[operand].tensor);

        return makeFunction("einsum", std::move(arguments));
    }

private:
    const LambdaNode & lambda;
    const Names & indices;
    /// Whether the name is bound to a lambda function in the query outside of the lambda function of einsum.
    const ScopedFunctionLookup & is_scoped_function;
    /// The lambda function that is called by the name: bound in the query or a SQL user defined function.
    const ScopedFunctionLookup & get_called_lambda;
    /// For all scans of the called functions in the rewrite.
    mutable ExpansionBudget budget;

    std::vector<TensorElement> elements;
    /// The arrays of the elements, before the subscripts that are not indices are applied.
    QueryTreeNodes arrays;
    std::vector<bool> is_summation;
    String value_prefix;
    /// The nested lambda functions that are arguments of builtin functions, see `AliasScope::parameters_are_scalars`.
    std::unordered_set<const IQueryTreeNode *> lambdas_with_scalar_parameters;
    /// The names bound by the functions that are not builtin (the parameters and the aliases of their lambda functions, also
    /// transitively) around the current node, when it is inside a lambda function passed to them: they call it with these
    /// names visible, so the names in the elements of tensors inside it must not be among them.
    std::unordered_multiset<String> callee_bound_names;
    /// The names used by the elements of tensors, by the number of the value that replaced them, see `collectNamesUsedByElement`.
    std::unordered_map<size_t, std::unordered_set<String>> names_used_by_values;

    /// A lambda function that is passed to a function that is not builtin by the name of its alias, like `f` in `invoke(f, [100, 200])`
    /// with `(x -> a[i]) AS f` elsewhere. The elements of tensors in it are replaced where the alias is defined, so they are checked
    /// when the whole expression is replaced, see `checkAliasedCallbacks`.
    struct AliasedCallback
    {
        QueryTreeNodePtr callback;
        std::unordered_set<String> callee_bound_names;
    };
    std::vector<AliasedCallback> aliased_callbacks;

    /// The scope of the expression of a nested lambda function inside `parent`.
    [[nodiscard]] AliasScope makeScope(const LambdaNode & nested_lambda, const AliasScope & parent) const
    {
        auto scope = makeLambdaScope(nested_lambda, parent);
        scope.parameters_are_scalars = lambdas_with_scalar_parameters.contains(&nested_lambda);
        return scope;
    }

    /** A builtin function calls its lambda function with values, so the parameters of a lambda function that is its argument
      * are not functions, like `x` in `arrayMap(x -> ..., arr)`. A lambda function bound in the query or a SQL user defined function
      * can call its argument with a function, like `invoke` in `(g, h) -> g(h) AS invoke`, and a lambda function with an alias
      * can be called by the alias as well.
      */
    void findLambdasWithScalarParameters(const IQueryTreeNode & node, const AliasScope & scope)
    {
        checkStackSize();

        if (const auto * nested_lambda = node.as<LambdaNode>())
        {
            auto lambda_scope = makeScope(*nested_lambda, scope);
            findLambdasWithScalarParameters(*nested_lambda->getExpression(), lambda_scope);
            return;
        }

        if (isSubquery(node))
        {
            auto subquery_scope = makeSubqueryScope(node, scope);
            for (const auto & child : node.getChildren())
                if (child)
                    findLambdasWithScalarParameters(*child, subquery_scope);
            return;
        }

        if (const auto * function = node.as<FunctionNode>())
        {
            const auto & function_name = function->getFunctionName();
            auto binding = resolveFunctionName(function_name, scope, is_scoped_function);
            if (!binding.is_lambda && !binding.is_local && !get_called_lambda(function_name))
                for (const auto & argument : function->getArguments().getNodes())
                    if (argument->getNodeType() == QueryTreeNodeType::LAMBDA && !argument->hasAlias())
                        lambdas_with_scalar_parameters.insert(argument.get());
        }

        for (const auto & child : node.getChildren())
            if (child)
                findLambdasWithScalarParameters(*child, scope);
    }

    /// The expression of a function called outside of the elements of tensors is resolved inside the lambda function, where
    /// an index is not a value: `get_a(0)` with `WITH x -> a[i] AS get_a` would use the index not as a subscript of a tensor.
    void checkCalledFunctionDoesNotUseIndices(const String & called_name, const FunctionNode * call, const AliasScope & scope) const
    {
        String index = findFreeNameInCalledFunction(
            called_name,
            call,
            [](const String &) { return false; },
            /// An index is a value, so it does not hide a function with the same name, like `plus` in `plus -> a[plus] + f(0)`.
            [&](const String & free_name, bool is_value) { return is_value && isIndexName(free_name, scope); },
            get_called_lambda,
            budget);
        if (!index.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The function '{}' called in einsum depends on the index '{}', but an index of einsum can be used only as an array subscript "
                "in the lambda function of einsum",
                called_name, index);
    }

    [[nodiscard]] String getValueName(size_t element) const { return value_prefix + std::to_string(element + 1); }

    [[nodiscard]] bool isValueName(const String & name) const
    {
        return name.starts_with(value_prefix) && name.size() > value_prefix.size()
            && std::all_of(name.begin() + value_prefix.size(), name.end(), isNumericASCII);
    }

    [[nodiscard]] std::optional<size_t> getValueNumber(const IQueryTreeNode & node) const
    {
        const auto * identifier = node.as<IdentifierNode>();
        if (!identifier || !identifier->getIdentifier().isShort() || !isValueName(identifier->getIdentifier().getFullName()))
            return {};
        return std::stoull(identifier->getIdentifier().getFullName().substr(value_prefix.size())) - 1;
    }

    [[nodiscard]] std::optional<size_t> getIndex(const IQueryTreeNode & node) const
    {
        const auto * identifier = node.as<IdentifierNode>();
        if (!identifier || !identifier->getIdentifier().isShort())
            return {};
        auto it = std::find(indices.begin(), indices.end(), identifier->getIdentifier().getFullName());
        if (it == indices.end())
            return {};
        return it - indices.begin();
    }

    [[nodiscard]] bool dependsOnIndices(const IQueryTreeNode & node) const
    {
        checkStackSize();

        if (const auto * identifier = node.as<IdentifierNode>())
            return std::find(indices.begin(), indices.end(), identifier->getIdentifier()[0]) != indices.end();

        for (const auto & child : node.getChildren())
            if (child && dependsOnIndices(*child))
                return true;
        return false;
    }

    /// Replaces the elements of tensors with the identifiers of their values.
    /// `scope` has the names of the aliases and of the parameters of the nested lambda functions visible at `node`.
    void replaceTensorElements(QueryTreeNodePtr & node, const AliasScope & scope)
    {
        checkStackSize();

        if (asArrayElement(*node))
        {
            /// The whole chain of subscripts: array[s1][s2]...[sn].
            QueryTreeNodes subscripts;
            QueryTreeNodes intermediate_elements;
            QueryTreeNodePtr array = node;
            while (const auto * element = asArrayElement(*array))
            {
                if (array != node)
                    intermediate_elements.push_back(array);
                subscripts.push_back(element->getArguments().getNodes()[1]);
                array = element->getArguments().getNodes()[0];
            }
            std::reverse(subscripts.begin(), subscripts.end());

            bool has_indices = std::any_of(subscripts.begin(), subscripts.end(), [&](const QueryTreeNodePtr & subscript) { return dependsOnIndices(*subscript); });
            if (has_indices)
            {
                /// The array and the subscripts that are not indices are moved out of the lambda function to the arguments
                /// of einsum, so an alias inside them, like in `(a[1] AS v)[i] + v[1]`, would lose its definition in the lambda.
                for (const auto & intermediate_element : intermediate_elements)
                    if (intermediate_element->hasAlias())
                        throwAliasInsideTensorElement(intermediate_element->getAlias(), *node);
                checkNoAliases(*array, *node);
                for (const auto & subscript : subscripts)
                    checkNoAliases(*subscript, *node);

                /// For the same reason, the array and the subscripts that are not indices must not depend on the parameters
                /// of the nested lambda functions, like `a` in `arrayMap(a -> a[i], arrays)`, and on the aliases inside
                /// the lambda function: in the arguments of einsum, these names would refer to something else.
                std::unordered_set<String> inner_parameters;
                std::unordered_multiset<String> inner_function_parameters;
                auto find_local_name = [&](const IQueryTreeNode & expression)
                {
                    return findLocalName(
                        expression, scope, inner_parameters, inner_function_parameters, lambdas_with_scalar_parameters,
                        is_scoped_function, get_called_lambda, budget);
                };
                if (String name = find_local_name(*array); !name.empty())
                    throwLocalNameInsideTensorElement(name, *node);
                for (const auto & subscript : subscripts)
                    if (!getIndex(*subscript))
                        if (String name = find_local_name(*subscript); !name.empty())
                            throwLocalNameInsideTensorElement(name, *node);

                /// Inside a lambda function passed to a function that is not builtin, the names in the element are resolved
                /// where that function calls its argument: `a` in `invoke(x -> a[i], [100, 200])` with `(fn, a) -> fn(0) AS invoke`
                /// is the parameter of `invoke`. Moved to the arguments of einsum, the element would use another binding.
                /// The names in the functions called by the element, like `a` in `get_a(1)[i]` with `x -> a[x] AS get_a`,
                /// and the names of the called functions themselves are resolved there as well.
                std::unordered_set<String> element_names = collectNamesUsedByElement(*node);
                checkNotShadowedByCallee(element_names, callee_bound_names, [&]
                {
                    return fmt::format("The element {} of a tensor in einsum is inside a lambda function passed", node->formatASTForErrorMessage());
                });

                /// The alias of the element, like in `(a[i] AS v) + v`, is the alias of its value now.
                String alias = node->getAlias();
                node = replaceTensorElement(array, subscripts);
                if (!alias.empty())
                    node->setAlias(alias);
                if (auto value = getValueNumber(*node))
                    names_used_by_values[*value].merge(element_names);
                return;
            }
        }

        if (getIndex(*node))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Index '{}' of einsum can be used only as an array subscript", node->as<IdentifierNode &>().getIdentifier().getFullName());

        if (auto * nested_lambda = node->as<LambdaNode>())
        {
            for (const auto & name : nested_lambda->getArguments().getNames())
                if (std::find(indices.begin(), indices.end(), name) != indices.end())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "A lambda function inside einsum cannot have an argument with the name of the index '{}'", name);

            auto lambda_scope = makeScope(*nested_lambda, scope);
            replaceTensorElements(nested_lambda->getExpression(), lambda_scope);
            return;
        }

        if (isSubquery(*node))
        {
            /// A name in a subquery can refer to a column of its own source, like `i` in `(SELECT a[i] FROM t)` when `t` has
            /// a column `i`, which is unknown before the subquery is resolved. So it is unknown whether a name with the name
            /// of an index is the index, and the element of a tensor cannot be moved out of the subquery.
            if (dependsOnIndices(*node))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "An index of einsum cannot be used in a subquery inside the lambda function of einsum, "
                    "because a name in a subquery can refer to a column of the subquery. Rename the index if the name is a column");

            auto subquery_scope = makeSubqueryScope(*node, scope);
            for (auto & child : node->getChildren())
                if (child)
                    replaceTensorElements(child, subquery_scope);
            return;
        }

        /// The names bound inside the lambda function of einsum are not the functions bound outside of it.
        if (const auto * function = node->as<FunctionNode>())
        {
            /// The called function can be bound outside through a local alias of an identifier, like `f` in `f AS g`.
            auto binding = resolveFunctionName(function->getFunctionName(), scope, is_scoped_function);
            if (!binding.outer_name.empty())
                checkCalledFunctionDoesNotUseIndices(binding.outer_name, function, scope);

            /// A function that is not builtin calls its lambda arguments with its own names visible, see `callee_bound_names`.
            QueryTreeNodePtr called_lambda;
            if (!binding.outer_name.empty())
                called_lambda = get_called_lambda(binding.outer_name);
            const IQueryTreeNode * callee = binding.lambda ? binding.lambda : called_lambda.get();
            if (callee)
            {
                std::unordered_set<String> names;
                std::unordered_set<String> visited_functions;
                collectBoundNamesOfCalledFunction(*callee, get_called_lambda, names, visited_functions);

                auto & arguments_node = node->as<FunctionNode &>().getArgumentsNode();
                for (auto & child : node->getChildren())
                    if (child && child != arguments_node)
                        replaceTensorElements(child, scope);

                /// A lambda function can also be passed by the name of its alias, like `f` in `invoke(f, [100, 200])`.
                {
                    std::unordered_set<const IQueryTreeNode *> visited_aliases;
                    for (const auto & argument : arguments_node->as<ListNode &>().getNodes())
                        collectAliasedCallbacks(*argument, scope, names, visited_aliases);
                }

                /// The other arguments are calculated where the function is called. An argument with a lambda function
                /// inside, like a function composition `(x -> a[i]) | (y -> y)`, can be a function as well.
                for (auto & argument : arguments_node->as<ListNode &>().getNodes())
                {
                    if (!containsLambda(*argument))
                    {
                        replaceTensorElements(argument, scope);
                        continue;
                    }

                    for (const auto & name : names)
                        callee_bound_names.insert(name);
                    SCOPE_EXIT({
                        for (const auto & name : names)
                            callee_bound_names.erase(callee_bound_names.find(name));
                    });
                    replaceTensorElements(argument, scope);
                }
                return;
            }
        }
        else if (const auto * identifier = node->as<IdentifierNode>(); identifier && identifier->getIdentifier().isShort())
        {
            /// A function passed to a higher-order function by its name, like `g` in `arrayMap(g, arr)`.
            if (!isLocalName(identifier->getIdentifier().getFullName(), scope))
                checkCalledFunctionDoesNotUseIndices(identifier->getIdentifier().getFullName(), nullptr, scope);
        }

        for (auto & child : node->getChildren())
            if (child)
                replaceTensorElements(child, scope);
    }

    /// Every name that the element of a tensor uses, see `collectNamesUsedByExpression`.
    [[nodiscard]] std::unordered_set<String> collectNamesUsedByElement(const IQueryTreeNode & element) const
    {
        std::unordered_set<String> names;
        std::unordered_set<String> visited_functions;
        collectNamesUsedByExpression(element, get_called_lambda, names, visited_functions);
        return names;
    }

    /// Inside a lambda function passed to a function that is not builtin, the names in the element are resolved where that function
    /// calls its argument, so none of them must be bound by that function.
    /// `describe` returns the beginning of the message: what is passed to the function.
    static void checkNotShadowedByCallee(
        const std::unordered_set<String> & element_names,
        const std::unordered_multiset<String> & bound_names,
        const std::function<String()> & describe)
    {
        if (bound_names.empty())
            return;

        std::vector<String> shadowed_names;
        for (const auto & name : element_names)
            if (bound_names.contains(name))
                shadowed_names.push_back(name);
        if (shadowed_names.empty())
            return;

        /// The names are sorted to have the same error message every time.
        std::sort(shadowed_names.begin(), shadowed_names.end());
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "{} to a function that binds the name '{}', so the name would refer to that binding where the lambda function is called. "
            "Rename the parameter or the alias of the called function",
            describe(), shadowed_names.front());
    }

    /// Collects the lambda functions that the expression refers to by the names of their local aliases, also through other aliases,
    /// like `f` in `invoke(f, [100, 200])` with `(x -> a[i]) AS f`. A nested lambda function can have a parameter with the name of
    /// an alias, so this can collect more than needed, which only makes the check stricter.
    void collectAliasedCallbacks(
        const IQueryTreeNode & node,
        const AliasScope & scope,
        const std::unordered_set<String> & bound_names,
        std::unordered_set<const IQueryTreeNode *> & visited_aliases)
    {
        checkStackSize();
        budget.visitNode();

        if (const auto * identifier = node.as<IdentifierNode>(); identifier && identifier->getIdentifier().isShort())
        {
            auto [aliased, alias_scope] = findAlias(identifier->getIdentifier().getFullName(), scope);
            if (aliased && visited_aliases.insert(aliased).second)
            {
                if (containsLambda(*aliased))
                {
                    /// The expression of the alias is in the tree, so it is alive until the check.
                    auto it = alias_scope->aliases.find(identifier->getIdentifier().getFullName());
                    aliased_callbacks.push_back({it->second, {bound_names.begin(), bound_names.end()}});
                }
                collectAliasedCallbacks(*aliased, *alias_scope, bound_names, visited_aliases);
            }
        }

        for (const auto & child : node.getChildren())
            if (child)
                collectAliasedCallbacks(*child, scope, bound_names, visited_aliases);
    }

    /// The names used by the elements of tensors in the expression: the values that replaced them, and the elements themselves
    /// if they are not replaced in this copy of the expression.
    void collectNamesUsedByElements(const IQueryTreeNode & node, std::unordered_set<String> & names) const
    {
        checkStackSize();

        if (auto value = getValueNumber(node))
        {
            if (auto it = names_used_by_values.find(*value); it != names_used_by_values.end())
                names.insert(it->second.begin(), it->second.end());
            return;
        }

        if (asArrayElement(node) && dependsOnIndices(node))
        {
            names.merge(collectNamesUsedByElement(node));
            return;
        }

        for (const auto & child : node.getChildren())
            if (child)
                collectNamesUsedByElements(*child, names);
    }

    void checkAliasedCallbacks() const
    {
        for (const auto & aliased_callback : aliased_callbacks)
        {
            std::unordered_set<String> names;
            collectNamesUsedByElements(*aliased_callback.callback, names);
            const std::unordered_multiset<String> bound_names(
                aliased_callback.callee_bound_names.begin(), aliased_callback.callee_bound_names.end());
            checkNotShadowedByCallee(names, bound_names, [&]
            {
                return fmt::format("The lambda function {} with elements of tensors in einsum is passed by the name of its alias '{}'",
                    aliased_callback.callback->formatASTForErrorMessage(), aliased_callback.callback->getAlias());
            });
        }
    }

    [[noreturn]] void throwLocalNameInsideTensorElement(const String & name, const IQueryTreeNode & element) const
    {
        if (std::find(indices.begin(), indices.end(), name) != indices.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The element {} of a tensor in einsum calls a function that depends on the index '{}', "
                "but an index of einsum can be used only as an array subscript in the lambda function of einsum",
                element.formatASTForErrorMessage(), name);

        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The element {} of a tensor in einsum depends on '{}', which is an alias or a parameter of a lambda function inside einsum. "
            "This is not supported, because the array and its subscripts that are not indices are computed outside of the lambda function",
            element.formatASTForErrorMessage(), name);
    }

    [[noreturn]] static void throwAliasInsideTensorElement(const String & alias, const IQueryTreeNode & element)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The alias '{}' inside the element {} of a tensor in einsum is not supported, "
            "because the array and its subscripts are computed outside of the lambda function. Use the expression instead of the alias",
            alias, element.formatASTForErrorMessage());
    }

    static void checkNoAliases(const IQueryTreeNode & node, const IQueryTreeNode & element)
    {
        checkStackSize();

        if (node.hasAlias())
            throwAliasInsideTensorElement(node.getAlias(), element);
        for (const auto & child : node.getChildren())
            if (child)
                checkNoAliases(*child, element);
    }

    QueryTreeNodePtr replaceTensorElement(const QueryTreeNodePtr & array, const QueryTreeNodes & subscripts)
    {
        if (dependsOnIndices(*array))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The array {} in einsum depends on the indices, but they can be used only as array subscripts", array->formatASTForErrorMessage());

        TensorElement element;
        QueryTreeNodes fixed_subscripts;
        bool maps_elements = false;
        for (const auto & subscript : subscripts)
        {
            if (auto index = getIndex(*subscript))
            {
                element.indices.push_back(*index);
                fixed_subscripts.push_back(nullptr);
            }
            else if (dependsOnIndices(*subscript))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "A subscript of an array in einsum must be an index or an expression that does not depend on the indices, got {}",
                    subscript->formatASTForErrorMessage());
            else
            {
                /// A subscript after an index is applied to every element, see `applySubscripts`.
                maps_elements = maps_elements || !element.indices.empty();
                fixed_subscripts.push_back(subscript);
            }
        }

        /// The generated calls of `arrayMap` and `array` are resolved where einsum is called, so the names must refer to the builtin functions,
        /// like `arrayElement` (see the constructor). The calls of `array` are generated only for the subscripts that are calculated
        /// outside of the generated lambda functions, see `applySubscriptsWithoutCapture`.
        std::vector<const char *> generated_names;
        if (maps_elements)
            generated_names.push_back("arrayMap");
        if (maps_elements && subscriptsAreHoisted(fixed_subscripts))
            generated_names.push_back("array");
        for (const auto * generated_name : generated_names)
            if (is_scoped_function(generated_name) || hasFunctionAlias(*lambda.getExpression(), generated_name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The lambda form of einsum is not supported for the element {} when the name '{}' is bound to another function in the query",
                    array->formatASTForErrorMessage(), generated_name);

        element.tensor = applySubscriptsWithoutCapture(array->clone(), fixed_subscripts);

        /// The same element is the same value of the lambda function.
        for (size_t i = 0; i < elements.size(); ++i)
            if (elements[i].indices == element.indices && elements[i].tensor->isEqual(*element.tensor, {.compare_aliases = false}))
                return std::make_shared<IdentifierNode>(Identifier{getValueName(i)});

        elements.push_back(std::move(element));
        arrays.push_back(array);
        return std::make_shared<IdentifierNode>(Identifier{getValueName(elements.size() - 1)});
    }

    /// Whether the node is a call of the builtin function `multiply` in `scope`.
    [[nodiscard]] bool isMultiply(const IQueryTreeNode & node, const AliasScope & scope) const
    {
        const auto * function = node.as<FunctionNode>();
        if (!function || function->getFunctionName() != "multiply" || function->getArguments().getNodes().size() != 2)
            return false;

        auto binding = resolveFunctionName("multiply", scope, is_scoped_function);
        /// It is unknown if this is a product, and the summation depends on it.
        if (binding.is_ambiguous_parameter)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The lambda form of einsum is not supported when the name 'multiply' is a parameter of a lambda function "
                "that is not an argument of a builtin function, because the parameter can be a function");
        return !binding.is_lambda;
    }

    void flattenProduct(const QueryTreeNodePtr & node, const AliasScope & scope, QueryTreeNodes & factors) const
    {
        checkStackSize();

        if (isMultiply(*node, scope))
        {
            for (const auto & argument : node->as<const FunctionNode &>().getArguments().getNodes())
                flattenProduct(argument, scope, factors);
            return;
        }
        factors.push_back(node);
    }

    /// The indices of the elements in the expression, also through the references to aliases visible in `scope`.
    /// `visited_aliases` protects from the cycles of aliases. The expressions of the called lambda functions are
    /// followed at every call, so the visited nodes are charged to `budget`, see `ExpansionBudget`.
    void collectIndices(
        const IQueryTreeNode & node, const AliasScope & scope, std::vector<bool> & used, std::set<const IQueryTreeNode *> & visited_aliases) const
    {
        checkStackSize();
        budget.visitNode();

        if (auto element = getValueNumber(node))
        {
            for (size_t index : elements[*element].indices)
                used[index] = true;
            return;
        }

        if (const auto * identifier = node.as<IdentifierNode>(); identifier && identifier->getIdentifier().isShort())
        {
            auto [alias_expression, alias_scope] = findAlias(identifier->getIdentifier().getFullName(), scope);
            if (alias_expression && alias_expression != &node && visited_aliases.insert(alias_expression).second)
                collectIndices(*alias_expression, *alias_scope, used, visited_aliases);
            return;
        }

        if (const auto * nested_lambda = node.as<LambdaNode>())
        {
            auto lambda_scope = makeScope(*nested_lambda, scope);
            collectIndices(*nested_lambda->getExpression(), lambda_scope, used, visited_aliases);
            return;
        }

        if (isSubquery(node))
        {
            auto subquery_scope = makeSubqueryScope(node, scope);
            for (const auto & child : node.getChildren())
                if (child)
                    collectIndices(*child, subquery_scope, used, visited_aliases);
            return;
        }

        /// A call of a lambda function bound by an alias, like `f(0)` with `(x -> a[i]) AS f`, uses the indices of its expression.
        /// The analyzer resolves the expression of the called lambda function in the scope of the call, not of its definition,
        /// so a free name in it can refer to a parameter of a nested lambda function around the call, like `v` in
        /// `arrayMap(v -> f(0) * a[i], [10])` with `(x -> v) AS f`.
        if (const auto * function = node.as<FunctionNode>())
        {
            auto binding = resolveFunctionName(function->getFunctionName(), scope, is_scoped_function);
            /// Every call is resolved on its own, so the aliases visited in a call of the same lambda function in
            /// another scope, e.g. `f(0)` inside and outside of `arrayMap(v -> f(0), [10])`, are visited again.
            /// The lambda function itself is kept in the copy of the visited set to stop the recursion.
            if (binding.lambda && !visited_aliases.contains(binding.lambda))
            {
                auto visited_in_call = visited_aliases;
                visited_in_call.insert(binding.lambda);
                collectIndices(*binding.lambda, scope, used, visited_in_call);
            }
        }

        for (const auto & child : node.getChildren())
            if (child)
                collectIndices(*child, scope, used, visited_aliases);
    }

    /// The factors of a product, like `flattenProduct`, each with the aliased calls of `multiply` around it inside the product.
    void flattenProductWithEnclosingAliases(
        const QueryTreeNodePtr & node,
        const AliasScope & scope,
        std::vector<const IQueryTreeNode *> & enclosing_aliases,
        std::vector<std::pair<QueryTreeNodePtr, std::vector<const IQueryTreeNode *>>> & factors) const
    {
        checkStackSize();

        if (isMultiply(*node, scope))
        {
            if (node->hasAlias())
                enclosing_aliases.push_back(node.get());
            for (const auto & argument : node->as<const FunctionNode &>().getArguments().getNodes())
                flattenProductWithEnclosingAliases(argument, scope, enclosing_aliases, factors);
            if (node->hasAlias())
                enclosing_aliases.pop_back();
            return;
        }
        factors.emplace_back(node, enclosing_aliases);
    }

    /// An index is a summation index if it is used in two or more factors of some product.
    void findSummationIndices(const QueryTreeNodePtr & body, const AliasScope & scope)
    {
        is_summation.assign(indices.size(), false);
        std::vector<const IQueryTreeNode *> enclosing_aliases;
        findSummationIndicesImpl(body, scope, enclosing_aliases);
    }

    /// `enclosing_aliases` are the nodes with aliases around `node`. An alias does not bind its name inside its own expression,
    /// like `v` in `(v * a[i]) AS v`, which is the name from outside, so the indices are not collected through such references.
    void findSummationIndicesImpl(
        const QueryTreeNodePtr & node, const AliasScope & scope, std::vector<const IQueryTreeNode *> & enclosing_aliases)
    {
        checkStackSize();

        if (const auto * nested_lambda = node->as<LambdaNode>())
        {
            auto lambda_scope = makeScope(*nested_lambda, scope);
            findSummationIndicesImpl(nested_lambda->getExpression(), lambda_scope, enclosing_aliases);
            return;
        }

        if (node->hasAlias())
            enclosing_aliases.push_back(node.get());
        SCOPE_EXIT({
            if (node->hasAlias())
                enclosing_aliases.pop_back();
        });

        if (isSubquery(*node))
        {
            auto subquery_scope = makeSubqueryScope(*node, scope);
            for (const auto & child : node->getChildren())
                if (child)
                    findSummationIndicesImpl(child, subquery_scope, enclosing_aliases);
            return;
        }

        std::vector<std::pair<QueryTreeNodePtr, std::vector<const IQueryTreeNode *>>> factors;
        {
            std::vector<const IQueryTreeNode *> product_aliases;
            flattenProductWithEnclosingAliases(node, scope, product_aliases, factors);
        }
        if (factors.size() > 1)
        {
            std::vector<size_t> number_of_factors(indices.size(), 0);
            for (const auto & [factor, product_aliases] : factors)
            {
                std::vector<bool> used(indices.size(), false);
                std::set<const IQueryTreeNode *> visited_aliases(enclosing_aliases.begin(), enclosing_aliases.end());
                visited_aliases.insert(product_aliases.begin(), product_aliases.end());
                collectIndices(*factor, scope, used, visited_aliases);
                for (size_t index = 0; index < indices.size(); ++index)
                    number_of_factors[index] += used[index];
            }
            for (size_t index = 0; index < indices.size(); ++index)
                if (number_of_factors[index] >= 2)
                    is_summation[index] = true;

            for (const auto & [factor, product_aliases] : factors)
            {
                /// The aliased calls of `multiply` inside the product are not visited by the recursion, so they are added here.
                size_t size_before = enclosing_aliases.size();
                for (const auto * alias : product_aliases)
                    if (alias != node.get())
                        enclosing_aliases.push_back(alias);
                findSummationIndicesImpl(factor, scope, enclosing_aliases);
                enclosing_aliases.resize(size_before);
            }
            return;
        }

        for (const auto & child : node->getChildren())
            if (child)
                findSummationIndicesImpl(child, scope, enclosing_aliases);
    }
};

}

QueryTreeNodePtr rewriteEinsumLambda(
    const FunctionNode & function_node,
    const ScopedFunctionLookup & is_scoped_function,
    const ScopedFunctionLookup & get_called_lambda,
    size_t max_expanded_nodes)
{
    const auto & arguments = function_node.getArguments().getNodes();
    const auto & lambda = arguments.at(0)->as<const LambdaNode &>();

    QueryTreeNodes extra_arguments(arguments.begin() + 1, arguments.end());
    auto res = EinsumLambdaRewriter(lambda, is_scoped_function, get_called_lambda, max_expanded_nodes).rewrite(extra_arguments);
    res->setAlias(function_node.getAlias());
    res->setOriginalAST(function_node.getOriginalAST());
    return res;
}

}
