#include <Interpreters/substituteLambdaAliases.h>

#include <Common/checkStackSize.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>


namespace DB
{

namespace
{

/// The names of the parameters of a lambda, `lambda(tuple(x, y), body)`.
VectorWithMemoryTracking<String> getLambdaParameterNames(const ASTFunction & lambda)
{
    VectorWithMemoryTracking<String> names;
    if (const auto * parameters = lambda.arguments->children.at(0)->as<ASTFunction>(); parameters && parameters->arguments)
        for (const auto & parameter : parameters->arguments->children)
            if (const auto * identifier = parameter->as<ASTIdentifier>())
                names.push_back(identifier->name());
    return names;
}

bool hasIdentifier(const ASTPtr & ast, const VectorWithMemoryTracking<String> & names)
{
    if (const auto * identifier = ast->as<ASTIdentifier>())
        return std::find(names.begin(), names.end(), identifier->name()) != names.end();
    for (const auto & child : ast->children)
        if (hasIdentifier(child, names))
            return true;
    return false;
}

struct LambdaAlias
{
    ASTPtr expression;
    /// The innermost lambda whose body defines the alias.
    const IAST * lambda = nullptr;
    /// The alias cannot be substituted: it is defined more than once, outside a lambda as well, or by the parameters of a lambda.
    bool ambiguous = false;
};

using LambdaAliases = UnorderedMapWithMemoryTracking<String, LambdaAlias>;

/// Collects the aliases defined in the bodies of lambdas, skipping subqueries.
void collectLambdaAliases(
    const ASTPtr & ast,
    LambdaAliases & aliases,
    UnorderedSetWithMemoryTracking<String> & outer_aliases,
    VectorWithMemoryTracking<const ASTFunction *> & lambdas,
    VectorWithMemoryTracking<String> & lambda_parameters)
{
    checkStackSize();

    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>())
        return;

    const String & alias = ast->tryGetAlias();
    if (!alias.empty())
    {
        if (lambdas.empty())
        {
            outer_aliases.insert(alias);
        }
        else
        {
            auto [it, inserted] = aliases.try_emplace(alias, LambdaAlias{ast, lambdas.back()});
            if (!inserted || hasIdentifier(ast, lambda_parameters))
                it->second.ambiguous = true;
        }
    }

    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    bool is_lambda = isASTLambdaFunction(*function);
    size_t parameters_size = lambda_parameters.size();
    if (is_lambda)
    {
        lambdas.push_back(function);
        auto names = getLambdaParameterNames(*function);
        lambda_parameters.insert(lambda_parameters.end(), names.begin(), names.end());
    }

    const auto & arguments = function->arguments->children;
    for (size_t i = is_lambda ? 1 : 0; i < arguments.size(); ++i)
        collectLambdaAliases(arguments[i], aliases, outer_aliases, lambdas, lambda_parameters);

    if (is_lambda)
    {
        lambdas.pop_back();
        lambda_parameters.resize(parameters_size);
    }
}

/// Substitutes the expression of an alias defined in the body of a lambda for the identifiers outside that lambda.
/// `expanding` holds the aliases whose expressions are being substituted: an identifier inside such an expression that
/// names one of them is a column (`x -> (c + 1 AS c)`), or a cycle of aliases, and is left as is.
void substituteLambdaAliasesImpl(
    ASTPtr & ast,
    const LambdaAliases & aliases,
    VectorWithMemoryTracking<const IAST *> & lambdas,
    VectorWithMemoryTracking<String> & lambda_parameters,
    VectorWithMemoryTracking<String> & expanding)
{
    checkStackSize();

    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>())
        return;

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        const String name = identifier->name();
        auto it = aliases.find(name);
        if (it == aliases.end()
            || std::find(lambdas.begin(), lambdas.end(), it->second.lambda) != lambdas.end()
            || std::find(lambda_parameters.begin(), lambda_parameters.end(), name) != lambda_parameters.end()
            || std::find(expanding.begin(), expanding.end(), name) != expanding.end())
            return;

        String alias = identifier->tryGetAlias();
        ast = it->second.expression->clone();
        ast->setAlias(alias);

        /// The expression may refer to other aliases of lambdas, which are not seen outside them either: `(a AS c) + (c AS z)`.
        expanding.push_back(name);
        substituteLambdaAliasesImpl(ast, aliases, lambdas, lambda_parameters, expanding);
        expanding.pop_back();
        return;
    }

    auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    bool is_lambda = isASTLambdaFunction(*function);
    size_t parameters_size = lambda_parameters.size();
    if (is_lambda)
    {
        lambdas.push_back(function);
        auto names = getLambdaParameterNames(*function);
        lambda_parameters.insert(lambda_parameters.end(), names.begin(), names.end());
    }

    auto & arguments = function->arguments->children;
    for (size_t i = is_lambda ? 1 : 0; i < arguments.size(); ++i)
        substituteLambdaAliasesImpl(arguments[i], aliases, lambdas, lambda_parameters, expanding);

    if (is_lambda)
    {
        lambdas.pop_back();
        lambda_parameters.resize(parameters_size);
    }
}

}

void substituteLambdaAliases(ASTPtr & ast)
{
    LambdaAliases aliases;
    UnorderedSetWithMemoryTracking<String> outer_aliases;
    VectorWithMemoryTracking<const ASTFunction *> collect_lambdas;
    VectorWithMemoryTracking<String> lambda_parameters;
    collectLambdaAliases(ast, aliases, outer_aliases, collect_lambdas, lambda_parameters);

    std::erase_if(aliases, [&](const auto & alias) { return alias.second.ambiguous || outer_aliases.contains(alias.first); });
    if (aliases.empty())
        return;

    VectorWithMemoryTracking<const IAST *> lambdas;
    VectorWithMemoryTracking<String> expanding;
    substituteLambdaAliasesImpl(ast, aliases, lambdas, lambda_parameters, expanding);
}

}
