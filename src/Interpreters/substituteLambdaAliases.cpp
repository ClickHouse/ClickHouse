#include <Interpreters/substituteLambdaAliases.h>

#include <Common/checkStackSize.h>
#include <Interpreters/ExpandedASTBudget.h>
#include <Interpreters/misc.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <fmt/format.h>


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

/// Whether `ast` refers to one of `names`. A parameter of a nested lambda with one of these names shadows it in the body:
/// `x` in `arrayMap(x -> x + 1, ...)` is not the `x` of `names`.
bool hasIdentifier(const ASTPtr & ast, const VectorWithMemoryTracking<String> & names)
{
    checkStackSize();

    if (const auto * identifier = ast->as<ASTIdentifier>())
        return std::find(names.begin(), names.end(), identifier->name()) != names.end();

    if (const auto * function = ast->as<ASTFunction>(); function && function->arguments && isASTLambdaFunction(*function))
    {
        auto parameters = getLambdaParameterNames(*function);
        VectorWithMemoryTracking<String> free_names;
        for (const auto & name : names)
            if (std::find(parameters.begin(), parameters.end(), name) == parameters.end())
                free_names.push_back(name);
        if (free_names.empty())
            return false;

        const auto & arguments = function->arguments->children;
        for (size_t i = 1; i < arguments.size(); ++i)
            if (hasIdentifier(arguments[i], free_names))
                return true;
        return false;
    }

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

struct OuterAlias
{
    ASTPtr expression;
    /// The alias is defined more than once, or also in the body of a lambda.
    bool ambiguous = false;
};

/// The aliases defined outside lambdas.
using OuterAliases = UnorderedMapWithMemoryTracking<String, OuterAlias>;

/// Collects the aliases defined in the bodies of lambdas, skipping subqueries.
void collectLambdaAliases(
    const ASTPtr & ast,
    LambdaAliases & aliases,
    OuterAliases & outer_aliases,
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
            auto [it, inserted] = outer_aliases.try_emplace(alias, OuterAlias{ast});
            if (!inserted)
                it->second.ambiguous = true;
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
/// `receiving_parameters` holds, inside a substituted expression, the parameters of the lambdas around the identifier it
/// replaced: they would capture an identifier of the expression that refers to an alias defined outside lambdas, so
/// the expression of that alias is substituted for it as well.
void substituteLambdaAliasesImpl(
    ASTPtr & ast,
    const LambdaAliases & aliases,
    const OuterAliases & outer_aliases,
    VectorWithMemoryTracking<const IAST *> & lambdas,
    VectorWithMemoryTracking<String> & lambda_parameters,
    const VectorWithMemoryTracking<String> & receiving_parameters,
    VectorWithMemoryTracking<String> & expanding,
    ExpandedASTBudget & budget)
{
    checkStackSize();

    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>())
        return;

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        const String name = identifier->name();
        if (std::find(lambda_parameters.begin(), lambda_parameters.end(), name) != lambda_parameters.end()
            || std::find(expanding.begin(), expanding.end(), name) != expanding.end())
            return;

        String alias = identifier->tryGetAlias();
        auto it = aliases.find(name);
        if (it == aliases.end())
        {
            /// In `tuple(arrayMap(x -> (a AS c) + 1, [7 AS a]), arrayMap(a -> c, [8]))` the expression of `c` is `a`,
            /// the alias defined outside lambdas, and not the parameter of the lambda where `c` is substituted.
            auto outer_it = outer_aliases.find(name);
            if (outer_it == outer_aliases.end() || outer_it->second.ambiguous
                || std::find(receiving_parameters.begin(), receiving_parameters.end(), name) == receiving_parameters.end())
                return;

            ast = budget.replace(ast, outer_it->second.expression);
            ast->setAlias(alias);

            /// The expression of an alias defined outside lambdas is not inside any lambda, so it is expanded in the same way.
            expanding.push_back(name);
            substituteLambdaAliasesImpl(ast, aliases, outer_aliases, lambdas, lambda_parameters, receiving_parameters, expanding, budget);
            expanding.pop_back();
            return;
        }

        if (std::find(lambdas.begin(), lambdas.end(), it->second.lambda) != lambdas.end())
            return;

        /// A chain of aliases, each referring to the previous one twice, doubles with every alias, so the copies are counted.
        ast = budget.replace(ast, it->second.expression);
        ast->setAlias(alias);

        /// The expression may refer to other aliases of lambdas, which are not seen outside them either: `(a AS c) + (c AS z)`.
        /// Its identifiers mean what they meant where the alias is defined, so the lambdas around this identifier and
        /// their parameters do not shadow them: in `arrayMap(a -> c, arrayMap(x -> (7 AS a) + (a AS c), [1]))` the
        /// expression of `c` is `a`, the alias, and not the parameter of the outer lambda.
        /// But they would capture the identifiers of the expression that refer to aliases defined outside lambdas.
        VectorWithMemoryTracking<const IAST *> defining_scope_lambdas;
        VectorWithMemoryTracking<String> defining_scope_parameters;
        VectorWithMemoryTracking<String> new_receiving_parameters = receiving_parameters;
        new_receiving_parameters.insert(new_receiving_parameters.end(), lambda_parameters.begin(), lambda_parameters.end());
        expanding.push_back(name);
        substituteLambdaAliasesImpl(
            ast, aliases, outer_aliases, defining_scope_lambdas, defining_scope_parameters, new_receiving_parameters, expanding, budget);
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
        substituteLambdaAliasesImpl(arguments[i], aliases, outer_aliases, lambdas, lambda_parameters, receiving_parameters, expanding, budget);

    if (is_lambda)
    {
        lambdas.pop_back();
        lambda_parameters.resize(parameters_size);
    }
}

/// Collects the aliases that contain a dot (e.g. `a AS \`c.x\``), skipping subqueries,
/// and all the names of identifiers and aliases, including the ones inside subqueries.
void collectCompoundAliases(
    const ASTPtr & ast,
    VectorWithMemoryTracking<String> & compound_aliases,
    UnorderedSetWithMemoryTracking<String> & used_names,
    UnorderedSetWithMemoryTracking<String> & referenced_names,
    bool inside_subquery)
{
    checkStackSize();

    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>())
        inside_subquery = true;

    const String & alias = ast->tryGetAlias();
    if (!alias.empty())
    {
        used_names.insert(alias);
        if (!inside_subquery && alias.contains('.') && std::find(compound_aliases.begin(), compound_aliases.end(), alias) == compound_aliases.end())
            compound_aliases.push_back(alias);
    }

    if (const auto * identifier = ast->as<ASTIdentifier>())
    {
        used_names.insert(identifier->name());
        if (!identifier->name_parts.empty())
            used_names.insert(identifier->name_parts.front());
        /// `c.x AS \`c.x\`` defines the alias by the column, and does not refer to it.
        if (!inside_subquery && identifier->name() != alias)
            referenced_names.insert(identifier->name());
    }

    for (const auto & child : ast->children)
        collectCompoundAliases(child, compound_aliases, used_names, referenced_names, inside_subquery);
}

/// Renames the compound aliases and the identifiers that refer to them, outside the expressions that define them.
void renameCompoundAliasesImpl(
    ASTPtr & ast,
    const UnorderedMapWithMemoryTracking<String, String> & new_names,
    VectorWithMemoryTracking<String> & defining_aliases)
{
    checkStackSize();

    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>())
        return;

    const String alias = ast->tryGetAlias();
    auto new_alias = new_names.find(alias);

    if (auto * identifier = ast->as<ASTIdentifier>())
    {
        /// An identifier that has an alias itself (`c.x AS z`) also refers to the compound alias. But `c.x AS \`c.x\``
        /// defines the alias by the column, as `TreeRewriter` did not substitute an alias into its own definition.
        auto it = new_names.find(identifier->name());
        if (it != new_names.end() && it->first != alias
            && std::find(defining_aliases.begin(), defining_aliases.end(), it->first) == defining_aliases.end())
        {
            ast = make_intrusive<ASTIdentifier>(it->second);
            if (!alias.empty())
                ast->setAlias(alias);
        }
        if (new_alias != new_names.end())
            ast->setAlias(new_alias->second);
        return;
    }

    if (new_alias != new_names.end())
        defining_aliases.push_back(alias);

    if (auto * function = ast->as<ASTFunction>(); function && function->arguments)
    {
        auto & arguments = function->arguments->children;
        bool is_in = functionIsInOrGlobalInOperator(function->name);
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            /// The right side of `IN` may name a table. But a compound alias is still an alias there:
            /// `TreeRewriter` substituted it (`MarkTableIdentifiersVisitor` keeps the known aliases), and the analyzer
            /// resolves an identifier on the right of `IN` as an expression before trying a table. An identifier there
            /// that defines a compound alias (`b IN (arr AS \`c.x\`)`) is visited too, so that the alias is renamed.
            if (is_in && i == 1)
            {
                const auto * right_identifier = arguments[i]->as<ASTIdentifier>();
                if (right_identifier && !new_names.contains(right_identifier->name())
                    && !new_names.contains(right_identifier->tryGetAlias()))
                    continue;
            }
            renameCompoundAliasesImpl(arguments[i], new_names, defining_aliases);
        }
    }

    if (new_alias != new_names.end())
    {
        defining_aliases.pop_back();
        ast->setAlias(new_alias->second);
    }
}

/// Removes the aliases in the bodies of lambdas that have the name of a parameter of the lambda or of an enclosing one.
void removeAliasesOfLambdaParameterNames(ASTPtr & ast, VectorWithMemoryTracking<String> & lambda_parameters)
{
    checkStackSize();

    if (ast->as<ASTSubquery>() || ast->as<ASTSelectWithUnionQuery>())
        return;

    if (!lambda_parameters.empty())
    {
        const String & alias = ast->tryGetAlias();
        if (!alias.empty() && std::find(lambda_parameters.begin(), lambda_parameters.end(), alias) != lambda_parameters.end())
            ast->setAlias({});
    }

    auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments)
        return;

    bool is_lambda = isASTLambdaFunction(*function);
    size_t parameters_size = lambda_parameters.size();
    if (is_lambda)
    {
        auto names = getLambdaParameterNames(*function);
        lambda_parameters.insert(lambda_parameters.end(), names.begin(), names.end());
    }

    auto & arguments = function->arguments->children;
    for (size_t i = is_lambda ? 1 : 0; i < arguments.size(); ++i)
        removeAliasesOfLambdaParameterNames(arguments[i], lambda_parameters);

    if (is_lambda)
        lambda_parameters.resize(parameters_size);
}

bool isColumnName(const NamesAndTypesList & columns, const String & name)
{
    return std::ranges::any_of(columns, [&](const NameAndTypePair & column) { return column.name == name; });
}

}

void renameCompoundAliases(ASTPtr & ast, const NamesAndTypesList & columns, const String & new_name_prefix, bool prefer_column_name_to_alias)
{
    VectorWithMemoryTracking<String> compound_aliases;
    UnorderedSetWithMemoryTracking<String> used_names;
    UnorderedSetWithMemoryTracking<String> referenced_names;
    collectCompoundAliases(ast, compound_aliases, used_names, referenced_names, /*inside_subquery=*/ false);
    /// An alias that nothing refers to keeps its name, which can be seen in the result: it names an element of a tuple
    /// with `enable_named_columns_in_function_tuple`, and a name with a dot does not.
    std::erase_if(compound_aliases, [&](const String & alias)
    {
        return !referenced_names.contains(alias) || (prefer_column_name_to_alias && isColumnName(columns, alias));
    });
    if (compound_aliases.empty())
        return;

    /// A new name must not refer to anything else: a column, another alias or a lambda's argument.
    for (const auto & column : columns)
    {
        used_names.insert(column.name);
        used_names.insert(column.name.substr(0, column.name.find('.')));
    }
    UnorderedMapWithMemoryTracking<String, String> new_names;
    size_t suffix = 0;
    for (const auto & compound_alias : compound_aliases)
    {
        String new_name;
        do
        {
            new_name = fmt::format("{}{}", new_name_prefix, suffix);
            ++suffix;
        } while (used_names.contains(new_name));
        used_names.insert(new_name);
        new_names.emplace(compound_alias, std::move(new_name));
    }
    VectorWithMemoryTracking<String> defining_aliases;
    renameCompoundAliasesImpl(ast, new_names, defining_aliases);
}

void substituteLambdaAliases(
    ASTPtr & ast, size_t max_expanded_ast_elements, const NamesAndTypesList & columns, bool prefer_column_name_to_alias)
{
    LambdaAliases aliases;
    OuterAliases outer_aliases;
    VectorWithMemoryTracking<const ASTFunction *> collect_lambdas;
    VectorWithMemoryTracking<String> lambda_parameters;
    collectLambdaAliases(ast, aliases, outer_aliases, collect_lambdas, lambda_parameters);

    for (auto & [name, outer_alias] : outer_aliases)
        if (aliases.contains(name) || (prefer_column_name_to_alias && isColumnName(columns, name)))
            outer_alias.ambiguous = true;

    std::erase_if(aliases, [&](const auto & alias)
    {
        return alias.second.ambiguous || outer_aliases.contains(alias.first)
            || (prefer_column_name_to_alias && isColumnName(columns, alias.first));
    });
    if (!aliases.empty())
    {
        VectorWithMemoryTracking<const IAST *> lambdas;
        VectorWithMemoryTracking<String> receiving_parameters;
        VectorWithMemoryTracking<String> expanding;
        ExpandedASTBudget budget(max_expanded_ast_elements, *ast, "aliases");
        substituteLambdaAliasesImpl(ast, aliases, outer_aliases, lambdas, lambda_parameters, receiving_parameters, expanding, budget);
    }

    removeAliasesOfLambdaParameterNames(ast, lambda_parameters);
}

}
