#include <Interpreters/ExpressionContainsColumnMatcher.h>

#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTSelectQuery.h>

#include <Common/UnorderedSetWithMemoryTracking.h>

#include <base/types.h>

#include <Poco/String.h>

namespace DB
{

namespace
{

bool isColumnMatcher(const IAST & ast)
{
    return ast.as<ASTAsterisk>() || ast.as<ASTQualifiedAsterisk>() || ast.as<ASTColumnsRegexpMatcher>()
        || ast.as<ASTColumnsListMatcher>() || ast.as<ASTQualifiedColumnsRegexpMatcher>() || ast.as<ASTQualifiedColumnsListMatcher>();
}

/// Whether the analyzer removes `*` from the arguments of `function`: `count` and `countState`, also with
/// combinators that keep the argument types, so `count(*)` names no column.
bool removesAsterisk(const ASTFunction & function)
{
    String name = function.name;
    while (const auto combinator = AggregateFunctionCombinatorFactory::instance().tryFindSuffix(name))
    {
        if (combinator->transformsArgumentTypes())
            return false;
        name.resize(name.size() - combinator->getName().size());
    }
    const auto lowercase = Poco::toLower(name);
    return (lowercase == "count" || lowercase == "countstate") && Poco::toLower(function.name) != "countdistinct";
}

/// The names that a call can resolve to as a lambda, as `QueryExpressionsAliasVisitor` binds them: the alias of a lambda
/// or of a short identifier, and a lambda parameter.
void collectLambdaNames(const IAST & ast, UnorderedSetWithMemoryTracking<String> & names)
{
    const auto * function = ast.as<ASTFunction>();
    const bool is_lambda = function && (function->isLambdaFunction() || isASTLambdaFunction(*function));
    const auto * identifier = ast.as<ASTIdentifier>();
    if (is_lambda || (identifier && identifier->isShort()))
    {
        if (String alias = ast.tryGetAlias(); !alias.empty())
            names.insert(std::move(alias));
    }

    if (is_lambda && function->arguments && !function->arguments->children.empty())
    {
        const auto * parameters = function->arguments->children.front()->as<ASTFunction>();
        if (parameters && parameters->arguments)
            for (const auto & parameter : parameters->arguments->children)
                if (const auto * parameter_identifier = parameter->as<ASTIdentifier>())
                    names.insert(parameter_identifier->name());
    }

    for (const auto & child : ast.children)
        collectLambdaNames(*child, names);
}

/// `lambda_names` is set for a projection query, see `findColumnMatcherInProjectionQuery`.
const IAST * findColumnMatcherInExpressionImpl(
    const IAST & ast,
    const UnorderedSetWithMemoryTracking<String> * lambda_names,
    UnorderedSetWithMemoryTracking<String> & visited_udfs)
{
    if (isColumnMatcher(ast))
        return &ast;

    const IAST * arguments_with_removed_asterisk = nullptr;
    const auto * function = ast.as<ASTFunction>();
    if (function && canBeUserDefinedSQLFunctionCall(*function))
    {
        /// Each body is walked at most once, so that a cycle among them cannot make this recurse forever.
        auto udf_body = isFunctionComposition(*function) ? ASTPtr{} : UserDefinedSQLFunctionFactory::instance().tryGet(function->name);
        if (udf_body && visited_udfs.insert(function->name).second)
        {
            if (const auto * matcher = findColumnMatcherInExpressionImpl(*udf_body, lambda_names, visited_udfs))
                return matcher;
        }
    }

    if (lambda_names && function && function->arguments
        && std::ranges::any_of(function->arguments->children, [](const ASTPtr & argument) { return argument->as<ASTAsterisk>(); })
        && removesAsterisk(*function) && !lambda_names->contains(function->name))
        arguments_with_removed_asterisk = function->arguments.get();

    for (const auto & child : ast.children)
    {
        if (child->as<ASTSelectQuery>())
            continue;
        if (child.get() == arguments_with_removed_asterisk)
        {
            for (const auto & argument : child->children)
            {
                if (argument->as<ASTAsterisk>())
                    continue;
                if (const auto * matcher = findColumnMatcherInExpressionImpl(*argument, lambda_names, visited_udfs))
                    return matcher;
            }
            continue;
        }
        if (const auto * matcher = findColumnMatcherInExpressionImpl(*child, lambda_names, visited_udfs))
            return matcher;
    }

    return nullptr;
}

}

const IAST * findColumnMatcherInExpression(const IAST & ast)
{
    UnorderedSetWithMemoryTracking<String> visited_udfs;
    return findColumnMatcherInExpressionImpl(ast, nullptr, visited_udfs);
}

const IAST * findColumnMatcherInProjectionQuery(const IAST & ast)
{
    UnorderedSetWithMemoryTracking<String> lambda_names;
    collectLambdaNames(ast, lambda_names);
    UnorderedSetWithMemoryTracking<String> visited_udfs;
    return findColumnMatcherInExpressionImpl(ast, &lambda_names, visited_udfs);
}

}
