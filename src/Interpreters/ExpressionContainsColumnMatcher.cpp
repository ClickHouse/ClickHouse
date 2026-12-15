#include <Interpreters/ExpressionContainsColumnMatcher.h>

#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTFunction.h>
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

const IAST * findColumnMatcherInExpressionImpl(
    const IAST & ast, bool skip_removed_asterisks, UnorderedSetWithMemoryTracking<String> & visited_udfs)
{
    if (isColumnMatcher(ast))
        return &ast;

    const IAST * arguments_with_removed_asterisk = nullptr;
    if (const auto * function = ast.as<ASTFunction>())
    {
        /// Each body is walked at most once, so that a cycle among them cannot make this recurse forever.
        auto udf_body = UserDefinedSQLFunctionFactory::instance().tryGet(function->name);
        if (udf_body && visited_udfs.insert(function->name).second)
        {
            if (const auto * matcher = findColumnMatcherInExpressionImpl(*udf_body, skip_removed_asterisks, visited_udfs))
                return matcher;
        }

        if (skip_removed_asterisks && function->arguments
            && std::ranges::any_of(function->arguments->children, [](const ASTPtr & argument) { return argument->as<ASTAsterisk>(); })
            && removesAsterisk(*function))
            arguments_with_removed_asterisk = function->arguments.get();
    }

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
                if (const auto * matcher = findColumnMatcherInExpressionImpl(*argument, skip_removed_asterisks, visited_udfs))
                    return matcher;
            }
            continue;
        }
        if (const auto * matcher = findColumnMatcherInExpressionImpl(*child, skip_removed_asterisks, visited_udfs))
            return matcher;
    }

    return nullptr;
}

}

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

const IAST * findColumnMatcherInExpression(const IAST & ast)
{
    UnorderedSetWithMemoryTracking<String> visited_udfs;
    return findColumnMatcherInExpressionImpl(ast, false, visited_udfs);
}

const IAST * findColumnMatcherInProjectionQuery(const IAST & ast)
{
    UnorderedSetWithMemoryTracking<String> visited_udfs;
    return findColumnMatcherInExpressionImpl(ast, true, visited_udfs);
}

}
