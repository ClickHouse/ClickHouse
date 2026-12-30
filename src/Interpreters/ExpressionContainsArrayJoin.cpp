#include <Interpreters/ExpressionContainsArrayJoin.h>

#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Parsers/ASTColumnsTransformers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSelectQuery.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <base/types.h>

namespace DB
{

namespace
{

bool expressionContainsArrayJoinImpl(const IAST & ast, UnorderedSetWithMemoryTracking<String> & visited_udfs);

bool nameIsOrHidesArrayJoin(const String & name, bool can_be_udf, UnorderedSetWithMemoryTracking<String> & visited_udfs)
{
    if (getFunctionCanonicalNameIfAny(name) == "arrayJoin")
        return true;

    if (!can_be_udf)
        return false;

    /// Each body is walked at most once, so that a cycle among them cannot make this recurse forever.
    auto udf_body = UserDefinedSQLFunctionFactory::instance().tryGet(name);
    return udf_body && visited_udfs.insert(name).second && expressionContainsArrayJoinImpl(*udf_body, visited_udfs);
}

bool expressionContainsArrayJoinImpl(const IAST & ast, UnorderedSetWithMemoryTracking<String> & visited_udfs)
{
    checkStackSize();

    if (const auto * function = ast.as<ASTFunction>())
    {
        /// A node written with operator syntax (such as the `f | g` composition) is never a call of a SQL UDF.
        bool can_be_udf = canBeUserDefinedSQLFunctionCall(*function) && !isFunctionComposition(*function);
        if (nameIsOrHidesArrayJoin(function->name, can_be_udf, visited_udfs))
            return true;
    }

    /// `* APPLY f` keeps the function name outside of `children` (its lambda and parameters are children,
    /// so the walk below reaches them).
    if (const auto * apply = ast.as<ASTColumnsApplyTransformer>(); apply && !apply->func_name.empty())
    {
        if (nameIsOrHidesArrayJoin(apply->func_name, /* can_be_udf = */ true, visited_udfs))
            return true;
    }

    for (const auto & child : ast.children)
    {
        if (!child->as<ASTSelectQuery>() && expressionContainsArrayJoinImpl(*child, visited_udfs))
            return true;
    }

    return false;
}

}

bool expressionContainsArrayJoin(const IAST & ast)
{
    UnorderedSetWithMemoryTracking<String> visited_udfs;
    return expressionContainsArrayJoinImpl(ast, visited_udfs);
}

bool expressionContainsArrayJoin(const ASTPtr & ast)
{
    return ast && expressionContainsArrayJoin(*ast);
}

}
