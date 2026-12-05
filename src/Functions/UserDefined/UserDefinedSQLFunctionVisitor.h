#pragma once

#include <Interpreters/Aliases.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>

#include <unordered_set>

namespace DB
{

class ASTFunction;
class ASTColumnsApplyTransformer;

/** Visits ASTFunction nodes and if it is user-defined function replace it with function body.
  * Example:
  *
  * CREATE FUNCTION test_function AS a -> a + 1;
  *
  * Before applying visitor:
  * SELECT test_function(number) FROM system.numbers LIMIT 10;
  *
  * After applying visitor:
  * SELECT number + 1 FROM system.numbers LIMIT 10;
  */
class UserDefinedSQLFunctionVisitor
{
public:
    static void visit(ASTPtr & ast, ContextPtr context_);

private:
    /// The type of `collectLambdaNames`.
    using LambdaNames = std::unordered_set<String>; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: the type of `collectLambdaNames`

    /// What the names of the parameters of a SQL function mean in a part of its body.
    struct Scope;

    /// The lambdas that take precedence over the SQL functions of the same name. The analyzer resolves a lambda before
    /// a SQL function of the same name in the expressions of an `APPLY` transformer, which used not to be expanded here.
    struct LambdaPrecedence
    {
        /// The names of the lambdas declared in the whole query (see `collectLambdaNames`).
        const LambdaNames & query_lambda_names;
        /// If not null, the names of the functions that are not expanded here, because a lambda of the same name
        /// takes precedence over them: inside `APPLY`.
        const LambdaNames * shadowed_names = nullptr;
        /// The names of the functions that are not expanded in the expressions of an `APPLY` transformer in this place.
        const LambdaNames & apply_shadowed_names;
    };

    /// Expands the SQL functions in the expressions of an `APPLY` transformer of the query, see the comment there.
    static void visitApplyTransformer(ASTColumnsApplyTransformer & apply_transformer, ContextPtr context_, const LambdaNames & lambda_names);

    /// `inside_apply` tells whether `ast` is in the expression of an `APPLY` transformer.
    static void visitImpl(ASTPtr & ast, ContextPtr context_, const LambdaNames & lambda_names, bool inside_apply);

    /// `outer_scope` is the scope of the place of the call, if the call is in the body of another SQL function.
    /// `precedence` is for the place of the call.
    static ASTPtr tryToReplaceFunction(
        const ASTFunction & function,
        UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
        ContextPtr context_,
        const LambdaPrecedence & precedence,
        const Scope * outer_scope = nullptr);

    /// Replaces the parameters with the arguments and the calls of SQL functions with their bodies in the children of `node`.
    static void replaceInChildren(
        const ASTPtr & node,
        const Scope & scope,
        UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
        ContextPtr context_,
        const LambdaPrecedence & precedence);
};

}
