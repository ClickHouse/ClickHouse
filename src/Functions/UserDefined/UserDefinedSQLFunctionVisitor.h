#pragma once

#include <Interpreters/Aliases.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class ASTFunction;
class ASTColumnsApplyTransformer;
class ExpandedASTBudget;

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
    /// Throws `TOO_BIG_AST` when the elements of `ast` and the copies of the bodies and of the arguments
    /// exceed `max_expanded_ast_elements`. A copy stays counted when a later replacement drops it, so the limit
    /// bounds the work as well: functions that ignore their arguments do exponential work for a small result.
    /// Throws `TOO_DEEP_AST` when `ast` is deeper than `max_ast_depth` after a replacement.
    static void visit(ASTPtr & ast, ContextPtr context_);

private:
    /// The type of `collectLambdaNames`.
    using LambdaNames = UnorderedSetWithMemoryTracking<String>;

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
    /// Returns whether the transformer was changed.
    static bool visitApplyTransformer(
        ASTColumnsApplyTransformer & apply_transformer, ContextPtr context_, const LambdaNames & lambda_names, ExpandedASTBudget & budget);

    /// `inside_apply` tells whether `ast` is in the expression of an `APPLY` transformer. Returns whether a call was replaced.
    /// With `keep_root`, `ast` itself is not replaced, only the calls below it.
    static bool visitImpl(
        ASTPtr & ast,
        ContextPtr context_,
        const LambdaNames & lambda_names,
        bool inside_apply,
        ExpandedASTBudget & budget,
        bool keep_root = false);

    /// `outer_scope` is the scope of the place of the call, if the call is in the body of another SQL function.
    /// `precedence` is for the place of the call.
    static ASTPtr tryToReplaceFunction(
        const ASTFunction & function,
        UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
        ContextPtr context_,
        const LambdaPrecedence & precedence,
        ExpandedASTBudget & budget,
        const Scope * outer_scope = nullptr);

    /// Replaces the parameters with the arguments and the calls of SQL functions with their bodies in the children of `node`.
    static void replaceInChildren(
        const ASTPtr & node,
        const Scope & scope,
        UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
        ContextPtr context_,
        const LambdaPrecedence & precedence,
        ExpandedASTBudget & budget);
};

}
