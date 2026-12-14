#pragma once

#include <Interpreters/Aliases.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class ASTFunction;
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
    static void visit(ASTPtr & ast, ContextPtr context_, SetWithMemoryTracking<String> * expanded_functions = nullptr);

private:
    /// What the names of the parameters of a SQL function mean in a part of its body.
    struct Scope;

    /// Returns whether a call was replaced. With `keep_root`, `ast` itself is not replaced, only the calls below it.
    static bool visit(
        ASTPtr & ast, ContextPtr context_, ExpandedASTBudget & budget, SetWithMemoryTracking<String> * expanded_functions, bool keep_root = false);

    /// `outer_scope` is the scope of the place of the call, if the call is in the body of another SQL function.
    static ASTPtr tryToReplaceFunction(
        const ASTFunction & function,
        UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
        ContextPtr context_,
        ExpandedASTBudget & budget,
        SetWithMemoryTracking<String> * expanded_functions,
        const Scope * outer_scope = nullptr);

    /// Replaces the parameters with the arguments and the calls of SQL functions with their bodies in the children of `node`.
    static void replaceInChildren(
        const ASTPtr & node,
        const Scope & scope,
        UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
        ContextPtr context_,
        ExpandedASTBudget & budget,
        SetWithMemoryTracking<String> * expanded_functions);
};

}
