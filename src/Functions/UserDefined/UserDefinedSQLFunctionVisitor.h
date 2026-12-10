#pragma once

#include <Interpreters/Aliases.h>
#include <Interpreters/InDepthNodeVisitor.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class ASTFunction;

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
    static void visit(ASTPtr & ast, ContextPtr context_, SetWithMemoryTracking<String> * expanded_functions = nullptr);

private:
    /// What the names of the parameters of a SQL function mean in a part of its body.
    struct Scope;

    /// `outer_scope` is the scope of the place of the call, if the call is in the body of another SQL function.
    static ASTPtr tryToReplaceFunction(
        const ASTFunction & function,
        UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
        ContextPtr context_,
        SetWithMemoryTracking<String> * expanded_functions,
        const Scope * outer_scope = nullptr);

    /// Replaces the parameters with the arguments and the calls of SQL functions with their bodies in the children of `node`.
    static void replaceInChildren(
        const ASTPtr & node,
        const Scope & scope,
        UnorderedSetWithMemoryTracking<std::string> & udf_in_replace_process,
        ContextPtr context_,
        SetWithMemoryTracking<String> * expanded_functions);
};

}
