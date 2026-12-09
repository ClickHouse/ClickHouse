#pragma once

#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/IInterpreter.h>


namespace DB
{

class ASTCreateHandlerQuery;

/// Handles both CREATE HANDLER and ALTER HANDLER (the AST carries the is_alter flag).
class InterpreterCreateHandlerQuery : public IInterpreter, WithMutableContext
{
public:
    InterpreterCreateHandlerQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_)
        : WithMutableContext(context_), query_ptr(query_ptr_)
    {
    }

    BlockIO execute() override;

    /// Checks that the user of `current_context` may store the handler `create` (a `CREATE HANDLER` statement), and rewrites
    /// it into the stored form: validates its query against the privileges of the user, then resolves and authorizes
    /// its DEFINER and SQL SECURITY. The `CREATE_HANDLER` privilege itself is not checked here.
    /// `mode` is `LoadingStrictnessLevel::RESTORE` for a statement read from a backup: it is checked as if the user
    /// who restores it had written it, except that its definer is not required to exist (users are restored on their own).
    static void checkAccessAndPrepareToStore(
        ASTCreateHandlerQuery & create, const ContextMutablePtr & current_context, LoadingStrictnessLevel mode);

    /// Whether the user of `current_context` has full access. The hosts of an `ON CLUSTER` query cannot check the query of a
    /// handler against the initiating user, so `CREATE HANDLER ... ON CLUSTER`, `ALTER HANDLER ... ON CLUSTER` and
    /// `RESTORE ... ON CLUSTER` of handlers require such a user.
    static bool hasFullAccess(const ContextPtr & current_context);

private:
    ASTPtr query_ptr;
};

}
