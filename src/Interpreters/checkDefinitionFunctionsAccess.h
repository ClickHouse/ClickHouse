#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

class ASTCreateQuery;
class ASTAlterQuery;

/// Performs RBAC checks of the functions in a table definition with `context`, via `checkAccessOnBuild`.
/// The table builds them with the global context, and `ON CLUSTER` hosts and `Replicated`
/// replicas do not run as the user.
void checkDefinitionFunctionsAccess(const ASTCreateQuery & create, const ContextPtr & context);

/// Same for the commands of `ALTER`. Skips the query of `MODIFY QUERY`: `checkModifyQueryAccess` analyzes it.
void checkDefinitionFunctionsAccess(const ASTAlterQuery & alter, const ContextPtr & context);

/// Same for all the expressions of `query`, after UDF expansion in a copy. For a lightweight `DELETE` or `UPDATE` with `ON CLUSTER`.
void checkQueryFunctionsAccess(const ASTPtr & query, const ContextPtr & context);

}
