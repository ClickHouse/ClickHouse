#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{

class ASTCreateQuery;
class ASTAlterQuery;
class ASTDeleteQuery;
class ASTUpdateQuery;
class ASTSelectWithUnionQuery;

/// Performs RBAC checks of the functions in a table definition with `context`, via `checkAccessOnBuild`.
/// The table builds them with the global context, and `ON CLUSTER` hosts and `Replicated`
/// replicas do not run as the user.
void checkQueryFunctionsAccess(const ASTCreateQuery & create, const ContextPtr & context);

/// Same for the commands of `ALTER`. Skips the query of `MODIFY QUERY`: `checkModifiedQueryPermissions` analyzes it.
void checkQueryFunctionsAccess(const ASTAlterQuery & alter, const ContextPtr & context);

/// Same for all the expressions of a lightweight `DELETE` or `UPDATE`, after UDF expansion in a copy.
void checkQueryFunctionsAccess(const ASTDeleteQuery & query, const ContextPtr & context);
void checkQueryFunctionsAccess(const ASTUpdateQuery & query, const ContextPtr & context);

/// Same for all the expressions of a `SELECT`, for example the query of a restored materialized view.
void checkQueryFunctionsAccess(const ASTSelectWithUnionQuery & query, const ContextPtr & context);

}
