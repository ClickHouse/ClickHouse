#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{

class ASTCreateQuery;
class ASTAlterQuery;

/// Performs RBAC checks of the functions in a table definition with `context`, via `checkAccessOnBuild`.
/// The table builds them with the global context, and `ON CLUSTER` hosts and `Replicated`
/// replicas do not run as the user.
void checkDefinitionFunctionsAccess(const ASTCreateQuery & create, const ContextPtr & context);

/// Same for `ALTER`, except mutation commands and the query of `MODIFY QUERY`, which is analyzed with the user's context.
void checkDefinitionFunctionsAccess(const ASTAlterQuery & alter, const ContextPtr & context);

}
