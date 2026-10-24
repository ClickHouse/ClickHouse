#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{

class ASTCreateQuery;
class ASTAlterQuery;

/// Resolves the functions of the expressions stored in a table definition (column defaults and `TTL`,
/// keys, table `TTL`, indices, projections, constraints, engine arguments) with `context`.
/// Resolving a function runs its `create`, which checks access. The table builds these expressions
/// with the global context, which skips the check.
void checkDefinitionFunctionsAccess(const ASTCreateQuery & create, const ContextPtr & context);

/// Same for the definitions added or modified by `ALTER`. Mutation commands are not checked.
void checkDefinitionFunctionsAccess(const ASTAlterQuery & alter, const ContextPtr & context);

}
