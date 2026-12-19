#pragma once
#include <Parsers/IAST_fwd.h>

namespace DB
{

/// Whether the AST contains a subquery at any depth.
/// Used to refuse subqueries in the `DEFAULT`, `MATERIALIZED` and `ALIAS` expressions of columns, also when they are
/// nested inside the arguments of a function (`ALIAS toString((SELECT ...))`).
bool hasSubqueryInTree(const ASTPtr & ast);

}
