#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

/// Analyzes the `SELECT` of a fresh view definition and returns its copy with the database added to the names
/// resolved to tables of the catalog (join tree, right operand of `IN`). Throws if a name has no single resolution.
ASTPtr qualifyTableNamesInViewDefinition(const ASTPtr & select, const ContextPtr & context, bool is_parameterized_view = false);

}
