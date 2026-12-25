#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

/// Expand `GRAPH_TABLE` into a subquery over the underlying vertex and edge tables.
ASTPtr expandGraphTable(const ASTPtr & function, const ContextPtr & context);

}
