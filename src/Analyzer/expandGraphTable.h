#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

/// Expand `GRAPH_TABLE` into a subquery over the underlying vertex and edge tables.
/// `query_root` is the whole query that contains `function`, where lambdas called by the graph expressions can be defined.
ASTPtr expandGraphTable(const ASTPtr & function, const ContextPtr & context, const ASTPtr & query_root);

}
