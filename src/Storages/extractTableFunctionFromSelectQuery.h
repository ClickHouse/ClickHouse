#pragma once

#include <Parsers/IAST_fwd.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>

namespace DB
{

/// Returns the table function of the first table expression of a `SELECT` query for modification, or nullptr.
/// `query` is a query that the caller owns: if it, or a node on the way to the function, is shared, it is replaced with a copy.
ASTFunction * extractTableFunctionFromSelectQuery(ASTPtr & query);

}
