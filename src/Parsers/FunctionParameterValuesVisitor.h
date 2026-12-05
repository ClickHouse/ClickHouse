#pragma once

#include <Core/Block.h>
#include <Parsers/IAST_fwd.h>
#include <Interpreters/Context_fwd.h>


namespace DB
{

/// Find parameters in a query parameter values and collect their values into a block, one size-1 column per parameter.
Block analyzeFunctionParamValues(const ASTPtr & ast, ContextPtr context);

}
