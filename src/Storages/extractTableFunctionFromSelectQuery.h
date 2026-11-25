#pragma once

#include <Parsers/IAST_fwd.h>

namespace DB
{

class ASTFunction;

}


namespace DB
{

ASTFunction * extractTableFunctionFromSelectQuery(ASTPtr & query);

}
