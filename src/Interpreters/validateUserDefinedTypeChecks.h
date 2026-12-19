#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

void validateUserDefinedTypeChecks(const String & base_type, const ASTs & predicates, const ContextPtr & context);
ASTPtr bindUserDefinedTypeCheck(const IAST & check, const String & column_name);

}
