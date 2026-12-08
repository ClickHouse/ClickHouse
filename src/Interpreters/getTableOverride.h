#pragma once
#include <Parsers/IAST_fwd.h>
#include <base/types.h>

namespace DB
{
ASTPtr tryGetTableOverride(const String & mapped_database, const String & table);
}
