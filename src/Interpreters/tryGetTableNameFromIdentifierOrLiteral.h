#pragma once

#include <Core/QualifiedTableName.h>
#include <Parsers/IAST_fwd.h>

#include <optional>

namespace DB
{

/// The table named by an argument that is an identifier `[db.]table` or a string '[db.]table'.
/// Nothing for another argument, and for a query parameter, which has no name yet.
std::optional<QualifiedTableName> tryGetTableNameFromIdentifierOrLiteral(const ASTPtr & arg);

}
