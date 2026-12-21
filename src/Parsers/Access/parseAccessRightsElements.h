#pragma once

#include <Core/Types.h>
#include <Parsers/IParser.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{
class AccessFlags;
class AccessRightsElements;

/// Parses a list of privileges, for example "SELECT, INSERT".
bool parseAccessFlags(IParser::Pos & pos, Expected & expected, AccessFlags & access_flags);

/// Parses a list of privileges which can be written with lists of columns.
/// For example "SELECT(a), INSERT(b, c), DROP".
bool parseAccessFlagsWithColumns(IParser::Pos & pos, Expected & expected,
                                 VectorWithMemoryTracking<std::pair<AccessFlags, Strings>> & access_and_columns);

/// Parses a list of privileges with columns and tables or databases or wildcards,
/// For examples, "SELECT(a), INSERT(b,c) ON mydb.mytable, DROP ON mydb.*"
bool parseAccessRightsElementsWithoutOptions(IParser::Pos & pos, Expected & expected, AccessRightsElements & elements);

/// The same for a stored GRANT or REVOKE, which can name access types unknown to this server; their names go to `unknown_access_types`.
/// A GRANT skips them. A REVOKE revokes everything grantable on their target instead, and fails to parse if that target can be a parameter.
bool parseStoredAccessRightsElements(IParser::Pos & pos, Expected & expected, bool is_revoke, AccessRightsElements & elements, Strings & unknown_access_types);

}
