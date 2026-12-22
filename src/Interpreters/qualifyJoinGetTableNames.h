#pragma once

#include <Parsers/IAST_fwd.h>
#include <base/types.h>

#include <string_view>
#include <unordered_set>


namespace DB
{

/// `AddDefaultDatabaseVisitor` leaves the table name of `joinGet` alone, and `joinGet` resolves a bare name in the current
/// database of each evaluation. Qualifies it with `database`, so a stored definition reads the table it was checked against.
/// `scope_aliases` are the aliases of the queries that contain `ast`, `where` names the definition in the error.
/// `in_projection`: refuse a table argument that is not a table name or a string literal, it cannot be bound, and write a bare
/// name qualified as a string literal, which no column or alias can hide.
void qualifyJoinGetTableNames(
    IAST & ast,
    const String & database,
    const std::unordered_set<String> & scope_aliases,
    bool in_projection,
    std::string_view where);

/// The same for the query of a projection, whose `WITH` and `SELECT` aliases are the scope of its root.
void qualifyJoinGetTableNamesInProjection(IAST & projection_query, const String & database);

}
