#pragma once

#include "config.h"

#if USE_AVRO

#include <string_view>
#include <vector>

#include <Core/NamesAndTypes.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergViewMetadata.h>

namespace DB
{

/// How a `DataLakeCatalog` database runs an Iceberg view.
struct IcebergViewDefinition
{
    /// The columns of the schema of the current version.
    NamesAndTypesList columns;
    /// The SQL representation of the current version in the first allowed dialect it has, or `nullptr`.
    const Iceberg::ViewSQLRepresentation * representation = nullptr;
    /// The SQL of `representation`, with every table it reads replaced by a table of the database.
    /// Null without `representation`, or if its SQL cannot be run.
    ASTPtr inner_query;
    /// The query that a `SELECT` from the view runs. It is `inner_query` with its columns renamed and cast by position to `columns`,
    /// or, without `inner_query`, a query that throws an exception that tells why the view cannot run.
    ASTPtr query;
    /// The tables and views of the database that `inner_query` reads, as `namespace.name`, without duplicates.
    std::vector<String> referenced_tables;
};

/// The dialects in a value of the setting `iceberg_view_dialects`: comma-separated, trimmed, lowercase, without empty entries.
std::vector<String> parseIcebergViewDialects(std::string_view dialects);

/// A query that throws an exception with `message` when it is run.
ASTPtr makeIcebergViewErrorQuery(const String & message, const ContextPtr & context);

/// Builds the definition of the current version of the view `view_name` (`namespace.name`) of the database `database_name`.
///
/// The SQL is parsed as ClickHouse SQL, whatever its dialect. Its table references are resolved as the view spec says:
/// a single identifier `t` names the table `t` of the default namespace of the version, and `ns.t` names the table `t`
/// of the namespace `ns`. Both become the table `ns.t` of the database. A common table expression is not resolved.
/// A table function is an error: a view reads only the tables of its catalog.
///
/// An error in the SQL - no SQL in an allowed dialect, SQL that does not parse, a table function - does not throw: the view still
/// has its columns, which `DESCRIBE`, `SHOW CREATE` and the listings of the database need. Its `query` throws the error when it is
/// run instead, and `inner_query` is null. Invalid metadata, such as a schema of a type ClickHouse does not read, throws.
IcebergViewDefinition buildIcebergViewDefinition(
    const Iceberg::ViewMetadata & metadata,
    const String & database_name,
    const String & view_name,
    const String & timezone_for_timestamptz,
    const ContextPtr & context);

}

#endif
