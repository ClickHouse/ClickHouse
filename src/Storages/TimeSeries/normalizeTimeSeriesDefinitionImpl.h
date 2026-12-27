#pragma once

#include <Databases/LoadingStrictnessLevel.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/ColumnsDescription.h>
#include <base/types.h>

#include <functional>
#include <map>
#include <boost/smart_ptr/intrusive_ptr.hpp>


namespace DB
{
class ASTCreateQuery;
class IAST;
class SettingsChanges;
struct Settings;

/// The parameters of the normalization of a TimeSeries table definition (see `normalizeTimeSeriesDefinitionImpl`).
/// The information from outside the definition is needed only for a new table; the normalization of an existing table
/// (on ATTACH) doesn't use it, so the corresponding fields can be left empty then.
struct NormalizeTimeSeriesDefinitionParams
{
    /// How the table is loaded: `CREATE`, `SECONDARY_CREATE` or `RESTORE` for a new table, an `ATTACH` level for an existing one.
    LoadingStrictnessLevel mode = LoadingStrictnessLevel::CREATE;

    /// Whether the table is restored from a backup: such a table is an existing one whatever `mode` is.
    bool is_restore_from_backup = false;

    /// Whether the query creates a new table. It's false on ATTACH and when restoring from a backup.
    /// A full-definition ATTACH is accepted only without inner tables, so it is normalized as a new table.
    [[nodiscard]] bool isNewTable() const { return (isFreshDefinition(mode) || !expectsExistingState(mode)) && !is_restore_from_backup; }

    /// The CREATE query of the table from the clause `AS <other_table>`, as it is stored (not normalized).
    /// Required for a new table with that clause.
    boost::intrusive_ptr<const ASTCreateQuery> as_create_query;

    /// Called with each inner columns and inner engine definition and each expression setting copied from `as_create_query`.
    std::function<void(const IAST &)> check_copied_definition;

    /// The columns of every external target table of the query, by the kind of the target
    /// (a table of version 9 or earlier could have external target tables, see TimeSeriesVersion.h).
    /// Required for a new table.
    std::map<ViewTarget::Kind, ColumnsDescription> external_target_columns;

    /// The query-level settings (the `default_table_engine` setting chooses the engines of the inner tables).
    /// Required for a new table.
    const Settings * query_settings = nullptr;

    /// The `uuid_type_version` setting to materialize into the types of the inner columns: under version 2 a bare `UUID`
    /// declared by the user (in INNER COLUMNS or in the `id_type` setting) becomes `UUID2`, and so does the default `id` type.
    /// Must stay 1 (the historical `UUID`) unless the query is a primary user CREATE: an ATTACH, a restore from a backup
    /// or a replayed DDL query must keep the stored types as they are, see `normalizeTimeSeriesDefinition`.
    UInt64 uuid_type_version = 1;

    /// Replaces the calls of SQL user-defined functions in an expression with their definitions. The expressions of the
    /// settings which are stored as strings are not seen by the expansion of the whole query, so they are expanded with
    /// this when `uuid_type_version` is materialized into them (see `materializeUUIDTypeVersionInExpressionSettings`).
    /// May be empty.
    std::function<void(ASTPtr &)> expand_user_defined_functions;
};

/// Normalizes a TimeSeries table definition using only the definition and `params`, without access to the database catalog.
/// Adds missing columns to the definition and reorders all the columns in the canonical way.
/// Computes and stores INNER COLUMNS for each inner target table.
/// Also adds engines of inner tables to the definition if they aren't specified yet.
/// `normalizeTimeSeriesDefinition` (see normalizeTimeSeriesDefinition.h) collects `params` from the database catalog
/// and the query context, then calls this function.
void normalizeTimeSeriesDefinitionImpl(ASTCreateQuery & create_query, const NormalizeTimeSeriesDefinitionParams & params);

/// Materializes the `uuid_type_version` setting into the expressions of the settings which are stored as strings: the
/// `id_generator` setting and the partition keys `samples_partition_by`, `recent_samples_partition_by` and
/// `tags_partition_by`. A type named in them, as in `CAST(..., 'UUID')`, is rewritten the same way as in a `DEFAULT`
/// expression or in an explicit `PARTITION BY` clause, so the expressions keep the same meaning when the definition is
/// replayed. Used for the SETTINGS clause of `CREATE` and for `ALTER TABLE ... MODIFY SETTING`. A setting is rewritten
/// only if the rewrite changed something. An unparsable expression is left as is: `TimeSeriesSettings::loadFromQuery`
/// reports it properly later.
/// The calls of SQL user-defined functions are expanded with `expand_user_defined_functions` (if it is not empty) when
/// the materialization changes the expanded expression, as the expansion of the whole query does for an explicit
/// `PARTITION BY` clause: a bare `UUID` in the body of a SQL function means `UUID2` with version 2.
void materializeUUIDTypeVersionInExpressionSettings(
    SettingsChanges & changes, UInt64 uuid_type_version, const std::function<void(ASTPtr &)> & expand_user_defined_functions);

/// Rewrites the types of a stored TimeSeries definition that are outside its columns list (the inner columns and the
/// `id_type` setting) as loading the definition reads them, see `getStoredDataType`.
void rewriteTimeSeriesStoredTypes(ASTCreateQuery & create_query);

}
