#pragma once

#include <Interpreters/Cluster.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>
#include <Parsers/IAST_fwd.h>
#include <Common/LoggingFormatStringHelpers.h>
#include <Common/SettingsChanges.h>
#include <Common/parseRemoteDescription.h>


namespace DB
{

/// The result of parsing the arguments of the `remote`/`remoteSecure`/`cluster`/`clusterAllReplicas`
/// table functions or the `Remote`/`RemoteSecure` storage engines. It is everything needed to
/// construct a `StorageDistributed`.
struct ParsedRemoteFunctionArguments
{
    ClusterPtr cluster;
    StorageID remote_table_id = StorageID::createEmpty();
    ASTPtr sharding_key;
    ASTPtr remote_table_function_ptr;

    /// Changes from a SETTINGS clause among the arguments, e.g.
    /// clusterAllReplicas('default', system.query_log, SETTINGS skip_unavailable_shards = 1).
    /// They are applied to the `DistributedSettings` of the created `StorageDistributed`.
    SettingsChanges settings_changes;
};

/// Parses the database argument of the positional `remote` signatures: `'db'` is a database name, `'db.table'` and
/// `` '`db`.`table`' `` are qualified table names; only the last form can have a dot in a name, and only as a string
/// literal written in the query, not as a value of an identifier or of an expression such as `''` (the current
/// database). A database name is returned with an empty `database` and the name in `table`, like
/// `QualifiedTableName::tryParseFromString` does. The engine, the secret masking and the dependency tracking must all
/// use it, so that they always agree on the table and on where the password is.
std::optional<QualifiedTableName> tryParseRemoteDatabaseArgument(const String & argument, bool is_string_literal);

/// Writes a remote table as the arguments of the positional `remote` signatures that `tryParseRemoteDatabaseArgument`
/// reads back: `'db', 'table'`, or `` '`db`.`table`' `` when the database name has a dot.
ASTs formatRemoteTableArguments(const String & database, const String & table);

/// Parses the arguments shared by the `remote` family of table functions and the `Remote`/`RemoteSecure`
/// storage engines. `args` is the list of argument expressions (may be modified in place during evaluation).
///
/// Lives in `Storages` (the `dbms` library) rather than in `TableFunctions` so that it is available to
/// `StorageDistributed` without pulling in `clickhouse_table_functions`, which is not linked into every
/// target that uses `dbms` (e.g. `unit_tests_dbms`).
///
/// `dependent_table_id` is used only when the addresses are given as a named collection: the persistent
/// `Remote`/`RemoteSecure` engines pass their own `StorageID` so that the table is registered as a dependent
/// of the named collection (blocking `DROP NAMED COLLECTION` while the table exists). Table-function callers
/// leave it null because their lifetime is bound to the query.
///
/// `caller` names the surface the user actually invoked (`Table function 'remoteSecure'`,
/// `Table engine 'RemoteSecure'`, ...) when the addresses expression generates more addresses
/// than `table_function_remote_max_addresses` allows. `name` cannot serve that purpose: it is an
/// internal name shared by several surfaces (e.g. it stays `remote` for `remoteSecure`).
///
/// `limit_total_addresses` is passed on to `parseRemoteDescriptionWithFailover`: it is unset when the
/// server loads a definition it stored itself, which has to load even if it was accepted by an older
/// version that limited the shards and the replicas of every shard separately.
ParsedRemoteFunctionArguments parseRemoteFunctionArguments(
    ASTs & args,
    ContextPtr context,
    const std::string & name,
    bool is_cluster_function,
    bool secure,
    const PreformattedMessage & help_message,
    const StorageID * dependent_table_id = nullptr,
    const RemoteDescriptionCaller & caller = {},
    bool limit_total_addresses = true);

/// The message about the wrong number of arguments of the `Remote` (or, if `secure`, `RemoteSecure`) table engine.
PreformattedMessage getRemoteEngineHelpMessage(bool secure);

/// The `caller` argument of `parseRemoteFunctionArguments` for the `Remote` (or, if `secure`, `RemoteSecure`) table engine.
RemoteDescriptionCaller getRemoteEngineDescriptionCaller(bool secure);

/// Whether a `Remote`/`RemoteSecure` engine argument is the sharding key or the table function, kept as expressions.
bool isRemoteExpressionArgument(const ASTs & arguments, size_t position);

}
