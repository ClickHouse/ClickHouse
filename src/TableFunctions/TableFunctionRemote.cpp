#include <TableFunctions/TableFunctionRemote.h>

#include <Storages/getStructureOfRemoteTable.h>
#include <Storages/StorageDistributed.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/registerTableFunctions.h>
#include <Access/Common/AccessFlags.h>
#include <Access/EnabledRowPolicies.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


void TableFunctionRemote::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    ASTs & args_func = ast_function->children;

    if (args_func.size() != 1)
        throw Exception(help_message, ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH);

    ASTs & args = args_func.at(0)->children;

    /// A stored `CREATE TABLE ... AS remote(...)` keeps loading if it was accepted by the per-stage limit
    /// of an older version, as the `Remote` table engine does.
    auto parsed = parseRemoteFunctionArguments(
        args, context, name, is_cluster_function, secure, help_message, /* dependent_table_id = */ nullptr, glob_caller,
        /* limit_total_addresses = */ !arguments_from_stored_definition);
    cluster = std::move(parsed.cluster);
    remote_table_id = std::move(parsed.remote_table_id);
    sharding_key = std::move(parsed.sharding_key);
    remote_table_function_ptr = std::move(parsed.remote_table_function_ptr);
    settings_changes = std::move(parsed.settings_changes);
    definition_arguments = args;

    /// Validate the settings early, so that a misspelled setting is reported during parsing
    /// rather than at the first read from the storage.
    DistributedSettings{}.applyChanges(settings_changes);
}

void TableFunctionRemote::evaluateArgumentsOfTableDefinition(ASTFunction & ast_function, const ContextPtr & context) const
{
    /// Parsing the arguments replaces the expressions among them with their values. `checkCanBeUsedToCreateTable` checks
    /// the access to the target that these values name, so the definition has to keep them: otherwise each host of
    /// `ON CLUSTER`, each replica of a `Replicated` database, and each load of the table would evaluate the expressions
    /// again, with nobody to check, and could get another target.
    if (!ast_function.arguments)
        return;

    auto parsed = parseRemoteFunctionArguments(
        ast_function.arguments->children, context, name, is_cluster_function, secure, help_message,
        /* dependent_table_id = */ nullptr, glob_caller);

    /// So do the arguments of a table function that is the target, and of the functions of the `remote` family anywhere
    /// in it: in an argument of another function (`loop`) or in a subquery (`view`). The target is analyzed as the user
    /// by `checkAccessToTargetFunction`, and a nested `remote` evaluates its arguments again each time it is analyzed.
    if (parsed.remote_table_function_ptr)
        evaluateArgumentsOfNestedFunctions(parsed.remote_table_function_ptr, context);
}

void TableFunctionRemote::evaluateArgumentsOfNestedFunctions(const ASTPtr & ast, const ContextPtr & context)
{
    if (auto * function = ast->as<ASTFunction>())
    {
        if (auto table_function = TableFunctionFactory::instance().tryGet(function->name, context))
        {
            /// The target itself, if it is a function that overrides it, and a nested function of the `remote` family,
            /// which evaluates the functions nested in its own target in its turn.
            table_function->evaluateArgumentsOfTableDefinition(*function, context);
            if (typeid_cast<const TableFunctionRemote *>(table_function.get()))
                return;
        }
    }

    for (const auto & child : ast->children)
        evaluateArgumentsOfNestedFunctions(child, context);
}

namespace
{

/// Engine arguments are parsed as expressions, which cannot hold a bare select or a nested `SETTINGS`.
bool hasTableFunctionOnlySyntax(const ASTPtr & argument)
{
    const auto * function = argument->as<ASTFunction>();
    if (!function || !function->arguments)
        return false;
    for (const auto & child : function->arguments->children)
        if (child->as<ASTSelectWithUnionQuery>() || child->as<ASTSetQuery>() || hasTableFunctionOnlySyntax(child))
            return true;
    return false;
}

}

ASTPtr TableFunctionRemote::getTableEngineDefinition(bool columns_inferred_from_this_call) const
{
    /// `clusterAllReplicas` has no engine, and `Distributed` is not the same table as `cluster`.
    if (!columns_inferred_from_this_call || is_cluster_function)
        return nullptr;

    /// The engine parses the same arguments; it takes `SETTINGS` after the engine definition.
    ASTs arguments;
    for (const auto & argument : definition_arguments)
    {
        if (argument->as<ASTSetQuery>())
            continue;
        if (hasTableFunctionOnlySyntax(argument))
            return nullptr;
        arguments.push_back(argument->clone());
    }

    auto storage = makeTableEngineDefinition(secure ? "RemoteSecure" : "Remote", std::move(arguments));
    if (!settings_changes.empty())
    {
        auto settings = make_intrusive<ASTSetQuery>();
        settings->is_standalone = false;
        settings->changes = settings_changes;
        storage->set(storage->settings, settings);
    }
    return storage;
}

void TableFunctionRemote::checkCanBeUsedToCreateTable(const ContextPtr & context, bool is_restore_with_known_structure) const
{
    /// `executeImpl` checks the access to the target on a local shard. But for `CREATE TABLE ... AS remote(...)` it is
    /// called with the global context, which is allowed everything, and with `ON CLUSTER` or in a `Replicated` database
    /// it is called by a host that executes the query without the user. So the user who defines the table is checked
    /// here, for what the `Remote` table engine requires of such a user: the table can be used for both reading and
    /// writing, and a query to it can come back to this server with the credentials of the function, not with the
    /// user's (e.g. with `prefer_localhost_replica = 0`).
    if (arguments_from_stored_definition)
        return;

    if (!hasLocalShard())
        return;

    if (remote_table_function_ptr)
    {
        /// With a table function as the target, `remote_table_id` names nothing. The function is analyzed as the user,
        /// also when the columns of the table are given, and executed as the user: see `checkAccessToTargetFunction`.
        try
        {
            getStructureOfRemoteTable(*cluster, remote_table_id, context, remote_table_function_ptr);
            checkAccessToTargetFunction(remote_table_function_ptr, context);
        }
        catch (const Exception & e)
        {
            /// The same concession as the `Remote` table engine makes (see `registerStorageRemote`). What the function
            /// reads may be absent where a table is restored, e.g. the table that `merge` matched has been dropped since
            /// the backup, and a table whose columns are in the backup is restored anyway: a target that cannot be
            /// analyzed cannot be read either. A refusal of the access is never forgiven.
            if (!is_restore_with_known_structure || e.code() == ErrorCodes::ACCESS_DENIED)
                throw;

            LOG_WARNING(
                getLogger("TableFunctionRemote"),
                "Could not analyze the table function that the table function `{}` reads from during RESTORE, "
                "the table is restored with the columns from the backup. Error: {}",
                name, getExceptionMessage(e, /* with_stacktrace= */ true));
        }
        return;
    }

    context->checkAccess(AccessType::SELECT, remote_table_id);
    context->checkAccess(AccessType::INSERT, remote_table_id);

    throwIfRowPolicyFiltersLocalTarget(context);
}

void TableFunctionRemote::throwIfRowPolicyFiltersLocalTarget(const ContextPtr & context) const
{
    /// A query that comes back to this server with the credentials of the function is not filtered by the row policies
    /// of the user. So the grants are not enough when a row policy hides rows of the target from the user.
    if (remote_table_function_ptr || !hasLocalShard())
        return;

    const String & database = remote_table_id.database_name.empty() ? context->getCurrentDatabase() : remote_table_id.database_name;
    auto row_policy_filter = context->getRowPolicyFilter(database, remote_table_id.table_name, RowPolicyFilterType::SELECT_FILTER);
    if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Cannot create a table over {}.{} with the table function `{}` because a row policy applies to it. "
            "A query to the table can read with the credentials of the function the rows that the policy hides",
            backQuoteIfNeed(database), backQuoteIfNeed(remote_table_id.table_name), name);
}

bool TableFunctionRemote::hasLocalShard() const
{
    chassert(cluster);
    return std::ranges::any_of(cluster->getShardsInfo(), [](const auto & shard) { return shard.isLocal(); });
}

void TableFunctionRemote::checkAccessToTargetFunction(const ASTPtr & target_function, const ContextPtr & context)
{
    /// A query to the table is executed on the local shard as a query to the function, with the credentials of the table.
    /// So the user has to be allowed to read from the function. The structure of the function does not tell that: e.g.
    /// the structure of `loop` or of another `remote` over a table requires only SHOW COLUMNS of the table, while a query
    /// requires SELECT.
    ///
    /// A read of the table checks it for the user who reads: `StorageDistributed::read` analyzes the query to the function
    /// as that user, and this executes the function and what the function is made of, to any depth: a nested `remote`
    /// analyzes the query to its target in its turn. The user who defines the table is checked in the same way,
    /// with a query that reads everything from the function.
    auto select_expression_list = make_intrusive<ASTExpressionList>();
    select_expression_list->children.push_back(make_intrusive<ASTAsterisk>());

    auto select_query = make_intrusive<ASTSelectQuery>();
    select_query->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_expression_list));
    select_query->addTableFunction(target_function->clone());

    auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
    select_with_union_query->list_of_selects = make_intrusive<ASTExpressionList>();
    select_with_union_query->list_of_selects->children.push_back(std::move(select_query));
    select_with_union_query->children.push_back(select_with_union_query->list_of_selects);

    InterpreterSelectQueryAnalyzer::getSampleBlock(select_with_union_query, context, SelectQueryOptions().analyze());

    /// The analysis checks the grants, but not the row policies of the user on the table that a nested `remote` reads
    /// on a local shard: a query to it can come back to this server with the credentials of that `remote`, which no
    /// row policy of the user filters. So such a table is checked as the direct target of the function is.
    throwIfRowPolicyFiltersLocalTargetOfNestedFunctions(target_function, context);
}

void TableFunctionRemote::throwIfRowPolicyFiltersLocalTargetOfNestedFunctions(const ASTPtr & ast, const ContextPtr & context)
{
    /// The functions of the `remote` family are found anywhere in the definition: as the target of another `remote`,
    /// as an argument of another function (`loop`), and in a subquery (`view`).
    if (const auto * function = ast->as<ASTFunction>())
    {
        if (auto table_function = TableFunctionFactory::instance().tryGet(function->name, context);
            table_function && typeid_cast<const TableFunctionRemote *>(table_function.get()))
        {
            auto parsed = TableFunctionFactory::instance().get(ast->clone(), context);
            typeid_cast<const TableFunctionRemote &>(*parsed).throwIfRowPolicyFiltersLocalTarget(context);
        }
    }

    for (const auto & child : ast->children)
        throwIfRowPolicyFiltersLocalTargetOfNestedFunctions(child, context);
}

StoragePtr TableFunctionRemote::executeImpl(const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const
{
    /// StorageDistributed supports mismatching structure of remote table, so we can use outdated structure for CREATE ... AS remote(...)
    /// without additional conversion in StorageTableFunctionProxy
    if (cached_columns.empty())
        cached_columns = getActualTableStructure(context, is_insert_query);

    chassert(cluster);

    bool has_local_shard = false;
    for (const auto & shard_info : cluster->getShardsInfo())
    {
        if (shard_info.isLocal())
        {
            has_local_shard = true;
            break;
        }
    }

    if (has_local_shard && !is_insert_query)
        context->checkAccess(AccessType::SELECT, remote_table_id);
    else if (has_local_shard)
        context->checkAccess(AccessType::INSERT, remote_table_id);

    DistributedSettings distributed_settings;
    distributed_settings.applyChanges(settings_changes);

    StoragePtr res = std::make_shared<StorageDistributed>(
            StorageID(getDatabaseName(), table_name),
            cached_columns,
            ConstraintsDescription{},
            String{},
            remote_table_id.database_name,
            remote_table_id.table_name,
            String{},
            context,
            sharding_key,
            String{},
            String{},
            distributed_settings,
            LoadingStrictnessLevel::CREATE,
            /* is_fresh_definition = */ true,
            cluster,
            remote_table_function_ptr,
            !is_cluster_function);

    res->startup();
    return res;
}

ColumnsDescription TableFunctionRemote::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    chassert(cluster);
    return getStructureOfRemoteTable(*cluster, remote_table_id, context, remote_table_function_ptr);
}

TableFunctionRemote::TableFunctionRemote(const std::string & name_, bool secure_)
    : name{name_}, secure{secure_}
{
    is_cluster_function = (name == "cluster" || name == "clusterAllReplicas");
    /// `remoteSecure` is registered with the internal name `remote` (the secure flag is the only
    /// difference), but the error about too many generated addresses has to name the table function
    /// the user actually called.
    glob_caller = RemoteDescriptionCaller{
        fmt::format("Table function '{}'", (secure && name == "remote") ? "remoteSecure" : name),
        TABLE_FUNCTION_REMOTE_MAX_ADDRESSES_SETTING,
        /*listing_alternative=*/ {}};
    help_message = PreformattedMessage::create(
        "Table function '{}' requires from {} to {} parameters: "
        "{}",
        name,
        is_cluster_function ? 0 : 1,
        is_cluster_function ? 4 : 6,
        is_cluster_function ? "[<cluster name or default if not specified>, [<database.table> | [<name of remote database>, <name of remote table>] | <table function>]] [, sharding_key]"
                            : "<addresses pattern> [, <name of remote database>, <name of remote table>] [, username[, password], sharding_key]");
}

namespace
{

/// cluster('cluster_name', table_function(...))
SecretArgumentsSpec clusterSecretArguments()
{
    return {.custom = [](FunctionSecretArgumentsFinder & finder) { finder.maskUnknownTableFunction(1); }};
}

}

void registerTableFunctionRemote(TableFunctionFactory & factory)
{
    factory.registerFunction("remote", {[] () -> TableFunctionPtr { return std::make_shared<TableFunctionRemote>("remote"); }, {.description = R"DOCS_MD(
Table function `remote` allows to access remote servers on-the-fly, i.e. without creating a [Distributed](/reference/engines/table-engines/special/distributed) table. Table function `remoteSecure` is same as `remote` but over a secure connection.

Both functions can be used in `SELECT` and `INSERT` queries when the target is an ordinary `db`/`table`. When the target is itself a table function (for example `remote('127.0.0.1', numbers(10))`), the table is read-only: there is no remote table to insert into, so `INSERT` is rejected with a `NOT_IMPLEMENTED` exception.

## Syntax {#syntax}

```sql
remote(addresses_expr, [db, table, user [, password], sharding_key][, SETTINGS name = value, ...])
remote(addresses_expr, [db.table, user [, password], sharding_key][, SETTINGS name = value, ...])
remote(named_collection[, option=value [,..]][, SETTINGS name = value, ...])
remoteSecure(addresses_expr, [db, table, user [, password], sharding_key][, SETTINGS name = value, ...])
remoteSecure(addresses_expr, [db.table, user [, password], sharding_key][, SETTINGS name = value, ...])
remoteSecure(named_collection[, option=value [,..]][, SETTINGS name = value, ...])
```

## Parameters {#parameters}

| Argument       | Description                                                                                                                                                                                                                                                                                                                                                        |
|----------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `addresses_expr` | A remote server address or an expression that generates multiple addresses of remote servers. Format: `host` or `host:port`.<br/><br/>    The `host` can be specified as a server name, or as an IPv4 or IPv6 address. An IPv6 address must be specified in `[]`.<br/><br/>    The `port` is the TCP port on the remote server. If the port is omitted, it uses [tcp_port](/reference/settings/server-settings/settings/tcp-port#tcp_port) from the server config file for table function `remote` (by default, 9000) and [tcp_port_secure](/reference/settings/server-settings/settings/tcp-port#tcp_port_secure) for table function `remoteSecure` (by default, 9440).<br/><br/>    For IPv6 addresses, a port is required.<br/><br/>    If only parameter `addresses_expr` is specified, `db` and `table` will use `system.one` by default.<br/><br/>    Type: [String](/reference/data-types/string). |
| `db`           | Database name. A database name with a dot is given together with the table, as in `` '`my.db`.`table`' ``, because `'my.db'` is read as `db.table`. Type: [String](/reference/data-types/string).                                                                                                                                                                                                                                                                                             |
| `table`        | Table name. Type: [String](/reference/data-types/string).                                                                                                                                                                                                                                                                                               |
| `user`         | User name. If not specified, `default` is used. Type: [String](/reference/data-types/string).                                                                                                                                                                                                                                                         |
| `password`     | User password. If not specified, an empty password is used. Type: [String](/reference/data-types/string).                                                                                                                                                                                                                                             |
| `sharding_key` | Sharding key to support distributing data across nodes. For example: `insert into remote('127.0.0.1:9000,127.0.0.2', db, table, 'default', rand())`. Type: [UInt32](/reference/data-types/int-uint).                                                                                                                                                 |
| `SETTINGS name = value, ...` | Settings of the Distributed table created by the function, for example `skip_unavailable_shards`. Optional. A setting specified in the query has priority over it. This clause is accepted only inside the table function; the `Remote` and `RemoteSecure` table engines take the same settings after the engine definition, see [Remote and RemoteSecure engines](/reference/engines/table-engines/special/remote). |

Arguments also can be passed using [named collections](/concepts/features/configuration/server-config/named-collections).

## Returned value {#returned-value}

A table located on a remote server.

## Usage {#usage}

The `remote` and `remoteSecure` table functions are intended for ad hoc queries: they re-establish the connection for each request, re-resolve hostnames every time, and do not count errors when working with various replicas. For a permanent, frequently used set of servers on a self-managed deployment, configure a cluster in the server configuration file and use a [`Distributed`](/reference/engines/table-engines/special/distributed) table instead; always create it ahead of time rather than issuing many `remote` queries. For a persistent remote table without a configured cluster — and in ClickHouse Cloud, where the `Distributed` engine is not available — use the [`Remote` and `RemoteSecure`](/reference/engines/table-engines/special/remote) table engines.

The `remote` table function can be useful in the following cases:

- One-time data migration from one system to another
- Accessing a specific server for data comparison, debugging, and testing, i.e. ad-hoc connections.
- Queries between various ClickHouse clusters for research purposes.
- Infrequent distributed requests that are made manually.
- Distributed requests where the set of servers is re-defined each time.

The same parameters can be used with the `Remote` and `RemoteSecure` table engines to create a persistent table instead of an ad-hoc one, see [Remote and RemoteSecure engines](/reference/engines/table-engines/special/remote). The only difference is the `SETTINGS` clause: the engines take it after the engine definition, `ENGINE = Remote(...) SETTINGS skip_unavailable_shards = 1`, not among the arguments.

### Addresses {#addresses}

```text
example01-01-1
example01-01-1:9440
example01-01-1:9000
localhost
127.0.0.1
[::]:9440
[::]:9000
[2a02:6b8:0:1111::11]:9000
```

Multiple addresses can be comma-separated. In this case, ClickHouse will use distributed processing and send the query to all specified addresses (like shards with different data). Example:

```text
example01-01-1,example01-02-1
```

## Examples {#examples}

### Selecting data from a remote server: {#selecting-data-from-a-remote-server}

```sql
SELECT * FROM remote('127.0.0.1', db.remote_engine_table) LIMIT 3;
```

Or using [named collections](/concepts/features/configuration/server-config/named-collections):

```sql
CREATE NAMED COLLECTION creds AS
        host = '127.0.0.1',
        database = 'db';
SELECT * FROM remote(creds, table='remote_engine_table') LIMIT 3;
```

### Inserting data into a table on a remote server: {#inserting-data-into-a-table-on-a-remote-server}

```sql
CREATE TABLE remote_table (name String, value UInt32) ENGINE=Memory;
INSERT INTO FUNCTION remote('127.0.0.1', currentDatabase(), 'remote_table') VALUES ('test', 42);
SELECT * FROM remote_table;
```

### Migration of tables from one system to another: {#migration-of-tables-from-one-system-to-another}

This example uses one table from a sample dataset.  The database is `imdb`, and the table is `actors`.

#### On the source ClickHouse system (the system that currently hosts the data) {#on-the-source-clickhouse-system-the-system-that-currently-hosts-the-data}

- Verify the source database and table name (`imdb.actors`)

  ```sql
  show databases
  ```

  ```sql
  show tables in imdb
  ```

- Get the CREATE TABLE statement from the source:

```sql
  SELECT create_table_query
  FROM system.tables
  WHERE database = 'imdb' AND table = 'actors'
  ```

  Response

  ```sql
  CREATE TABLE imdb.actors (`id` UInt32,
                            `first_name` String,
                            `last_name` String,
                            `gender` FixedString(1))
                  ENGINE = MergeTree
                  ORDER BY (id, first_name, last_name, gender);
  ```

#### On the destination ClickHouse system {#on-the-destination-clickhouse-system}

- Create the destination database:

  ```sql
  CREATE DATABASE imdb
  ```

- Using the CREATE TABLE statement from the source, create the destination:

  ```sql
  CREATE TABLE imdb.actors (`id` UInt32,
                            `first_name` String,
                            `last_name` String,
                            `gender` FixedString(1))
                  ENGINE = MergeTree
                  ORDER BY (id, first_name, last_name, gender);
  ```

#### Back on the source deployment {#back-on-the-source-deployment}

Insert into the new database and table created on the remote system.  You will need the host, port, username, password, destination database, and destination table.

```sql
INSERT INTO FUNCTION
remoteSecure('remote.clickhouse.cloud:9440', 'imdb.actors', 'USER', 'PASSWORD')
SELECT * from imdb.actors
```

## Globbing {#globs-in-addresses}

Patterns in `{ }` are used to generate a set of shards and to specify replicas. If there are multiple pairs of `{ }`, then the direct product of the corresponding sets is generated.

The following pattern types are supported.

- `{a,b,c}` - Represents any of alternative strings `a`, `b` or `c`. The pattern is replaced with `a` in the first shard address and replaced with `b` in the second shard address and so on. For instance, `example0{1,2}-1` generates addresses `example01-1` and `example02-1`.
- `{N..M}` - A range of numbers. This pattern generates shard addresses with incrementing indices from `N` to (and including) `M`. For instance, `example0{1..2}-1` generates `example01-1` and `example02-1`.
- `{0n..0m}` - A range of numbers with leading zeroes. This pattern preserves leading zeroes in indices. For instance, `example{01..03}-1` generates `example01-1`, `example02-1` and `example03-1`.
- `{a|b}` - Any number of variants separated by a `|`. The pattern specifies replicas. For instance, `example01-{1|2}` generates replicas `example01-1` and `example01-2`.

The query will be sent to the first healthy replica. However, for `remote` the replicas are iterated in the order currently set in the [load_balancing](/reference/settings/session-settings/load-balancing#load_balancing) setting.
The number of generated addresses is limited by [table_function_remote_max_addresses](/reference/settings/session-settings/table#table_function_remote_max_addresses) setting.
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, remoteSecretArguments(),
        {.named_collection_argument = 0, .is_expression_argument_fn = isRemoteExpressionArgument}});
    factory.registerFunction("remoteSecure", {[] () -> TableFunctionPtr { return std::make_shared<TableFunctionRemote>("remote", /* secure = */ true); }, {.description = R"DOC(Like the remote table function, but establishes a TLS-encrypted (secure) connection to the remote server.)DOC", .category = FunctionDocumentation::Category::TableFunction}, remoteSecretArguments(),
        {.named_collection_argument = 0, .is_expression_argument_fn = isRemoteExpressionArgument}});
    factory.registerFunction("cluster", {[] () -> TableFunctionPtr { return std::make_shared<TableFunctionRemote>("cluster"); }, {.description = R"DOCS_MD(
Allows accessing all shards (configured in the `remote_servers` section) of a cluster without creating a [Distributed](/reference/engines/table-engines/special/distributed) table. Only one replica of each shard is queried.

`clusterAllReplicas` function — same as `cluster`, but all replicas are queried. Each replica in a cluster is used as a separate shard/connection.

<Note>
All available clusters are listed in the [system.clusters](/reference/system-tables/clusters) table.
</Note>

## Syntax {#syntax}

```sql
cluster(['cluster_name', db.table, sharding_key][, SETTINGS name = value, ...])
cluster(['cluster_name', db, table, sharding_key][, SETTINGS name = value, ...])
clusterAllReplicas(['cluster_name', db.table, sharding_key][, SETTINGS name = value, ...])
clusterAllReplicas(['cluster_name', db, table, sharding_key][, SETTINGS name = value, ...])
```
## Arguments {#arguments}

| Arguments                   | Type                                                                                                                                              |
|-----------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|
| `cluster_name`              | Name of a cluster that is used to build a set of addresses and connection parameters to remote and local servers, set `default` if not specified. |
| `db.table` or `db`, `table` | Name of a database and a table.                                                                                                                   |
| `sharding_key`              | A sharding key. Optional. Needs to be specified if the cluster has more than one shard.                                                           |
| `SETTINGS name = value, ...` | Settings of the Distributed table created by the function, for example `skip_unavailable_shards`. Optional. A setting specified in the query has priority over it. |

## Returned value {#returned-value}

The dataset from clusters.

## Using macros {#using-macros}

`cluster_name` can contain macros — substitution in `{}`. The substituted value is taken from the [macros](/reference/settings/server-settings/settings/other#macros) section of the server configuration file.

Example:

```sql
SELECT * FROM cluster('{cluster}', default.example_table);
```

## Usage and recommendations {#usage_recommendations}

Using the `cluster` and `clusterAllReplicas` table functions are less efficient than creating a `Distributed` table because in this case, the server connection is re-established for every request. When processing a large number of queries, please always create the `Distributed` table ahead of time, and do not use the `cluster` and `clusterAllReplicas` table functions.

The `cluster` and `clusterAllReplicas` table functions can be useful in the following cases:

- Accessing a specific cluster for data comparison, debugging, and testing.
- Queries to various ClickHouse clusters and replicas for research purposes.
- Infrequent distributed requests that are made manually.

Connection settings like `host`, `port`, `user`, `password`, `compression`, `secure` are taken from `<remote_servers>` config section. See details in [Distributed engine](/reference/engines/table-engines/special/distributed).

## Related {#related}

- [skip_unavailable_shards](/reference/settings/session-settings/skip-unavailable-shards#skip_unavailable_shards)
- [load_balancing](/reference/settings/session-settings/load-balancing#load_balancing)
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, clusterSecretArguments(),
        {.allow_readonly = true, .is_expression_argument_fn = isRemoteExpressionArgument}});
    factory.registerFunction("clusterAllReplicas", {[] () -> TableFunctionPtr { return std::make_shared<TableFunctionRemote>("clusterAllReplicas"); }, {.description = R"DOC(Like the cluster table function, but queries all replicas of every shard in the cluster instead of a single replica per shard.)DOC", .category = FunctionDocumentation::Category::TableFunction}, clusterSecretArguments(),
        {.allow_readonly = true, .is_expression_argument_fn = isRemoteExpressionArgument}});
}

}
