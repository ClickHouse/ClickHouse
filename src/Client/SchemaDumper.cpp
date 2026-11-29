#include <Client/SchemaDumper.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Client/IServerConnection.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Compression/CompressionFactory.h>
#include <Core/Block.h>
#include <Core/Defines.h>
#include <Core/Field.h>
#include <Core/Protocol.h>
#include <Core/ProtocolDefines.h>
#include <Core/QualifiedTableName.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/TypeTree.h>
#include <Databases/TablesDependencyGraph.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <Databases/removeWhereConditionPlaceholder.h>
#include <Dictionaries/getDictionaryConfigurationFromAST.h>
#include <Functions/FunctionFactory.h>
#include <IO/Archives/ArchiveUtils.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/QueryConstructionSettings.h>
#include <Interpreters/StorageID.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/getClusterName.h>
#include <Interpreters/misc.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Parsers/ASTAssignment.h>
#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTConstraintDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTProjectionDeclaration.h>
#include <Parsers/ASTProjectionSelectQuery.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTRefreshStrategy.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTTLElement.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Parsers/ASTWithElement.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/FieldFromAST.h>
#include <Parsers/IAST.h>
#include <Parsers/IParser.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/ParserDataType.h>
#include <Parsers/ParserSelectWithUnionQuery.h>
#include <Parsers/TokenIterator.h>
#include <Parsers/parseQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/IndicesDescription.h>
#include <Storages/StorageURL.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Storages/TimeSeries/createTimeSeriesInnerTable.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <base/EnumReflection.h>
#include <Poco/Net/IPAddress.h>
#include <Poco/NumberParser.h>
#include <Poco/String.h>
#include <Common/Exception.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/StringUtils.h>
#include <Common/escapeForFileName.h>
#include <Common/isLocalAddress.h>
#include <Common/parseAddress.h>
#include <Common/parseRemoteDescription.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <bit>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <optional>
#include <ostream>
#include <set>
#include <string_view>
#include <tuple>
#include <vector>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsUInt64 table_function_remote_max_addresses;
    extern const SettingsUInt64 max_ast_elements;
}

namespace ErrorCodes
{
    extern const int CLUSTER_DOESNT_EXIST;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_WRITE_TO_FILE;
    extern const int NOT_IMPLEMENTED;
    extern const int ACCESS_DENIED;
}

namespace
{

bool startsWithCaseInsensitive(std::string_view s, std::string_view prefix)
{
    return prefix.size() <= s.size() && equalsCaseInsensitive(s.substr(0, prefix.size()), prefix);
}

bool endsWithCaseInsensitive(std::string_view s, std::string_view suffix)
{
    return suffix.size() <= s.size() && equalsCaseInsensitive(s.substr(s.size() - suffix.size()), suffix);
}

/// Visits `node` and its subtree, except the `skip` subtree.
void forEachNode(const IAST & node, const std::function<void(const IAST &)> & visit, const IAST * skip = nullptr)
{
    if (&node == skip)
        return;
    visit(node);
    for (const auto & child : node.children)
        forEachNode(*child, visit, skip);
    /// A TTL's GROUP BY keys and SET assignments are not in its `children`.
    if (const auto * ttl = node.as<ASTTTLElement>())
        for (const auto * parts : {&ttl->group_by_key, &ttl->group_by_assignments})
            for (const auto & part : *parts)
                forEachNode(*part, visit, skip);
}

/// Sends `query`, calling `handle_block` for each received `Data` packet, in order.
void executeQuery(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    const String & query,
    const std::function<void(const Block &)> & handle_block,
    const Settings & base_settings,
    bool show_datalake_catalogs = false,
    bool show_remote_databases = false)
{
    /// `system.tables` hides catalog/remote databases without these; in the query text because
    /// LocalConnection drops the settings argument.
    String query_to_send = query;
    /// Only when needed: constraints reject even a no-op change, so a redundant clause
    /// fails under readonly=1 and under a profile pinning the setting CONST on.
    std::string settings_clause;
    if (show_datalake_catalogs)
        settings_clause += "show_data_lake_catalogs_in_system_tables = 1";
    if (show_remote_databases)
    {
        if (!settings_clause.empty())
            settings_clause += ", ";
        settings_clause += "show_remote_databases_in_system_tables = 1";
    }
    if (!settings_clause.empty())
        query_to_send += " SETTINGS " + settings_clause;

    connection.sendQuery(
        timeouts, query_to_send, {} /* query_parameters */, "" /* query_id */, QueryProcessingStage::Complete,
        &base_settings, &client_info, false, {} /* external_roles*/, {});

    while (true)
    {
        Packet packet = connection.receivePacket();
        switch (packet.type)
        {
            case Protocol::Server::Data:
                handle_block(packet.block);
                continue;

            case Protocol::Server::TimezoneUpdate:
            case Protocol::Server::Progress:
            case Protocol::Server::ProfileInfo:
            case Protocol::Server::Totals:
            case Protocol::Server::Extremes:
            case Protocol::Server::Log:
            case Protocol::Server::ProfileEvents:
                continue;

            case Protocol::Server::Exception:
                packet.exception->rethrow();
                return;

            case Protocol::Server::EndOfStream:
                return;

            default:
                throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_SERVER, "Unknown packet {} from server {}",
                    packet.type, connection.getDescription());
        }
    }
}

/// Splits a comma-separated list, supporting whitespace and doubled-backquote escaping.
std::vector<String> splitDatabaseList(const String & list)
{
    std::vector<String> result;
    size_t pos = 0;

    while (pos <= list.size())
    {
        while (pos < list.size() && isWhitespaceASCII(list[pos]))
            ++pos;

        if (pos < list.size() && list[pos] == '`')
        {
            String name;
            ++pos;
            while (true)
            {
                if (pos >= list.size())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Unterminated backquoted database name in list: {}", list);
                if (list[pos] == '`')
                {
                    /// A doubled backquote is an escaped one.
                    if (pos + 1 < list.size() && list[pos + 1] == '`')
                    {
                        name += '`';
                        pos += 2;
                        continue;
                    }
                    ++pos;
                    break;
                }
                name += list[pos++];
            }

            while (pos < list.size() && isWhitespaceASCII(list[pos]))
                ++pos;
            if (pos < list.size() && list[pos] != ',')
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Unexpected text after a backquoted database name in list: {}", list);

            if (!name.empty())
                result.push_back(std::move(name));
            if (pos >= list.size())
                break;
            ++pos;
            continue;
        }

        size_t comma = list.find(',', pos);
        size_t end = (comma == String::npos) ? list.size() : comma;

        size_t begin = pos;
        size_t trimmed_end = end;
        while (trimmed_end > begin && isWhitespaceASCII(list[trimmed_end - 1]))
            --trimmed_end;

        if (trimmed_end > begin)
            result.emplace_back(list, begin, trimmed_end - begin);

        if (comma == String::npos)
            break;
        pos = comma + 1;
    }
    return result;
}

/// Fetches all values of a single-column `String` query result, in row order.
/// A result column can arrive wrapped in an internal representation (`Const` over a local connection,
/// `Replicated`, `Sparse`); every cast below reads the unwrapped block instead.
Block unwrapColumns(const Block & block)
{
    Block full = block;
    for (auto & column : full)
        column.column = column.column->convertToFullIfWrapped();
    return full;
}

std::vector<String> fetchStringColumn(
    IServerConnection & connection, const ConnectionTimeouts & timeouts, const ClientInfo & client_info, const String & query,
    const Settings & base_settings)
{
    std::vector<String> result;
    executeQuery(connection, timeouts, client_info, query, [&](const Block & block)
    {
        if (block.empty())
            return;

        const Block full = unwrapColumns(block);
        const ColumnString & column = typeid_cast<const ColumnString &>(*full.getByPosition(0).column);
        for (size_t i = 0; i < column.size(); ++i)
            result.emplace_back(column[i].safeGet<String>());
    }, base_settings);
    return result;
}

struct DatabaseInfo
{
    String engine;
    bool is_external = false;
};

std::map<String, DatabaseInfo> fetchDatabaseInfo(
    IServerConnection & connection, const ConnectionTimeouts & timeouts, const ClientInfo & client_info, const Settings & base_settings)
{
    std::map<String, DatabaseInfo> result;
    executeQuery(
        connection,
        timeouts,
        client_info,
        "SELECT name, engine, is_external FROM system.databases ORDER BY name",
        [&](const Block & block)
        {
            if (block.empty())
                return;
            const Block full = unwrapColumns(block);
            const auto & name_col = typeid_cast<const ColumnString &>(*full.getByPosition(0).column);
            const auto & engine_col = typeid_cast<const ColumnString &>(*full.getByPosition(1).column);
            const auto & external_col = typeid_cast<const ColumnUInt8 &>(*full.getByPosition(2).column);
            for (size_t i = 0; i < name_col.size(); ++i)
                result.emplace(
                    name_col[i].safeGet<String>(), DatabaseInfo{engine_col[i].safeGet<String>(), external_col.getData()[i] != 0});
        },
        base_settings);
    return result;
}

/// Reads two parallel `Array(String)` fields as (first, second) pairs.
std::vector<std::pair<String, String>> readPairArray(const Field & firsts_field, const Field & seconds_field)
{
    const Array & firsts = firsts_field.safeGet<Array>();
    const Array & seconds = seconds_field.safeGet<Array>();
    if (firsts.size() != seconds.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mismatched dependency array sizes");

    std::vector<std::pair<String, String>> result;
    for (size_t i = 0; i < firsts.size(); ++i)
        result.emplace_back(firsts[i].safeGet<String>(), seconds[i].safeGet<String>());
    return result;
}

struct NamedCollectionDependencies
{
    bool unscannable = false;
    std::vector<String> confirmed;
    std::vector<String> unconfirmed;
};

/// One dumped table, with enough dependency information to order it for replay.
struct TableInfo
{
    String database;
    String name;
    String create_query;
    bool emit = true;
    std::vector<std::pair<String, String>> dependencies; /// (database, name) pairs this table must be created after
    /// Database-less references no dumped database contains. They resolve against `database` on
    /// replay, which does not contain them either, so the dump cannot create them.
    std::vector<String> unresolved_references;
    /// Database-less references that an omitted external database, whose tables are not listed, may also hold.
    std::vector<String> unchecked_references;
    /// (database, table, call) for a table in the dump read through a `remote*` address not shown to be this server.
    std::vector<std::tuple<String, String, String>> unproven_remote_reads;
    NamedCollectionDependencies named_collections;
    /// Materialized view only: replay may reach a check that `allow_materialized_view_with_bad_select` relaxes.
    bool needs_bad_select_gate = false;
    /// Typing settings, and the analyzer gates they need, set right before this CREATE, so it analyzes as on the source.
    std::vector<std::pair<String, bool>> typing_settings;
    /// The user a view runs as (`DEFINER`). A user is not in any database, so the dump does not create it.
    std::optional<String> definer;
    /// Refreshable materialized view only: the views it waits for (`DEPENDS ON`). CREATE does not need them to exist, and
    /// they may form a cycle, so they do not order the dump.
    std::vector<std::pair<String, String>> refresh_dependencies;
};

/// A table of a dumped database as a probe of a stored query sees it, generated inner tables included.
struct ProbedTable
{
    String engine;
    String create_query;
    /// Materialized view only: its `TO` target, explicit or implicit.
    std::pair<String, String> target;
};
using ProbedTables = std::map<std::pair<String, String>, ProbedTable>;

/// One `system.tables` row as fetched, before implicit storage tables are filtered out and the
/// final dependency list per table is assembled.
struct RawTableRow
{
    String database;
    String name;
    String engine;
    String create_query;
    String as_select;
    UUID uuid;
    std::vector<std::pair<String, String>> loading_dependencies;
    std::vector<std::pair<String, String>> dependents; /// views/dictionaries that read from this table
    std::vector<String> unresolved_references;
    std::vector<String> unchecked_references;
    std::vector<std::tuple<String, String, String>> unproven_remote_reads;
    NamedCollectionDependencies named_collections;
    String target_database; /// materialized view only: its `TO` target, explicit or implicit
    String target_table;
};

/// Detects when system.tables visibility settings must be enabled for selected external databases.
/// Redundant SETTINGS clauses are avoided because constrained profiles can reject them.
struct ExternalTableVisibility
{
    bool show_datalake_catalogs = false;
    bool show_remote_databases = false;
};

ExternalTableVisibility detectExternalTableVisibility(
    IServerConnection & connection, const ConnectionTimeouts & timeouts, const ClientInfo & client_info,
    const String & database_list, const Settings & base_settings)
{
    auto datalake_databases = fetchStringColumn(connection, timeouts, client_info,
        "SELECT name FROM system.databases WHERE engine = 'DataLakeCatalog' AND name IN (" + database_list + ")", base_settings);

    auto remote_databases = fetchStringColumn(connection, timeouts, client_info,
        "SELECT name FROM system.databases WHERE engine IN ('MySQL', 'PostgreSQL', 'Remote', 'RemoteSecure', 'Cluster') AND name IN ("
            + database_list + ")",
        base_settings);

    bool session_shows_catalogs = false;
    if (!datalake_databases.empty())
        session_shows_catalogs = fetchStringColumn(connection, timeouts, client_info,
            "SELECT toString(getSetting('show_data_lake_catalogs_in_system_tables') = 1)", base_settings).at(0) == "1";

    bool session_shows_remote = false;
    if (!remote_databases.empty())
        session_shows_remote = fetchStringColumn(connection, timeouts, client_info,
            "SELECT toString(getSetting('show_remote_databases_in_system_tables') = 1)", base_settings).at(0) == "1";

    return { !datalake_databases.empty() && !session_shows_catalogs, !remote_databases.empty() && !session_shows_remote };
}

/// Fetches every non-temporary table in `databases`, minus orphaned mid-refresh leftovers of a
/// materialized view's implicit storage (`.tmp.inner_id.*`/`.tmp.inner.*`), filtered by name.
std::vector<RawTableRow> fetchRawRows(
    IServerConnection & connection, const ConnectionTimeouts & timeouts, const ClientInfo & client_info, const std::vector<String> & databases,
    const Settings & base_settings)
{
    String database_list;
    for (const auto & database : databases)
    {
        if (!database_list.empty())
            database_list += ", ";
        database_list += quoteString(database);
    }

    String query = "SELECT database, name, engine, create_table_query, as_select, uuid, "
        "loading_dependencies_database, loading_dependencies_table, "
        "dependencies_database, dependencies_table, target_database, target_table "
        "FROM system.tables WHERE database IN (" + database_list + ") AND NOT is_temporary "
        "ORDER BY database, name";

    auto visibility = detectExternalTableVisibility(connection, timeouts, client_info, database_list, base_settings);

    std::vector<RawTableRow> rows;
    executeQuery(connection, timeouts, client_info, query, [&](const Block & block)
    {
        if (block.empty())
            return;

        const Block full = unwrapColumns(block);
        const ColumnString & database_column = typeid_cast<const ColumnString &>(*full.getByPosition(0).column);
        const ColumnString & name_column = typeid_cast<const ColumnString &>(*full.getByPosition(1).column);
        const ColumnString & engine_column = typeid_cast<const ColumnString &>(*full.getByPosition(2).column);
        const ColumnString & create_query_column = typeid_cast<const ColumnString &>(*full.getByPosition(3).column);
        const ColumnString & as_select_column = typeid_cast<const ColumnString &>(*full.getByPosition(4).column);
        const ColumnUUID & uuid_column = typeid_cast<const ColumnUUID &>(*full.getByPosition(5).column);
        const auto & loading_deps_database_column = *full.getByPosition(6).column;
        const auto & loading_deps_table_column = *full.getByPosition(7).column;
        const auto & dependents_database_column = *full.getByPosition(8).column;
        const auto & dependents_table_column = *full.getByPosition(9).column;
        const ColumnString & target_database_column = typeid_cast<const ColumnString &>(*full.getByPosition(10).column);
        const ColumnString & target_table_column = typeid_cast<const ColumnString &>(*full.getByPosition(11).column);

        for (size_t i = 0; i < block.rows(); ++i)
        {
            RawTableRow row;
            row.database = database_column[i].safeGet<String>();
            row.name = name_column[i].safeGet<String>();
            row.engine = engine_column[i].safeGet<String>();
            row.create_query = create_query_column[i].safeGet<String>();
            row.as_select = as_select_column[i].safeGet<String>();
            row.uuid = uuid_column[i].safeGet<UUID>();
            row.loading_dependencies = readPairArray(loading_deps_database_column[i], loading_deps_table_column[i]);
            row.dependents = readPairArray(dependents_database_column[i], dependents_table_column[i]);
            row.target_database = target_database_column[i].safeGet<String>();
            row.target_table = target_table_column[i].safeGet<String>();
            rows.push_back(std::move(row));
        }
    }, base_settings, visibility.show_datalake_catalogs, visibility.show_remote_databases);
    return rows;
}

/// True for a materialized view's own auto-generated storage table name (with no explicit `TO`).
bool looksLikeGeneratedInnerTableName(const String & name)
{
    return name.starts_with(".inner_id.") || name.starts_with(".inner.");
}

struct CreateTargets
{
    bool external_materialized_view = false;
    std::vector<StorageID> explicit_tables;
    std::set<ViewTarget::Kind> explicit_kinds;
    std::set<ViewTarget::Kind> mentioned_kinds;
};

/// Parses all target metadata once for a materialized view or TimeSeries table.
CreateTargets parseCreateTargets(const RawTableRow & row)
{
    ASTPtr ast;
    try
    {
        ParserCreateQuery create_parser;
        ast = parseQuery(create_parser, row.create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    }
    catch (const Exception & e)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot parse the stored CREATE for {}.{} to resolve its targets for --dump-schema: {}",
            row.database, row.name, e.message());
    }

    const auto * create = ast->as<ASTCreateQuery>();
    if (!create)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Stored CREATE for {}.{} is not an ASTCreateQuery", row.database, row.name);

    CreateTargets result;
    result.external_materialized_view = create->is_materialized_view_with_external_target();
    if (create->targets)
        for (const auto & target : create->targets->targets)
        {
            result.mentioned_kinds.insert(target.kind);
            if (!target.table_id.table_name.empty())
            {
                result.explicit_tables.push_back(target.table_id);
                result.explicit_kinds.insert(target.kind);
            }
        }
    return result;
}

struct ClusterNames
{
    std::set<String> known;
    std::set<String> local;
};

/// Named collections the dump session can read, by name and then key; a value it may not see reads `[HIDDEN]`.
using NamedCollectionMap = std::map<String, std::map<String, String>>;
/// Returns them, reading the server on first use, because most dumps name no collection.
using NamedCollectionsReader = std::function<const NamedCollectionMap &()>;

/// What a local dictionary source gets from the server: the database its query session starts in, and whether a dictionary
/// that does not say otherwise is loaded on first use instead of at CREATE.
struct ServerDefaults
{
    String database;
    bool dictionaries_lazy_load = true;
};

/// Cluster and server metadata used to classify distributed references as local dependencies.
struct ClusterLocality
{
    std::function<const ClusterNames &()> names;
    /// What `parseRemoteFunctionArguments` compares a spelled-out port against; the secure port is
    /// fetched on first use because asking a server without one raises an error.
    UInt16 tcp_port = 0;
    std::function<UInt16()> tcp_port_secure;
    /// clickhouse-local listens on no port, so it treats any address with an explicit port as remote.
    bool treat_local_port_as_remote = false;
    /// `Clusters::getCluster` expands server macros before looking a cluster up, but a stored definition
    /// keeps the placeholder text, so the same expansion has to happen before the lookups here.
    std::function<const std::map<String, String> &()> macros;
    /// `remote*` resolves an identifier first argument against the named collections before the
    /// clusters, so one can name a local address.
    NamedCollectionsReader named_collections;
    /// Server hostnames and local cluster replica addresses considered local dependencies.
    std::function<const std::set<String> &()> local_hostnames;
    std::function<const ServerDefaults &()> server_defaults;
    /// For mirroring the server's constant folding of `cluster*` name/table arguments.
    ContextPtr context;
};

/// Expands server macros to the same fixed point and depth cap as `Macros::expand`.
String expandClusterMacros(const String & name, const std::map<String, String> & macros)
{
    String current = name;
    for (size_t level = 0; level < 10 && current.contains('{'); ++level)
    {
        String result;
        result.reserve(current.size());
        bool substituted = false;
        for (size_t i = 0; i < current.size();)
        {
            if (current[i] == '{')
            {
                if (size_t close = current.find('}', i + 1); close != String::npos)
                {
                    if (auto it = macros.find(current.substr(i + 1, close - i - 1)); it != macros.end())
                    {
                        result += it->second;
                        i = close + 1;
                        substituted = true;
                        continue;
                    }
                }
            }
            result += current[i++];
        }
        current = std::move(result);
        if (!substituted)
            break;
    }
    return current;
}

/// The name a `remote*` or `cluster*` cluster argument is looked up by: `Clusters::getCluster` expands the server
/// macros of a stored placeholder such as `{default_cluster_macro}` first. The server fails the lookup when a
/// placeholder has no server macro, such as `{database}`, which only an object could fill, so a name that does not
/// expand fully is refused rather than guessed at.
String expandClusterName(const String & name, const ASTFunction & function, const ClusterLocality & clusters)
{
    if (!name.contains('{'))
        return name;
    String expanded = expandClusterMacros(name, clusters.macros());
    if (expanded.contains('{'))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot expand cluster name {} of {} for --dump-schema: the connected server's macros expand it only to {}, "
            "and the server fails a lookup by such a name, so whether its table reference is a local dependency is unknown",
            backQuoteIfNeed(name), function.formatForErrorMessage(), backQuoteIfNeed(expanded));
    return expanded;
}

bool isClusterTableFunctionName(const String & name)
{
    return equalsCaseInsensitive(name, "cluster") || equalsCaseInsensitive(name, "clusterAllReplicas");
}

/// A copy of `context` in which the dump builds a function only to ask it about itself, never to run it. A function that a
/// setting gates refuses to be built without it, which the dump session need not have, while the source had it to create the
/// object that calls the function.
ContextMutablePtr makeFunctionFlagsContext(const ContextPtr & context)
{
    auto result = Context::createCopy(context);
    enableAllExperimentalSettings(result);
    result->setSetting("allow_introspection_functions", true);
    result->setSetting("allow_get_client_http_header", true);
    return result;
}

/// Builds functions in `makeFunctionFlagsContext`, which it makes for the first one.
class FunctionFlagsReader
{
public:
    explicit FunctionFlagsReader(ContextPtr context_) : context(std::move(context_)) {}

    FunctionOverloadResolverPtr tryGet(const String & name)
    {
        if (!flags_context)
            flags_context = makeFunctionFlagsContext(context);
        return FunctionFactory::instance().tryGet(name, flags_context);
    }

private:
    ContextPtr context;
    ContextPtr flags_context;
};

/// Rejects expressions that would fold against the dump session or machine.
/// Function flags cover aliases and nested session/server constants without a name list.
bool dependsOnUnstoredContext(const IAST & node, const ContextPtr & context)
{
    FunctionFlagsReader functions(context);
    bool depends = false;
    forEachNode(node, [&](const IAST & current)
    {
        if (depends)
            return;
        /// Folding runs a scalar subquery, and a function named like a table function, such as `file`, on this machine.
        const auto * function = current.as<ASTFunction>();
        if (current.as<ASTSubquery>() || (function && TableFunctionFactory::instance().isTableFunctionName(function->name)))
        {
            depends = true;
            return;
        }
        if (!function)
            return;
        const auto resolver = functions.tryGet(function->name);
        depends = !resolver || !resolver->isDeterministic() || resolver->isServerConstant();
    });
    return depends;
}

/// The cluster a `cluster*` call names, read the way the server's `tryGetClusterNameFromArgument`
/// does; fails loudly when the name is computed or the connected server does not define the cluster.
String resolveClusterOfFunction(const ASTFunction & function, const ClusterLocality & clusters)
{
    std::optional<String> cluster_name;
    const auto & args = function.arguments->children;
    if (!args.empty())
    {
        cluster_name = tryGetClusterName(*args[0]);
        if (!cluster_name)
            if (const auto * literal = args[0]->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                cluster_name = literal->value.safeGet<String>();
        if (!cluster_name)
        {
            /// The server also accepts a constant expression here (`evaluateConstantExpressionOrIdentifierAsLiteral`),
            /// but only one that folds the same way outside its session: the refusal below reports the rest.
            if (!dependsOnUnstoredContext(*args[0], clusters.context))
            {
                try
                {
                    auto evaluated = evaluateConstantExpressionOrIdentifierAsLiteral(args[0]->clone(), clusters.context);
                    if (const auto * literal = evaluated->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                        cluster_name = literal->value.safeGet<String>();
                }
                catch (Exception &) // NOLINT(bugprone-empty-catch)
                {
                    /// Not a constant: the refusal below reports it.
                }
            }
        }
    }
    if (!cluster_name)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot statically resolve the cluster name of {} for --dump-schema: "
            "whether its table reference is a local dependency depends on the cluster's local replicas",
            function.formatForErrorMessage());
    cluster_name = expandClusterName(*cluster_name, function, clusters);
    if (!clusters.names().known.contains(*cluster_name))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot resolve cluster {} of {} on the connected server for --dump-schema: "
            "whether its table reference is a local dependency depends on the cluster's local replicas",
            backQuoteIfNeed(*cluster_name), function.formatForErrorMessage());
    return *cluster_name;
}

bool isRemoteFunctionName(const String & name)
{
    return equalsCaseInsensitive(name, "remote") || equalsCaseInsensitive(name, "remoteSecure");
}

/// The positional arguments of a `remote*` or `cluster*` call. The stored call keeps a `SETTINGS` clause as an argument,
/// which `parseRemoteFunctionArguments` takes out before it reads the others by position.
ASTs remotePositionalArguments(const ASTFunction & function)
{
    ASTs arguments;
    if (function.arguments)
        for (const auto & argument : function.arguments->children)
            if (!argument->as<ASTSetQuery>())
                arguments.push_back(argument);
    return arguments;
}

/// Whether a distributed read reaches this server. `Unknown` is an address the server's metadata does not show
/// to be its own: it is read as remote, and a target in the dump only warns. Ordered so `std::max` combines replicas.
enum class Locality
{
    Remote,
    Unknown,
    Local,
};

/// Whether one replica of a `remote*` pattern is the server itself, on its port. Only passive metadata counts:
/// a loopback address, a name the server reports as its own, or a local cluster replica address. No host is contacted.
Locality remoteAddressLocality(const String & address, bool secure, const ClusterLocality & clusters)
{
    bool has_explicit_port = address.starts_with('[') ? address.contains("]:") : address.contains(':');
    if (has_explicit_port && clusters.treat_local_port_as_remote)
        return Locality::Remote;
    String host = address;
    if (has_explicit_port)
    {
        auto [parsed_host, port] = parseAddress(address, 0);
        if (port != (secure ? clusters.tcp_port_secure() : clusters.tcp_port))
            return Locality::Remote;
        host = parsed_host;
    }
    if (host.starts_with('[') && host.ends_with(']'))
        host = host.substr(1, host.size() - 2);
    if (equalsCaseInsensitive(host, "localhost"))
        return Locality::Local;
    /// `isLocalAddress` decides a loopback address by its value alone, so the client answers it the way the server does.
    if (Poco::Net::IPAddress ip; Poco::Net::IPAddress::tryParse(host, ip) && ip.isLoopback() && isLocalAddress(ip))
        return Locality::Local;
    if (clusters.local_hostnames)
    {
        for (const auto & local_host : clusters.local_hostnames())
            if (equalsCaseInsensitive(host, local_host))
                return Locality::Local;
    }
    return Locality::Unknown;
}

/// The most local replica of a `remote*` address pattern.
Locality remoteDescriptionLocality(const String & pattern, bool secure, const ClusterLocality & clusters)
{
    size_t max_addresses = clusters.context->getSettingsRef()[Setting::table_function_remote_max_addresses];
    Locality result = Locality::Remote;
    for (const auto & shard : parseRemoteDescription(pattern, 0, pattern.size(), ',', max_addresses))
        for (const auto & replica : parseRemoteDescription(shard, 0, shard.size(), '|', max_addresses))
            result = std::max(result, remoteAddressLocality(replica, secure, clusters));
    return result;
}

/// What a `remote*` named-collection call names, once the call's overrides are applied.
struct RemoteCollectionTarget
{
    String addresses;
    String database;
    String table;
    /// `remote(nc, database = mysql(...))`: the target is a table function, so there is no table edge.
    bool target_is_table_function = false;
};

/// The collection a `remote*` identifier first argument names: `parseRemoteFunctionArguments` tries
/// named collections, by the name as written, before configured clusters, by the name with macros expanded.
/// Returns null when the name is a cluster and the call cannot be in the collection form, and refuses
/// otherwise - a collection the dump session cannot see would otherwise pass for a remote address and
/// lose the dependency edge.
const std::map<String, String> * tryGetRemoteNamedCollection(
    const ASTFunction & function, const String & name, const ClusterLocality & clusters)
{
    const auto & collections = clusters.named_collections();
    if (auto it = collections.find(name); it != collections.end())
        return &it->second;
    /// A named collection takes only `key = value` or table-function arguments after its name, so any other one proves a cluster.
    /// A trailing `SETTINGS` is not an argument: `parseRemoteFunctionArguments` strips it first.
    const auto & arguments = function.arguments->children;
    const bool may_be_collection = std::all_of(
        std::next(arguments.begin()),
        arguments.end(),
        [](const ASTPtr & argument) { return argument->as<ASTFunction>() != nullptr || argument->as<ASTSetQuery>() != nullptr; });
    const bool is_cluster = clusters.names().known.contains(expandClusterName(name, function, clusters));
    if (is_cluster && !may_be_collection)
        return nullptr;
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "Cannot resolve {} of {} on the connected server for --dump-schema: {}, and a named collection may point at a local address",
        backQuoteIfNeed(name), function.formatForErrorMessage(),
        is_cluster ? "a named collection of that name, which this session cannot read, would be read before the cluster"
                   : "it names neither a cluster nor a named collection this session can read");
}

/// Reads a named-collection override value as text, the way `getKeyValueFromAST` does.
std::optional<String> tryReadNamedCollectionValue(const ASTPtr & arg, const ClusterLocality & clusters)
{
    ASTPtr evaluated = arg;
    if (!arg->as<ASTLiteral>())
    {
        if (dependsOnUnstoredContext(*arg, clusters.context))
            return std::nullopt;
        try
        {
            evaluated = evaluateConstantExpressionOrIdentifierAsLiteral(arg->clone(), clusters.context);
        }
        catch (Exception &) // NOLINT(bugprone-empty-catch)
        {
            /// Not a constant: the caller refuses the dump.
            return std::nullopt;
        }
    }
    const auto * literal = evaluated->as<ASTLiteral>();
    if (!literal)
        return std::nullopt;
    if (literal->value.getType() == Field::Types::String)
        return literal->value.safeGet<String>();
    if (literal->value.getType() == Field::Types::UInt64)
        return toString(literal->value.safeGet<UInt64>());
    return std::nullopt;
}

/// Mirrors the named-collection branch of `parseRemoteFunctionArguments`: the collection's own keys
/// with the call's `key = value` overrides applied on top. `getKeyValueFromAST` also reads a key such as `'table'`,
/// but in a table expression the analyzer folds such an argument into a constant first, so it overrides nothing
/// there; `constant_keys` says that the call is not in a table expression, but a table engine or the like.
RemoteCollectionTarget resolveRemoteNamedCollection(
    const ASTFunction & function, const String & name, const std::map<String, String> & collection,
    const ClusterLocality & clusters, bool constant_keys)
{
    auto refuse = [&](std::string_view reason)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot statically resolve named collection {} of {} for --dump-schema: {}, so whether its table "
            "reference is a local dependency is unknown",
            backQuoteIfNeed(name), function.formatForErrorMessage(), reason);
    };

    std::map<String, String> values = collection;
    RemoteCollectionTarget target;
    const auto & args = function.arguments->children;
    for (size_t i = 1; i < args.size(); ++i)
    {
        const auto * equals = args[i]->as<ASTFunction>();
        if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
            continue;
        String key;
        if (!tryGetIdentifierNameInto(equals->arguments->children[0], key))
        {
            if (!constant_keys)
                continue;
            if (auto key_text = tryReadNamedCollectionValue(equals->arguments->children[0], clusters))
                key = std::move(*key_text);
            else
                refuse("an override key is not a constant the dump can read");
        }
        /// Credentials and the sharding key name no table and reach no address.
        if (key == "user" || key == "username" || key == "password" || key == "sharding_key")
            continue;
        const ASTPtr & value = equals->arguments->children[1];
        if (const auto * value_function = value->as<ASTFunction>();
            value_function && TableFunctionFactory::instance().isTableFunctionName(value_function->name))
        {
            target.target_is_table_function = true;
            continue;
        }
        auto text = tryReadNamedCollectionValue(value, clusters);
        if (!text)
            refuse("override " + backQuoteIfNeed(key) + " is not a constant the dump can read");
        else
            values[key] = *text;
    }

    /// Without SHOW NAMED COLLECTIONS SECRETS every value reads back as [HIDDEN].
    for (const auto & key : {"addresses_expr", "host", "hostname", "port", "db", "database", "table"})
        if (auto it = values.find(key); it != values.end() && it->second == "[HIDDEN]")
            refuse("its values are masked for this session");

    auto get = [&](const String & key) -> String
    {
        auto it = values.find(key);
        return it == values.end() ? String{} : it->second;
    };

    target.addresses = get("addresses_expr");
    if (target.addresses.empty())
    {
        String host = values.contains("host") ? get("host") : get("hostname");
        if (host.empty())
            refuse("it carries no address");
        String port = get("port");
        target.addresses = port.empty() ? host : host + ':' + port;
    }
    /// `db` wins over `database`, and neither present means the server's own default.
    if (values.contains("db"))
        target.database = get("db");
    else if (values.contains("database"))
        target.database = get("database");
    else
        target.database = "default";
    target.table = get("table");
    return target;
}

/// Whether a `remote*` call has a replica the server reads without a connection, the way
/// `parseRemoteFunctionArguments` builds its ad-hoc cluster from the first argument.
Locality remoteFunctionLocality(const ASTFunction & function, const ClusterLocality & clusters, bool constant_keys)
{
    const ASTPtr first = remotePositionalArguments(function).at(0);
    bool secure = equalsCaseInsensitive(function.name, "remoteSecure");
    String name;
    if (tryGetIdentifierNameInto(first, name))
    {
        if (const auto * collection = tryGetRemoteNamedCollection(function, name, clusters))
        {
            auto target = resolveRemoteNamedCollection(function, name, *collection, clusters, constant_keys);
            return remoteDescriptionLocality(target.addresses, secure, clusters);
        }
        return clusters.names().local.contains(expandClusterName(name, function, clusters)) ? Locality::Local : Locality::Remote;
    }
    const auto * literal = first->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String)
        return Locality::Remote;
    return remoteDescriptionLocality(literal->value.safeGet<String>(), secure, clusters);
}

/// Whether a `cluster*`/`remote*` call reads its table argument on this instance.
Locality distributedFunctionLocality(const ASTFunction & function, const ClusterLocality & clusters, bool constant_keys)
{
    const size_t positional_arguments = remotePositionalArguments(function).size();
    if (positional_arguments == 0)
        return Locality::Remote;
    if (isClusterTableFunctionName(function.name))
        return positional_arguments >= 2 && clusters.names().local.contains(resolveClusterOfFunction(function, clusters))
            ? Locality::Local
            : Locality::Remote;
    /// A `remote*` call needs no second argument: a named collection can carry the table itself.
    return remoteFunctionLocality(function, clusters, constant_keys);
}

/// Returns the argument subtree that cannot contain local dependencies for non-local `remote`/`cluster`.
const IAST * remoteFunctionArgumentsToSkip(const IAST & node, const ClusterLocality & clusters, bool constant_keys)
{
    const auto * function = node.as<ASTFunction>();
    if (!function || !function->arguments)
        return nullptr;
    if (isRemoteFunctionName(function->name) || isClusterTableFunctionName(function->name))
    {
        /// Nothing a non-local call names is read on this instance, so the whole argument list goes:
        /// callers compare against direct children, and an argument node is not one.
        if (remotePositionalArguments(*function).size() >= 2
            && distributedFunctionLocality(*function, clusters, constant_keys) != Locality::Local)
            return function->arguments.get();
    }
    return nullptr;
}

/// A call of the `eval` table function, which the analyzer reads as the query its argument folds to, written in its place.
/// The table function factory matches the name exactly, and the parser stores `eval` in a table expression in lowercase.
const ASTFunction * asEvalCall(const IAST & node)
{
    const auto * function = node.as<ASTFunction>();
    return function && function->name == "eval" ? function : nullptr;
}

/// Parses a SELECT the way `executeQuery` does: settings such as `filter` become query text, so their reads are found too.
/// `outer_settings` are the ones the query runs under; its own `SETTINGS` clause overrides them.
ASTPtr parseSelectWithConstructionSettings(const String & text, const SettingsChanges & outer_settings = {})
{
    ParserSelectWithUnionQuery parser;
    ASTPtr query = parseQuery(parser, text, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    if (!outer_settings.empty())
    {
        auto settings = make_intrusive<ASTSetQuery>();
        settings->is_standalone = false;
        settings->changes = outer_settings;
        query->as<ASTSelectWithUnionQuery &>().settings_ast = settings;
    }
    wrapPerArmConstructionSettings(query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    wrapNestedConstructionSettings(query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    return query;
}

/// The query an `eval` call generates, parsed like `TableFunctionEval::parseArguments` does, when its argument is a string
/// literal or a constant expression that folds the same outside the server: it runs no subquery and reads neither the session
/// nor the server. Null otherwise, or when the text is not a SELECT, which the server cannot analyze either.
ASTPtr tryParseEvalQuery(const ASTFunction & eval, const ContextPtr & context)
{
    if (!eval.arguments || eval.arguments->children.size() != 1)
        return nullptr;
    ASTPtr text = eval.arguments->children[0];
    if (!text->as<ASTLiteral>())
    {
        /// Unlike in `dependsOnUnstoredContext`, a function named like a table function, such as `file`, is folded as a scalar
        /// one here. The bare `eval(SELECT ...)` form is stored as a scalar subquery.
        bool folds_outside_server = true;
        FunctionFlagsReader functions(context);
        forEachNode(*text, [&](const IAST & node)
        {
            if (node.as<ASTSubquery>())
                folds_outside_server = false;
            else if (const auto * function = node.as<ASTFunction>())
            {
                const auto resolver = functions.tryGet(function->name);
                if (!resolver || !resolver->isDeterministic() || resolver->isServerConstant())
                    folds_outside_server = false;
            }
        });
        if (!folds_outside_server)
            return nullptr;
        try
        {
            text = evaluateConstantExpressionAsLiteral(text->clone(), context);
        }
        catch (const Exception &)
        {
            return nullptr;
        }
    }
    const auto * literal = text->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String)
        return nullptr;
    try
    {
        return parseSelectWithConstructionSettings(literal->value.safeGet<String>());
    }
    catch (const Exception &)
    {
        return nullptr;
    }
}

/// The query an `eval` call generates, and the table names in it that read a `WITH` subquery instead of a table.
struct EvalQuery
{
    ASTPtr ast;
    std::set<const IAST *> cte_reads;
};

/// The `WITH` subqueries a SELECT declares, and the one whose body is being visited, which does not see itself.
struct WithScope
{
    std::set<String> names;
    String hidden;
};

/// Collects the table names under `node` that the analyzer resolves to a `WITH` subquery: the table of a table expression, and
/// a bare name after `IN`. A `WITH` subquery is visible in the SELECT that declares it, but not in its own body unless the
/// `WITH` is `RECURSIVE`, and, under `enable_global_with_statement`, in the subqueries below that SELECT. The query `eval`
/// generates does not go through `ApplyWithGlobalVisitor`, so the `WITH` of the first SELECT of a UNION is not visible in
/// the others. A table function, such as `view`, analyzes its arguments on its own, outside the scopes around it.
void collectWithSubqueryReads(const IAST & node, std::vector<WithScope> & scopes, bool global_with, std::set<const IAST *> & reads)
{
    const auto visible = [&](const String & name)
    {
        for (auto scope = scopes.rbegin(); scope != scopes.rend(); ++scope)
        {
            if (scope->names.contains(name) && scope->hidden != name)
                return true;
            if (!global_with)
                return false;
        }
        return false;
    };

    const auto * select = node.as<ASTSelectQuery>();
    if (select)
    {
        WithScope scope;
        if (const ASTPtr with = select->with())
            for (const auto & element : with->children)
                if (const auto * with_element = element->as<ASTWithElement>())
                    scope.names.insert(with_element->name);
        scopes.push_back(std::move(scope));
    }
    else if (const auto * table_expression = node.as<ASTTableExpression>())
    {
        const auto * table = table_expression->database_and_table_name
            ? table_expression->database_and_table_name->as<ASTTableIdentifier>() : nullptr;
        if (table && table->getDatabaseName().empty() && visible(table->shortName()))
            reads.insert(table);
    }
    else if (const auto * function = node.as<ASTFunction>(); function && functionIsInOrGlobalInOperator(function->name)
        && function->arguments && function->arguments->children.size() == 2)
    {
        const auto * identifier = function->arguments->children[1]->as<ASTIdentifier>();
        if (identifier && !identifier->compound() && visible(identifier->name()))
            reads.insert(identifier);
    }

    const auto * table_expression = node.as<ASTTableExpression>();
    for (const auto & child : node.children)
    {
        if (table_expression && child == table_expression->table_function)
        {
            std::vector<WithScope> own_scopes;
            collectWithSubqueryReads(*child, own_scopes, global_with, reads);
        }
        else if (select && child == select->with())
        {
            for (const auto & element : child->children)
            {
                const auto * with_element = element->as<ASTWithElement>();
                scopes.back().hidden = with_element && !select->recursive_with ? with_element->name : "";
                collectWithSubqueryReads(*element, scopes, global_with, reads);
            }
            scopes.back().hidden.clear();
        }
        else
            collectWithSubqueryReads(*child, scopes, global_with, reads);
    }

    if (select)
        scopes.pop_back();
}

/// The query an `eval` call in `owner` generates. The analyzer reads it when `owner` is created or read, so the tables it reads
/// must be created first, and a query the dump cannot resolve refuses the dump instead of leaving them unordered. Its `WITH`
/// subqueries are scoped as under the dump session's `enable_global_with_statement`.
EvalQuery parseEvalQueryOrRefuse(const ASTFunction & eval, const ContextPtr & context, const std::pair<String, String> & owner)
{
    EvalQuery query{.ast = tryParseEvalQuery(eval, context), .cte_reads = {}};
    if (!query.ast)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot statically resolve the query that {} generates in {}.{} for --dump-schema: only a string literal or a constant "
            "expression that runs no subquery and reads neither the session nor the server, holding one SELECT, is supported, "
            "so the tables that query reads cannot be ordered before it",
            eval.formatForErrorMessage(), backQuoteIfNeed(owner.first), backQuoteIfNeed(owner.second));
    std::vector<WithScope> scopes;
    collectWithSubqueryReads(
        *query.ast, scopes, context->getSettingsRef()[Setting::enable_global_with_statement], query.cte_reads);
    return query;
}

/// The queries the `eval` calls of `ast` outside `skip` generate, where the dump can resolve them. Where replay analyzes one it
/// cannot resolve, `visitLocalAST` has refused the dump.
std::vector<ASTPtr> evalQueries(const IAST & ast, const IAST * skip, const ContextPtr & context)
{
    std::vector<ASTPtr> queries;
    forEachNode(ast, [&](const IAST & node)
    {
        if (const auto * eval = asEvalCall(node))
            if (ASTPtr query = tryParseEvalQuery(*eval, context))
                queries.push_back(std::move(query));
    }, skip);
    return queries;
}

/// Visits `node` and its subtree, except what a call that reads nothing locally names, and after an `eval` call the query it
/// generates, as if written in its place. The visitor also gets whether the node is in a table expression, whose table functions
/// the analyzer resolves, and the generated query the node is in, whose table names the server did not qualify. `owner` is the
/// object whose stored query `node` is in.
template <typename Visitor>
void visitLocalAST(
    const IAST * node,
    const ClusterLocality & clusters,
    const std::pair<String, String> & owner,
    Visitor && visitor,
    bool in_table_expression = false,
    const EvalQuery * eval_query = nullptr)
{
    if (!node)
        return;
    in_table_expression |= node->as<ASTTableExpression>() != nullptr;
    visitor(*node, in_table_expression, eval_query);
    const IAST * skip = remoteFunctionArgumentsToSkip(*node, clusters, /* constant_keys= */ !in_table_expression);
    for (const auto & child : node->children)
        if (child.get() != skip)
            visitLocalAST(child.get(), clusters, owner, visitor, in_table_expression, eval_query);
    /// A TTL's GROUP BY keys and SET assignments are not in its `children`.
    if (const auto * ttl = node->as<ASTTTLElement>())
        for (const auto * parts : {&ttl->group_by_key, &ttl->group_by_assignments})
            for (const auto & part : *parts)
                visitLocalAST(part.get(), clusters, owner, visitor, in_table_expression, eval_query);
    if (const auto * eval = asEvalCall(*node))
    {
        const EvalQuery generated = parseEvalQueryOrRefuse(*eval, clusters.context, owner);
        visitLocalAST(generated.ast.get(), clusters, owner, visitor, /* in_table_expression= */ false, &generated);
    }
}

/// Reads a table identifier or `db.name` string; an empty database is resolved by the caller.
std::optional<std::pair<String, String>> tryGetQualifiedNameFromFunctionArgument(const ASTFunction & function, size_t arg_idx)
{
    if (!function.arguments || arg_idx >= function.arguments->children.size())
        return std::nullopt;

    const ASTPtr & arg = function.arguments->children[arg_idx];

    if (const auto * identifier = arg->as<ASTIdentifier>())
    {
        auto table_id = identifier->createTable();
        if (!table_id)
            return std::nullopt;
        /// An empty database means "unqualified": the consumer resolves it against the owning
        /// object's database, and refuses only when that cannot satisfy it within the dump set.
        return std::pair(table_id->getDatabaseName(), table_id->shortName());
    }

    if (const auto * literal = arg->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
    {
        auto qualified = QualifiedTableName::tryParseFromString(literal->value.safeGet<String>());
        if (!qualified)
            return std::nullopt;
        return std::pair(qualified->database, qualified->table);
    }

    return std::nullopt;
}

/// Folds a `merge`/`loop` name argument like their parsers do, except one that reads the session or the server,
/// which the dump does not share.
std::optional<String> tryFoldNameArgument(const ASTPtr & arg, const ContextPtr & context)
{
    if (const auto * identifier = arg->as<ASTIdentifier>())
        return identifier->name();
    if (dependsOnUnstoredContext(*arg, context))
        return std::nullopt;
    try
    {
        auto evaluated = evaluateConstantExpressionAsLiteral(arg->clone(), context);
        if (const auto * literal = evaluated->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
            return literal->value.safeGet<String>();
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch)
    {
        /// Not a constant name: the caller refuses it or treats it as unknown.
    }
    return std::nullopt;
}

/// Reads a `merge` argument like `tryFoldNameArgument`, or unwraps a `REGEXP('...')` wrapper (the
/// syntax `TableFunctionMerge` accepts for a database-name regexp) into its own literal.
std::optional<String> tryFoldMergeArgument(const ASTPtr & arg, bool & is_regexp, const ContextPtr & context)
{
    is_regexp = false;
    if (const auto * function = arg->as<ASTFunction>(); function && equalsCaseInsensitive(function->name, "REGEXP") && function->arguments
        && function->arguments->children.size() == 1)
    {
        if (const auto * inner = function->arguments->children[0]->as<ASTLiteral>(); inner && inner->value.getType() == Field::Types::String)
        {
            is_regexp = true;
            return inner->value.safeGet<String>();
        }
    }
    return tryFoldNameArgument(arg, context);
}

/// What a reference can bind to: `dictGet`/`dictionary()` name a dictionary and `joinGet` a Join
/// table, so a same-named object of any other engine is not a candidate binding for them.
enum class ReferenceKind
{
    Any,
    Dictionary,
    Join,
};

struct TableReference
{
    String database;
    String table;
    ReferenceKind kind = ReferenceKind::Any;
    /// Set when read through a `remote*` address not shown to be this server: no edge, only a warning.
    String remote_via = {};
};

/// Whether an object with this `system.tables.engine` can be what such a reference resolved to.
bool engineCanBind(ReferenceKind kind, const String & engine)
{
    switch (kind)
    {
        case ReferenceKind::Dictionary:
            return engine == "Dictionary";
        case ReferenceKind::Join:
            return engine == "Join";
        case ReferenceKind::Any:
            return true;
    }
}

/// Parses a query that a dictionary's `CLICKHOUSE` source runs: under the dictionary's settings, of which these are query text.
ASTPtr parseDictionarySourceQuery(const ASTDictionary & dictionary, const String & text)
{
    SettingsChanges construction_settings;
    if (dictionary.dict_settings)
        for (const auto & change : dictionary.dict_settings->changes)
            if ((change.name == "select" || change.name == "filter" || change.name == "order" || change.name == "sort")
                && change.value.getType() == Field::Types::String)
                construction_settings.push_back(change);
    return parseSelectWithConstructionSettings(text, construction_settings);
}

/// The query a dictionary's `CLICKHOUSE` source runs, read the way the source reads it, and the address it runs on.
struct DictionarySourceQuery
{
    /// For `parseDictionarySourceQuery`.
    String query;
    String host = "localhost";
    std::optional<UInt64> port;
    UInt64 secure = 0;
    /// A port or a flag that cannot be read, which does not show the source to be this server.
    bool unreadable_address = false;
    /// The named collection the source reads its keys from, when this session cannot read them; `query` is then empty.
    String unreadable_collection;
};

/// Empty for any other source or one without a query. The table form reads a table named without a database from
/// `dictionary_database`.
std::optional<DictionarySourceQuery> readDictionarySourceQuery(
    const ASTDictionary & dictionary, const ASTExpressionList * attributes, const String & dictionary_database,
    const ClusterLocality & clusters)
{
    const auto * source = dictionary.source;
    if (!source || !source->elements || !equalsCaseInsensitive(source->name, "clickhouse"))
        return {};
    DictionarySourceQuery res;
    String query;
    String database;
    String table;
    String where;
    std::set<String> seen;
    std::map<String, Field> values;
    String collection;
    for (const auto & element : source->elements->children)
    {
        const auto * pair = element->as<ASTPair>();
        /// The source reads the first of the pairs with the same key.
        if (!pair || !seen.insert(Poco::toLower(pair->first)).second || !pair->second)
            continue;
        const auto * literal = pair->second->as<ASTLiteral>();
        if (equalsCaseInsensitive(pair->first, "name"))
        {
            if (literal && literal->value.getType() == Field::Types::String)
                collection = literal->value.safeGet<String>();
            else
                tryGetIdentifierNameInto(pair->second, collection);
        }
        else if (literal)
            values.emplace(Poco::toLower(pair->first), literal->value);
    }
    /// With `NAME` the source reads the collection's keys under the pairs written here, and `hostname` and `database` too.
    if (!collection.empty())
    {
        const auto & collections = clusters.named_collections();
        const auto it = collections.find(collection);
        if (it == collections.end())
        {
            res.unreadable_collection = collection;
            return res;
        }
        for (const auto & [key, value] : it->second)
            if (!seen.contains(key))
                values.emplace(key, value);
        for (const auto & [key, alias] : {std::pair{"host", "hostname"}, std::pair{"db", "database"}})
            if (!values.contains(key) && values.contains(alias))
                values.emplace(key, values.at(alias));
        for (const char * key : {"host", "port", "secure", "db", "table", "query", "where"})
            if (const auto value = values.find(key); value != values.end() && value->second.getType() == Field::Types::String
                && value->second.safeGet<String>() == "[HIDDEN]")
            {
                res.unreadable_collection = collection;
                return res;
            }
    }
    for (const auto & [key, value] : values)
    {
        if (key == "port" || key == "secure")
        {
            const bool is_port = key == "port";
            /// The source reads both from text, so a quoted number or a quoted flag counts as well.
            std::optional<UInt64> number;
            bool flag = false;
            unsigned parsed = 0;
            const bool is_text = value.getType() == Field::Types::String;
            if (value.getType() == Field::Types::UInt64)
                number = value.safeGet<UInt64>();
            else if (value.getType() == Field::Types::Bool)
                number = value.safeGet<bool>();
            else if (is_text && is_port && Poco::NumberParser::tryParseUnsigned(value.safeGet<String>(), parsed))
                number = parsed;
            else if (is_text && !is_port && Poco::NumberParser::tryParseBool(value.safeGet<String>(), flag))
                number = flag;
            if (!number)
                res.unreadable_address = true;
            else if (is_port)
                res.port = *number;
            else
                res.secure = *number;
            continue;
        }
        if (value.getType() != Field::Types::String)
            continue;
        const String & text = value.safeGet<String>();
        if (key == "host")
            res.host = text;
        else if (key == "query")
            query = text;
        else if (key == "db")
            database = text;
        else if (key == "table")
            table = text;
        else if (key == "where")
            where = text;
    }
    /// The table form selects the attribute expressions from the table with its WHERE, and all of them can read other tables.
    /// A string expression is selected as the SQL it holds.
    if (query.empty() && !table.empty())
    {
        String expressions;
        if (attributes)
            for (const auto & child : attributes->children)
                if (const auto * attribute = child->as<ASTDictionaryAttributeDeclaration>(); attribute && attribute->expression)
                    expressions += (expressions.empty() ? "(" : ", (") + getAttributeExpression(attribute) + ")";
        query = "SELECT " + (expressions.empty() ? "1" : expressions) + " FROM "
            + backQuoteIfNeed(database.empty() ? dictionary_database : database) + "." + backQuoteIfNeed(table)
            + (where.empty() ? "" : " WHERE " + where);
    }
    if (query.empty())
        return {};
    /// The source replaces `{condition}` before it runs the query, so the query parses only without it.
    res.query = removeWhereConditionPlaceholder(query);
    return res;
}

/// Whether CREATE loads the dictionary, as `StorageDictionary` decides it.
bool dictionaryLoadsAtCreate(const ASTDictionary & dictionary, const ClusterLocality & clusters)
{
    if (dictionary.dict_settings)
        if (const Field * value = dictionary.dict_settings->changes.tryGet("dictionary_lazy_load"))
            if (const auto lazy = SettingFieldBoolAuto(*value).valueOrNullopt())
                return !*lazy;
    return !clusters.server_defaults().dictionaries_lazy_load;
}

/// The query of a dictionary's local `CLICKHOUSE` source, which an eager dictionary runs at CREATE; null for any other source.
/// `unproven_host` is set when the metadata does not show the host to be this server: the query is then only checked for a warning.
/// `owner` is the dictionary.
ASTPtr localDictionarySourceQuery(
    const ASTDictionary & dictionary, const ASTExpressionList * attributes, const ClusterLocality & clusters,
    const std::pair<String, String> & owner, String & unproven_host)
{
    const auto source = readDictionarySourceQuery(dictionary, attributes, owner.first, clusters);
    if (source && !source->unreadable_collection.empty())
    {
        if (!dictionaryLoadsAtCreate(dictionary, clusters))
            return nullptr;
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot order {}.{} for --dump-schema: it is loaded at CREATE, and its CLICKHOUSE source reads named collection {}, "
            "whose values this session cannot read, so the tables that source reads cannot be ordered before it",
            backQuoteIfNeed(owner.first), backQuoteIfNeed(owner.second), backQuoteIfNeed(source->unreadable_collection));
    }
    /// A port or a flag that cannot be read is not shown to be this server's.
    if (!source || source->unreadable_address)
        return nullptr;
    /// Like the source itself, it is local when the host is this server and the port, if any, is the server's own.
    if (source->port && *source->port != (source->secure ? clusters.tcp_port_secure() : clusters.tcp_port))
        return nullptr;
    const String & host = source->host;
    if (remoteAddressLocality(host.contains(':') ? "[" + host + "]" : host, source->secure != 0, clusters) != Locality::Local)
        unproven_host = host;
    try
    {
        return parseDictionarySourceQuery(dictionary, source->query);
    }
    catch (const Exception &)
    {
        return nullptr;
    }
}

/// Tables (name -> engine) of the databases left out of the dump, and the external ones among them, whose tables are not listed.
struct OmittedTables
{
    std::map<String, std::map<String, String>> by_database;
    std::set<String> unlisted;
};
using OmittedTablesGetter = std::function<const OmittedTables &()>;

/// Collects local `merge` and `loop` references, resolving empty `merge` databases to the owner.
void collectMergeAndLoopReferences(
    const IAST & node,
    const std::map<String, std::set<String>> & table_names_by_db,
    const std::set<String> & undumped_databases,
    const OmittedTablesGetter & omitted_tables,
    const String & owning_database,
    const ContextPtr & context,
    std::vector<TableReference> & out,
    std::vector<String> & unchecked)
{
    if (const auto * function = node.as<ASTFunction>(); function && function->arguments)
    {
        const auto & args = function->arguments->children;
        if (equalsCaseInsensitive(function->name, "merge") && (args.size() == 1 || args.size() == 2))
        {
            /// Older servers store `merge('re')` as written; it reads the current database, like `merge('', 're')`.
            bool database_is_regexp = false;
            std::optional<String> database_pattern
                = args.size() == 1 ? std::optional<String>(String{}) : tryFoldMergeArgument(args[0], database_is_regexp, context);
            bool table_is_regexp = false;
            std::optional<String> table_pattern = tryFoldMergeArgument(args.back(), table_is_regexp, context);

            if (database_pattern && table_pattern)
            {
                /// Listed here, outside the try below, so a failed listing is not taken for a malformed regexp.
                const bool database_less = !database_is_regexp && database_pattern->empty();
                const OmittedTables * omitted = database_less ? &omitted_tables() : nullptr;
                String merge_ambiguous_dbs;
                bool merge_owning_matches = true;
                try
                {
                    std::vector<String> matched_databases;
                    if (database_is_regexp)
                    {
                        OptimizedRegularExpression database_regexp(*database_pattern);
                        for (const auto & [db, tables] : table_names_by_db)
                            if (database_regexp.match(db))
                                matched_databases.push_back(db);
                        /// Include omitted databases so their matches are reported as external dependencies.
                        for (const auto & db : undumped_databases)
                            if (database_regexp.match(db))
                                matched_databases.push_back(db);
                    }
                    else
                    {
                        /// An empty database resolves to the owner because replay emits `USE` before `CREATE`.
                        if (database_pattern->empty())
                            matched_databases.push_back(owning_database);
                        else
                            matched_databases.push_back(*database_pattern);
                    }

                    OptimizedRegularExpression table_regexp(*table_pattern);
                    /// Refuse empty-database references that the owning database cannot resolve uniquely.
                    if (database_less)
                    {
                        for (const auto & [db, tables] : table_names_by_db)
                        {
                            if (db == owning_database)
                                continue;
                            for (const auto & table : tables)
                                if (table_regexp.match(table))
                                {
                                    if (!merge_ambiguous_dbs.empty())
                                        merge_ambiguous_dbs += ", ";
                                    merge_ambiguous_dbs += backQuoteIfNeed(db);
                                    break;
                                }
                        }
                        merge_owning_matches = false;
                        if (auto own = table_names_by_db.find(owning_database); own != table_names_by_db.end())
                            for (const auto & table : own->second)
                                if (table_regexp.match(table))
                                {
                                    merge_owning_matches = true;
                                    break;
                                }
                        /// Also check undumped databases: if the owning database matches but an
                        /// omitted database also has matching tables, the create-time session could
                        /// have been the omitted one, and replaying under USE <own db> would rebind.
                        if (merge_owning_matches)
                            for (const auto & [db, tables] : omitted->by_database)
                                if (db != owning_database)
                                    for (const auto & table_and_engine : tables)
                                        if (table_regexp.match(table_and_engine.first))
                                        {
                                            if (!merge_ambiguous_dbs.empty())
                                                merge_ambiguous_dbs += ", ";
                                            merge_ambiguous_dbs += backQuoteIfNeed(db) + " (omitted)";
                                            break;
                                        }
                        if (merge_owning_matches && !omitted->unlisted.empty())
                            unchecked.push_back("merge('', " + quoteString(*table_pattern) + ")");
                    }
                    for (const auto & db : matched_databases)
                    {
                        auto it = table_names_by_db.find(db);
                        if (it == table_names_by_db.end())
                        {
                            /// Preserve external matches so the caller can warn about them.
                            out.push_back({db, *table_pattern});
                            continue;
                        }
                        for (const auto & table : it->second)
                            if (table_regexp.match(table))
                                out.push_back({db, table});
                    }
                }
                catch (const Exception &) // Ok: malformed regexp leaves this reference unresolved, not the whole dump // NOLINT(bugprone-empty-catch)
                {
                }
                /// Thrown outside the catch above, which exists only for malformed regexps.
                if (!merge_ambiguous_dbs.empty())
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot statically resolve the database-less merge('', {}) reference in database {} for --dump-schema: "
                        "tables matching it exist in more than one database ({} besides {}), and the session database "
                        "it was created under is not stored with the object",
                        quoteString(*table_pattern), backQuoteIfNeed(owning_database),
                        merge_ambiguous_dbs, backQuoteIfNeed(owning_database));
                if (!merge_owning_matches)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot statically resolve the database-less merge('', {}) reference in database {} for --dump-schema: "
                        "no table there matches it, so it was created under a session database outside this dump set, "
                        "which is not stored with the object",
                        quoteString(*table_pattern), backQuoteIfNeed(owning_database));
            }
            else
            {
                /// Treating an argument this walker cannot fold as dependency-free risks an unreplayable ordering.
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot statically resolve the database/table arguments of {} for --dump-schema: "
                    "only constant expressions that read neither the session nor the server are supported",
                    function->formatForErrorMessage());
            }
        }
        else if (equalsCaseInsensitive(function->name, "loop") && args.size() == 1)
        {
            if (args[0]->as<ASTFunction>())
            {
                /// loop(other_table_function(...)): an inner table function (e.g. loop(numbers(10))), not a table reference.
                /// Its child expressions will be visited by the recursive traversal below.
            }
            else if (auto candidate = tryGetQualifiedNameFromFunctionArgument(*function, 0))
                out.push_back({candidate->first, candidate->second});
            else
            {
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot statically resolve the table argument of {} for --dump-schema: "
                    "only table identifiers, string literals, and inner table functions are supported",
                    function->formatForErrorMessage());
            }
        }
        else if (equalsCaseInsensitive(function->name, "loop") && args.size() == 2)
        {
            /// loop(database, table): two separate plain arguments, not one qualified "db.table" name.
            auto database = tryFoldNameArgument(args[0], context);
            auto table = tryFoldNameArgument(args[1], context);
            if (database && table)
                out.push_back({*database, *table});
            else
                /// Same reasoning as the merge() case above.
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot statically resolve the database/table arguments of {} for --dump-schema: "
                    "only constant expressions that read neither the session nor the server are supported",
                    function->formatForErrorMessage());
        }
    }
}

/// Table functions that read the table their arguments name, which a CREATE resolves for the structure.
bool readsLocalTableByName(std::string_view name)
{
    static constexpr std::string_view names[] = {
        "mergeTreeIndex", "mergeTreeTextIndex", "mergeTreeProjection", "mergeTreeAnalyzeIndexes", "mergeTreeCodecBlockCounts",
        "timeSeriesSamples", "timeSeriesData", "timeSeriesTags", "timeSeriesTimeRanges", "timeSeriesMetricFamilies",
        "timeSeriesMetrics"};
    return std::ranges::find(names, name) != std::end(names);
}

/// Argument count of the PromQL table functions that name their TimeSeries table as `[db.]table` or 'table',
/// or as 'db', 'table' with one argument more.
std::optional<size_t> promQLTableFunctionShortArgumentCount(std::string_view name)
{
    if (name == "prometheusQuery")
        return 3;
    if (name == "timeSeriesSelector")
        return 5;
    if (name == "prometheusQueryRange")
        return 5;
    return std::nullopt;
}

/// Collects table references from dictionary, join, `IN`, and local `cluster`/`remote` function arguments.
/// `constant_keys` is as for `resolveRemoteNamedCollection`.
void collectFunctionArgumentReferences(
    const IAST & node, const ClusterLocality & clusters,
    std::vector<TableReference> & out, bool constant_keys)
{
    if (const auto * function = node.as<ASTFunction>())
    {
        std::optional<std::pair<String, String>> candidate;
        ReferenceKind candidate_kind = ReferenceKind::Any;
        if (isClusterTableFunctionName(function->name) || isRemoteFunctionName(function->name))
        {
            /// A call with local replicas reads the named table locally; no current-database
            /// fallback here, a database-less first argument names the database for argument 2.
            auto read_target = [&](std::vector<TableReference> & targets)
            {
                const ASTs args = remotePositionalArguments(*function);
                /// A named-collection call carries no positional database/table arguments: the edge
                /// comes from the collection's own keys, with the call's overrides applied.
                if (isRemoteFunctionName(function->name))
                {
                    String collection_name;
                    if (tryGetIdentifierNameInto(args[0], collection_name))
                    {
                        if (const auto * collection = tryGetRemoteNamedCollection(*function, collection_name, clusters))
                        {
                            auto target = resolveRemoteNamedCollection(
                                *function, collection_name, *collection, clusters, constant_keys);
                            if (!target.target_is_table_function && !target.table.empty())
                                targets.push_back({target.database, target.table});
                            return;
                        }
                    }
                }
                /// `remote('addr')` alone reads `system.one`, and `cluster('name')` cannot get here.
                if (args.size() < 2)
                    return;
                /// The server folded these at CREATE time against its own session and machine, neither
                /// of which the dump shares; rebinding them here would invent or miss a local edge.
                auto check_name_argument = [&](const ASTPtr & arg)
                {
                    if (dependsOnUnstoredContext(*arg, clusters.context))
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "Cannot statically resolve the database/table arguments of {} for --dump-schema: "
                            "they read the session database or user, or a session setting, or a server "
                            "constant such as getMacro()/hostName(), none of which is stored with the object",
                            function->formatForErrorMessage());
                };
                /// A nested table function is dispatched, not folded into a name; the recursive walk checks it.
                const auto * nested_function = args[1]->as<ASTFunction>();
                if (!nested_function || !TableFunctionFactory::instance().isTableFunctionName(nested_function->name))
                    check_name_argument(args[1]);

                /// The server runs evaluateConstantExpressionOrIdentifierAsLiteral on these
                /// positions: identifiers, string literals and constant expressions all name tables.
                auto read_name = [&clusters](const ASTPtr & arg) -> std::optional<String>
                {
                    if (const auto * literal = arg->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                        return literal->value.safeGet<String>();
                    if (const auto * identifier = arg->as<ASTIdentifier>())
                        return identifier->name();
                    /// A nested table function is not a name, and folding it would run the scalar subqueries of its query.
                    if (dependsOnUnstoredContext(*arg, clusters.context))
                        return std::nullopt;
                    try
                    {
                        auto evaluated = evaluateConstantExpressionOrIdentifierAsLiteral(arg->clone(), clusters.context);
                        if (const auto * literal = evaluated->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                            return literal->value.safeGet<String>();
                    }
                    catch (Exception &) // NOLINT(bugprone-empty-catch)
                    {
                        /// Not a constant name; the caller decides what that means for its position.
                    }
                    return std::nullopt;
                };
                std::optional<std::pair<String, String>> dependency;
                String database_only;
                if (const auto * identifier = args[1]->as<ASTIdentifier>())
                {
                    if (auto table_id = identifier->createTable())
                    {
                        if (!table_id->getDatabaseName().empty())
                            dependency = std::pair(table_id->getDatabaseName(), table_id->shortName());
                        else
                            database_only = table_id->shortName();
                    }
                }
                else if (auto text = read_name(args[1]))
                {
                    if (auto qualified = QualifiedTableName::tryParseFromString(*text))
                    {
                        if (!qualified->database.empty())
                            dependency = std::pair(qualified->database, qualified->table);
                        else
                            database_only = qualified->table;
                    }
                }
                else if (!args[1]->as<ASTFunction>())
                    /// The server evaluates constant expressions in this position; treating what
                    /// this walker can't recognize as dependency-free risks an unreplayable ordering.
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot statically resolve the database/table arguments of {} for --dump-schema: "
                        "only table identifiers, string literals and constant expressions are supported",
                        function->formatForErrorMessage());
                /// A function that is not a constant name is an inner table function (e.g. `merge`);
                /// the recursive walk below visits it instead of reading it as a table reference.

                if (!dependency && !database_only.empty() && args.size() >= 3)
                {
                    /// Only after a bare database is the third argument a table name, not a user or a sharding key.
                    check_name_argument(args[2]);
                    if (auto table = read_name(args[2]))
                        dependency = std::pair(database_only, *table);
                    else
                        /// Same reasoning: a computed table name here is a real local dependency
                        /// the server would resolve, so refuse rather than dump in the wrong order.
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "Cannot statically resolve the database/table arguments of {} for --dump-schema: "
                            "only table identifiers, string literals and constant expressions are supported",
                            function->formatForErrorMessage());
                }
                if (dependency)
                    targets.push_back({dependency->first, dependency->second});
            };
            const Locality locality = distributedFunctionLocality(*function, clusters, constant_keys);
            if (locality == Locality::Local)
                read_target(out);
            else if (locality == Locality::Unknown)
            {
                std::vector<TableReference> targets;
                try
                {
                    read_target(targets);
                }
                catch (const Exception &) // NOLINT(bugprone-empty-catch)
                {
                    /// The call reads as remote, so a target the dump cannot name is skipped, not refused.
                }
                for (auto & target : targets)
                {
                    target.remote_via = function->name + "(" + function->arguments->children[0]->formatForErrorMessage() + ", ...)";
                    out.push_back(std::move(target));
                }
            }
        }
        /// `predictXGBoost` also reads its dictionary when a query or a default is analyzed, and the server records no edge for it.
        else if (functionIsDictGet(function->name) || functionIsJoinGet(function->name) || equalsCaseInsensitive(function->name, "dictionary")
                 || function->name == "predictXGBoost")
        {
            candidate = tryGetQualifiedNameFromFunctionArgument(*function, 0);
            candidate_kind = functionIsJoinGet(function->name) ? ReferenceKind::Join : ReferenceKind::Dictionary;
            /// The server evaluates constant expressions in this position (DDLDependencyVisitor's
            /// tryGetStringFromArgument), so an unrecognized argument is not dependency-free.
            if (!candidate && function->arguments && !function->arguments->children.empty()
                && !function->arguments->children[0]->as<ASTIdentifier>())
            {
                if (auto name = tryFoldNameArgument(function->arguments->children[0], clusters.context))
                    if (auto qualified = QualifiedTableName::tryParseFromString(*name))
                        candidate = std::pair(qualified->database, qualified->table);
                if (!candidate)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot statically resolve the dictionary/join argument of {} for --dump-schema: "
                        "only table identifiers, string literals and constant expressions that read neither "
                        "the session nor the server are supported",
                        function->formatForErrorMessage());
            }
        }
        else if (auto short_count = promQLTableFunctionShortArgumentCount(function->name))
        {
            const ASTs no_args;
            const ASTs & args = function->arguments ? function->arguments->children : no_args;
            if (args.size() == *short_count)
            {
                if (const auto * identifier = args[0]->as<ASTIdentifier>())
                {
                    if (auto table_id = identifier->createTable())
                        candidate = std::pair(table_id->getDatabaseName(), table_id->shortName());
                }
                else if (auto table = tryFoldNameArgument(args[0], clusters.context))
                    candidate = std::pair(String{}, *table);
            }
            else if (args.size() == *short_count + 1)
            {
                if (auto database = tryFoldNameArgument(args[0], clusters.context))
                    if (auto table = tryFoldNameArgument(args[1], clusters.context))
                        candidate = std::pair(*database, *table);
            }
            if (!candidate && (args.size() == *short_count || args.size() == *short_count + 1))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot statically resolve the table arguments of {} for --dump-schema: only table identifiers, "
                    "string literals and constant expressions that read neither the session nor the server are supported",
                    function->formatForErrorMessage());
        }
        else if (readsLocalTableByName(function->name))
        {
            /// `mergeTreeIndex(db, table)` and alike read a local table, as `timeSeriesData('db.table')` does.
            const ASTs no_args;
            const ASTs & args = function->arguments ? function->arguments->children : no_args;
            if (args.size() == 1)
                candidate = tryGetQualifiedNameFromFunctionArgument(*function, 0);
            else if (args.size() >= 2)
                if (auto database = tryFoldNameArgument(args[0], clusters.context))
                    if (auto table = tryFoldNameArgument(args[1], clusters.context))
                        candidate = std::pair(*database, *table);
            if (!candidate)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot statically resolve the table arguments of {} for --dump-schema: only table identifiers, "
                    "string literals and constant expressions that read neither the session nor the server are supported",
                    function->formatForErrorMessage());
        }
        else if (functionIsInOrGlobalInOperator(function->name))
        {
            /// In a stored CREATE the qualifier visitor has already qualified real tables, so a
            /// bare identifier here is a CTE/alias and a literal is a value set - only db.table counts.
            if (function->arguments && function->arguments->children.size() > 1)
                if (const auto * identifier = function->arguments->children[1]->as<ASTIdentifier>())
                    if (auto table_id = identifier->createTable(); table_id && !table_id->getDatabaseName().empty())
                        candidate = std::pair(table_id->getDatabaseName(), table_id->shortName());
        }
        if (candidate)
            out.push_back({candidate->first, candidate->second, candidate_kind});
    }
}

void addNamedCollectionDependency(const String & name, const ClusterLocality & clusters, NamedCollectionDependencies & dependencies)
{
    if (clusters.named_collections().contains(name))
        dependencies.confirmed.push_back(name);
    else
        dependencies.unconfirmed.push_back(name);
}

bool tableFunctionUsesNamedCollections(std::string_view name)
{
    static constexpr std::string_view names[] = {
        "remote",
        "remoteSecure",
        "url",
        "urlCluster",
        "mysql",
        "postgresql",
        "mongodb",
        "jdbc",
        "odbc",
        "arrowFlight",
        "arrowflight",
        "bigquery",
        "fuzzJSON",
        "ytsaurus",
        "elasticsearch",
        "s3",
        "s3Cluster",
        "gcs",
        "cosn",
        "oss",
        "azureBlobStorage",
        "azureBlobStorageCluster",
        "hdfs",
        "hdfsCluster",
        "iceberg",
        "icebergCluster",
        "icebergS3",
        "icebergS3Cluster",
        "icebergAzure",
        "icebergAzureCluster",
        "icebergHDFS",
        "icebergHDFSCluster",
        "icebergLocal",
        "icebergLocalCluster",
        "deltaLake",
        "deltaLakeCluster",
        "deltaLakeS3",
        "deltaLakeS3Cluster",
        "deltaLakeAzure",
        "deltaLakeAzureCluster",
        "deltaLakeLocal",
        "hudi",
        "hudiCluster",
        "paimon",
        "paimonCluster",
        "paimonS3",
        "paimonS3Cluster",
        "paimonAzure",
        "paimonAzureCluster",
        "paimonHDFS",
        "paimonHDFSCluster",
        "paimonLocal",
    };
    return std::ranges::any_of(names, [&](std::string_view n) { return equalsCaseInsensitive(n, name); });
}

bool tableEngineUsesNamedCollections(std::string_view name)
{
    static constexpr std::string_view names[] = {
        "URL",
        "MySQL",
        "PostgreSQL",
        "MaterializedPostgreSQL",
        "MongoDB",
        "JDBC",
        "ODBC",
        "ArrowFlight",
        "BigQuery",
        "FuzzJSON",
        "YTsaurus",
        "Elasticsearch",
        "Redis",
        "Kafka",
        "NATS",
        "RabbitMQ",
        "Remote",
        "RemoteSecure",
        "S3",
        "S3Queue",
        "GCS",
        "COSN",
        "OSS",
        "AzureBlobStorage",
        "AzureQueue",
        "HDFS",
        "Iceberg",
        "IcebergS3",
        "IcebergAzure",
        "IcebergHDFS",
        "IcebergLocal",
        "DeltaLake",
        "DeltaLakeS3",
        "DeltaLakeAzure",
        "DeltaLakeLocal",
        "Hudi",
        "Paimon",
        "PaimonS3",
        "PaimonAzure",
        "PaimonHDFS",
        "PaimonLocal",
    };
    return std::ranges::any_of(names, [&](std::string_view n) { return equalsCaseInsensitive(n, name); });
}

bool databaseEngineUsesNamedCollections(std::string_view name)
{
    static constexpr std::string_view names[] = {
        "S3",
        "MySQL",
        "PostgreSQL",
        "MaterializedPostgreSQL",
        "Remote",
        "RemoteSecure",
    };
    return std::ranges::any_of(names, [&](std::string_view n) { return equalsCaseInsensitive(n, name); });
}

void collectNamedCollectionFromFunction(
    const ASTFunction & function,
    size_t slot,
    bool classify_remote,
    const ClusterLocality & clusters,
    NamedCollectionDependencies & dependencies)
{
    if (!function.arguments || slot >= function.arguments->children.size())
        return;

    String name;
    if (!tryGetIdentifierNameInto(function.arguments->children[slot], name))
        return;

    if (classify_remote)
    {
        if (tryGetRemoteNamedCollection(function, name, clusters))
            dependencies.confirmed.push_back(name);
    }
    else
        addNamedCollectionDependency(name, clusters, dependencies);
}

void collectNamedCollectionsFromTableExpressions(
    const IAST & node, const ClusterLocality & clusters, NamedCollectionDependencies & dependencies);

void collectNamedCollectionsFromTableFunction(
    const ASTFunction & function, const ClusterLocality & clusters, NamedCollectionDependencies & dependencies)
{
    const bool is_remote = isRemoteFunctionName(function.name);
    if (tableFunctionUsesNamedCollections(function.name))
    {
        const size_t slot = endsWithCaseInsensitive(function.name, "Cluster") ? 1 : 0;
        collectNamedCollectionFromFunction(function, slot, is_remote, clusters, dependencies);
    }

    if (!function.arguments)
        return;

    /// The query `eval` generates reads its collections as if it were written in its place. Where replay analyzes a query
    /// the dump cannot resolve, `visitLocalAST` refuses the dump.
    if (asEvalCall(function))
        if (const ASTPtr query = tryParseEvalQuery(function, clusters.context))
            collectNamedCollectionsFromTableExpressions(*query, clusters, dependencies);

    for (const auto & argument : function.arguments->children)
        collectNamedCollectionsFromTableExpressions(*argument, clusters, dependencies);

    const auto collect_nested = [&](const ASTPtr & argument)
    {
        const auto * nested = argument ? argument->as<ASTFunction>() : nullptr;
        if (nested && TableFunctionFactory::instance().isTableFunctionName(nested->name))
            collectNamedCollectionsFromTableFunction(*nested, clusters, dependencies);
    };

    const auto & arguments = function.arguments->children;
    if ((is_remote || isClusterTableFunctionName(function.name)) && arguments.size() >= 2)
        collect_nested(arguments[1]);
    else if (equalsCaseInsensitive(function.name, "loop") && arguments.size() == 1)
        collect_nested(arguments[0]);
    else if (equalsCaseInsensitive(function.name, "viewIfPermitted") && arguments.size() == 2)
        collect_nested(arguments[1]);

    if (is_remote)
    {
        for (size_t i = 1; i < arguments.size(); ++i)
        {
            const auto * equals = arguments[i]->as<ASTFunction>();
            if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
                continue;
            /// A key that is not an identifier may be `database` too; `collect_nested` reads only a table function anyway.
            String key;
            if (!tryGetIdentifierNameInto(equals->arguments->children[0], key) || key == "database" || key == "db")
                collect_nested(equals->arguments->children[1]);
        }
    }
}

void collectNamedCollectionsFromTableExpressions(
    const IAST & node, const ClusterLocality & clusters, NamedCollectionDependencies & dependencies)
{
    if (const auto * table_expression = node.as<ASTTableExpression>())
    {
        if (const auto * function = table_expression->table_function ? table_expression->table_function->as<ASTFunction>() : nullptr)
            collectNamedCollectionsFromTableFunction(*function, clusters, dependencies);
        if (table_expression->subquery)
            collectNamedCollectionsFromTableExpressions(*table_expression->subquery, clusters, dependencies);
        return;
    }

    for (const auto & child : node.children)
        collectNamedCollectionsFromTableExpressions(*child, clusters, dependencies);
}

void collectDictionaryNamedCollection(
    const ASTDictionary & dictionary, const ASTExpressionList * attributes, const String & dictionary_database,
    const ClusterLocality & clusters, NamedCollectionDependencies & dependencies)
{
    static constexpr std::string_view source_names[] = {
        "clickhouse",
        "http",
        "mongodb",
        "mysql",
        "postgresql",
        "ytsaurus",
    };
    const auto * source = dictionary.source;
    if (!source || !source->elements
        || !std::ranges::any_of(source_names, [&](std::string_view n) { return equalsCaseInsensitive(n, source->name); }))
        return;

    /// A `CLICKHOUSE` source runs its query, read as for the table order, and its `invalidate_query` under the dictionary's
    /// settings, so a table function in one resolves its collection on load.
    const auto query = readDictionarySourceQuery(dictionary, attributes, dictionary_database, clusters);
    try
    {
        if (query && !query->query.empty())
            collectNamedCollectionsFromTableExpressions(*parseDictionarySourceQuery(dictionary, query->query), clusters, dependencies);
    }
    catch (const Exception &)
    {
        dependencies.unscannable = true;
    }
    for (const auto & element : source->elements->children)
    {
        const auto * pair = element->as<ASTPair>();
        const auto * text = pair && pair->second ? pair->second->as<ASTLiteral>() : nullptr;
        if (equalsCaseInsensitive(source->name, "clickhouse") && text && text->value.getType() == Field::Types::String
            && pair->first == "invalidate_query")
        {
            try
            {
                collectNamedCollectionsFromTableExpressions(
                    *parseDictionarySourceQuery(dictionary, text->value.safeGet<String>()), clusters, dependencies);
            }
            catch (const Exception &)
            {
                dependencies.unscannable = true;
            }
            continue;
        }
        if (!pair || pair->first != "name" || !pair->second)
            continue;
        String name;
        if (const auto * literal = pair->second->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
            name = literal->value.safeGet<String>();
        else
            tryGetIdentifierNameInto(pair->second, name);
        if (!name.empty())
            addNamedCollectionDependency(name, clusters, dependencies);
    }
}

/// Parses one stored CREATE and records confirmed, hidden, or unscannable collection dependencies.
NamedCollectionDependencies namedCollectionsOfCreate(const String & create_query, const ClusterLocality & clusters)
{
    NamedCollectionDependencies dependencies;
    ASTPtr create_ast;
    try
    {
        ParserCreateQuery create_parser;
        create_ast = parseQuery(create_parser, create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    }
    catch (const Exception &)
    {
        dependencies.unscannable = true;
        return dependencies;
    }

    const auto * create = create_ast->as<ASTCreateQuery>();
    if (!create)
        return dependencies;

    std::vector<const ASTFunction *> engines;
    if (create->storage && create->storage->engine)
        engines.push_back(create->storage->engine);
    /// A view or TimeSeries keeps its inner table engines in `targets`.
    if (create->targets && !create->getTable().empty())
        for (const auto * inner : create->targets->getInnerEngines())
            if (inner->engine)
                engines.push_back(inner->engine);

    for (const auto * engine : engines)
    {
        if (!(create->getTable().empty() ? databaseEngineUsesNamedCollections(engine->name) : tableEngineUsesNamedCollections(engine->name)))
            continue;
        const bool classify_remote = !create->getTable().empty() && isRemoteFunctionName(engine->name);
        collectNamedCollectionFromFunction(*engine, 0, classify_remote, clusters, dependencies);
        if (classify_remote)
            collectNamedCollectionsFromTableFunction(*engine, clusters, dependencies);
    }
    /// A `Replicated` database reads the collection its `collection_name` setting names when it is created.
    if (create->getTable().empty() && create->storage && create->storage->engine && create->storage->settings
        && equalsCaseInsensitive(create->storage->engine->name, "Replicated"))
        if (const Field * value = create->storage->settings->changes.tryGet("collection_name");
            value && value->getType() == Field::Types::String && !value->safeGet<String>().empty())
            addNamedCollectionDependency(value->safeGet<String>(), clusters, dependencies);
    /// A cache disk defined in a `disk = disk(...)` setting reads the collection its `cache_name` key names when it is created.
    /// The inner engine of a materialized view keeps its settings in `targets`.
    std::vector<const ASTStorage *> storages;
    if (create->storage)
        storages.push_back(create->storage);
    if (create->targets)
        for (const auto * inner : create->targets->getInnerEngines())
            storages.push_back(inner);
    for (const auto * storage : storages)
    {
        if (!storage->settings)
            continue;
        for (const auto & change : storage->settings->changes)
        {
            CustomType custom;
            if (change.name != "disk" || !change.value.tryGet<CustomType>(custom)
                || std::string_view(custom.getTypeName()) != FieldFromASTImpl::name)
                continue;
            forEachNode(*dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast, [&](const IAST & node)
            {
                const auto * function = node.as<ASTFunction>();
                if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2)
                    return;
                const auto * key = function->arguments->children[0]->as<ASTIdentifier>();
                const auto & value = function->arguments->children[1];
                String name;
                if (const auto * literal = value->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                    name = literal->value.safeGet<String>();
                else
                    tryGetIdentifierNameInto(value, name);
                /// A masked name is reported with the other masked secrets.
                if (key && key->name() == "cache_name" && !name.empty() && name != "[HIDDEN]")
                    addNamedCollectionDependency(name, clusters, dependencies);
            });
        }
    }
    if (const auto * function = create->as_table_function ? create->as_table_function->as<ASTFunction>() : nullptr)
        collectNamedCollectionsFromTableFunction(*function, clusters, dependencies);
    if (create->select)
        collectNamedCollectionsFromTableExpressions(*create->select, clusters, dependencies);
    /// CREATE runs the subqueries of a constraint, so a table function in one resolves its collection there.
    if (create->columns_list)
        collectNamedCollectionsFromTableExpressions(*create->columns_list, clusters, dependencies);
    if (create->dictionary)
        collectDictionaryNamedCollection(
            *create->dictionary, create->dictionary_attributes_list, create->getDatabase(), clusters, dependencies);
    return dependencies;
}

ASTPtr tryParseCreate(const String & create_query);

/// Whether some combination of the typing settings gives every column of the minmax index a comparable type of one kind.
bool minmaxIndexFitsSomeTyping(const ASTPtr & index, const ColumnsDescription & columns, const ContextPtr & context)
{
    for (int combination = 0; combination < 4; ++combination)
    {
        auto typing_context = Context::createCopy(context);
        typing_context->setSetting("allow_lossy_numeric_supertype", (combination & 1) != 0);
        typing_context->setSetting("enable_named_columns_in_function_tuple", (combination & 2) != 0);
        try
        {
            const auto description = IndexDescription::getIndexFromAST(
                index, columns, /* is_implicitly_created= */ false, /* escape_filenames= */ true, typing_context);
            bool fits = true;
            for (const auto & column : description.sample_block)
            {
                fits &= column.type->isComparable();
                forEachInTypeTree(*column.type, [&](const IDataType & part) { fits &= !isDynamic(part) && !isVariant(part); });
            }
            if (fits)
                return true;
        }
        catch (const Exception &) // NOLINT(bugprone-empty-catch)
        {
        }
    }
    return false;
}

/// What a secondary index of a `MergeTree` table declares that `MergeTreeIndexFactory::validate` and the index validators
/// accept only on ATTACH, which loads a table the server already has, such as one an older version created, and refuse on
/// CREATE whatever the settings. Only the checks the statement alone decides are mirrored: those of the expression, and
/// those of the columns it computes, whose types the expression is analyzed for like CREATE does, from the declared column
/// types. `context` builds the functions the expressions call, so every setting that gates a function must be on in it.
std::optional<String> indexOnlyAttachAccepts(const ASTCreateQuery & create, const ContextPtr & context)
{
    if (!create.columns_list || !create.columns_list->indices)
        return {};
    /// The server stores the type of every column. Without a type this client knows, an expression cannot be analyzed.
    ColumnsDescription columns;
    bool columns_known = create.columns_list->columns != nullptr;
    if (columns_known)
        for (const auto & column_ast : create.columns_list->columns->children)
        {
            const auto * column = column_ast->as<ASTColumnDeclaration>();
            const DataTypePtr column_type = column && column->getType() ? DataTypeFactory::instance().tryGet(column->getType()) : nullptr;
            if (!column_type)
            {
                columns_known = false;
                break;
            }
            columns.add(ColumnDescription(column->name, column_type));
        }
    /// A view or TimeSeries keeps its inner table engines in `targets`.
    bool merge_tree = create.storage && create.storage->engine && endsWithCaseInsensitive(create.storage->engine->name, "MergeTree");
    if (create.targets)
        for (const auto * inner : create.targets->getInnerEngines())
            merge_tree |= inner->engine && endsWithCaseInsensitive(inner->engine->name, "MergeTree");
    if (!merge_tree)
        return {};

    for (const auto & child : create.columns_list->indices->children)
    {
        const auto * index = child->as<ASTIndexDeclaration>();
        if (!index)
            continue;
        const String what = "secondary index " + backQuoteIfNeed(index->name);
        const auto type = index->getType();
        if (type && equalsCaseInsensitive(type->name, "hypothesis"))
            return what + " has type `hypothesis`, which is no longer supported";

        /// `validate` refuses an array join and a non-deterministic function anywhere in the expression, inside a lambda too.
        std::optional<String> call;
        bool functions_known = true;
        const ASTPtr expression = index->getExpression();
        if (expression)
            forEachNode(*expression, [&](const IAST & node)
            {
                const auto * function = node.as<ASTFunction>();
                if (call || !function)
                    return;
                const auto resolver = function->name == "arrayJoin" || function->name == "lambda"
                    ? nullptr : FunctionFactory::instance().tryGet(function->name, context);
                functions_known &= resolver || function->name == "lambda";
                if (function->name == "arrayJoin")
                    call = what + " calls `arrayJoin`";
                else if (resolver && !resolver->isDeterministic())
                    call = what + " calls the non-deterministic function " + backQuote(function->name);
            });
        if (call)
            return call;

        /// `validate` refuses a constant column, the minmax validator a type that is not comparable or holds `Dynamic` or `Variant`,
        /// and the bloom filter validator an array of nullable elements.
        std::optional<IndexDescription> description;
        if (expression && columns_known && functions_known)
        {
            /// The analysis can depend on the table's typing settings, which are picked later, so a failure decides nothing here.
            try
            {
                description = IndexDescription::getIndexFromAST(
                    child, columns, /* is_implicitly_created= */ false, /* escape_filenames= */ true, context);
            }
            catch (const Exception &) // NOLINT(bugprone-empty-catch)
            {
            }
        }
        if (description)
        {
            for (const auto & column : description->sample_block)
            {
                if (column.column && (isColumnConst(*column.column) || column.column->isDummy()))
                    return what + " computes the constant " + backQuote(column.name);
                if (description->type == "minmax")
                {
                    bool mixed = false;
                    forEachInTypeTree(*column.type, [&](const IDataType & part) { mixed |= isDynamic(part) || isVariant(part); });
                    /// The type follows the table's typing settings, which are picked later.
                    if ((mixed || !column.type->isComparable()) && minmaxIndexFitsSomeTyping(child, columns, context))
                        continue;
                    if (!column.type->isComparable())
                        return what + " of type `minmax` computes " + backQuote(column.name) + " of the type "
                            + column.type->getName() + ", which is not comparable";
                    if (mixed)
                        return what + " of type `minmax` computes " + backQuote(column.name) + " of the type "
                            + column.type->getName() + ", which holds values of different types";
                }
                if (description->type == "bloom_filter")
                    if (const auto * array = typeid_cast<const DataTypeArray *>(column.type.get()); array && array->getNestedType()->isNullable())
                        return what + " of type `bloom_filter` computes " + backQuote(column.name) + " of the type "
                            + column.type->getName() + ", an array of nullable elements";
            }
        }

        /// `bloomFilterIndexValidator` takes at most one parameter, a `Float64` false positive rate between 0 and 1.
        if (type && equalsCaseInsensitive(type->name, "bloom_filter") && type->arguments && !type->arguments->children.empty())
        {
            const auto & arguments = type->arguments->children;
            if (arguments.size() > 1)
                return what + " of type `bloom_filter` has more than one parameter";
            const auto * rate = arguments.front()->as<ASTLiteral>();
            if (!rate || rate->value.getType() != Field::Types::Float64 || rate->value.safeGet<Float64>() < 0
                || rate->value.safeGet<Float64>() > 1)
                return what + " of type `bloom_filter` has a false positive rate that is not a `Float64` between 0 and 1";
        }
    }
    return {};
}

/// A state type without a version has its function's default one, but a fresh CREATE pins the current one, so the dump
/// spells the default out. Returns whether a type changed.
bool pinDefaultStateVersions(IAST & node)
{
    bool changed = false;
    for (const auto & child : node.children)
        changed |= pinDefaultStateVersions(*child);
    auto * data_type = node.as<ASTDataType>();
    const ASTPtr arguments = data_type && data_type->name == "AggregateFunction" ? data_type->getArguments() : nullptr;
    if (!arguments || arguments->children.empty() || arguments->children[0]->as<ASTLiteral>())
        return changed;
    try
    {
        const DataTypePtr type = DataTypeFactory::instance().get(node.ptr());
        const auto * state = typeid_cast<const DataTypeAggregateFunction *>(type.get());
        if (!state || !state->isVersioned() || state->hasExplicitVersion())
            return changed;
        const size_t default_version = state->getFunction()->getDefaultVersion();
        if (state->getFunction()->getVersionFromRevision(DBMS_TCP_PROTOCOL_VERSION) <= default_version)
            return changed;
        arguments->children.insert(arguments->children.begin(), make_intrusive<ASTLiteral>(static_cast<UInt64>(default_version)));
        return true;
    }
    catch (const Exception &)
    {
        /// A type this process cannot build is replayed as stored.
        return changed;
    }
}

/// Prepares the stored CREATE of an emitted object for replay, and records what it needs that the dump does not create.
/// A refreshable materialized view runs a refresh as soon as CREATE makes it, which writes its target and reads its
/// sources, unless the CREATE says `EMPTY`. The server does not store `EMPTY`, so the dump adds it, and replay recreates
/// the schema without changing data. A secondary index that only ATTACH accepts is refused: its CREATE would fail.
void prepareCreateForReplay(TableInfo & table, const String & engine, const ContextPtr & function_context)
{
    const ASTPtr ast = tryParseCreate(table.create_query);
    auto * create = ast ? ast->as<ASTCreateQuery>() : nullptr;
    if (!create)
    {
        /// Without the AST the keyword is the only sign of a refresh, and replaying a refreshable view as stored runs one.
        String lowercase = table.create_query;
        std::transform(lowercase.begin(), lowercase.end(), lowercase.begin(), [](unsigned char c) { return std::tolower(c); });
        if (engine == "MaterializedView" && lowercase.contains("refresh"))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot parse the stored CREATE for {}.{} for --dump-schema, so it cannot be dumped with `EMPTY`; replaying "
                "a refreshable materialized view without it runs a refresh, which writes data",
                backQuoteIfNeed(table.database), backQuoteIfNeed(table.name));
        /// `reportDependenciesOutsideDumpSet` warns that it was not checked.
        return;
    }

    if (table.create_query.contains("AggregateFunction(") && pinDefaultStateVersions(*create))
        table.create_query = create->formatWithSecretsOneLine();

    if (const auto refused = indexOnlyAttachAccepts(*create, function_context))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot dump {}.{} for --dump-schema: its {}. The server accepts that only when it attaches a table it already "
            "has, such as one created by an older version, so replaying its CREATE would fail; drop or replace the index first",
            backQuoteIfNeed(table.database), backQuoteIfNeed(table.name), *refused);

    /// The server stores `DEFINER = CURRENT_USER` with the name of the user who ran the CREATE. Only a view attached without
    /// a user keeps `CURRENT_USER`, which replay resolves to the replaying user, so it needs nothing.
    if (const auto * security = create->sql_security ? create->sql_security->as<ASTSQLSecurity>() : nullptr;
        security && security->definer)
        table.definer = security->definer->toString();

    if (create->is_materialized_view && create->refresh_strategy)
    {
        /// The server qualifies these names when it creates the view, and resolves an unqualified one in the view's database.
        if (const auto * dependencies = create->refresh_strategy->dependencies)
            for (const auto & dependency : dependencies->children)
                if (const auto * id = dependency->as<ASTTableIdentifier>())
                    table.refresh_dependencies.emplace_back(
                        id->getDatabaseName().empty() ? table.database : id->getDatabaseName(), id->shortName());
        create->is_create_empty = true;
        table.create_query = create->formatWithSecretsOneLine();
    }
}

std::vector<ASTPtr> tableFunctionStructures(
    const ASTFunction & function, const ContextPtr & context, const NamedCollectionsReader & named_collections,
    String * unreadable_collection);

/// Combines server dependency columns with parsed view references and drops implicit storage.
std::vector<TableInfo> resolveTables(
    std::vector<RawTableRow> rows,
    const ClusterLocality & clusters,
    const std::set<String> & undumped_databases,
    const OmittedTablesGetter & omitted_tables,
    const std::map<String, String> & database_queries,
    const std::map<String, DatabaseInfo> & database_info)
{
    std::map<std::pair<String, String>, CreateTargets> targets_by_table;
    for (const auto & row : rows)
        if (row.engine == "TimeSeries"
            || (row.engine == "MaterializedView" && !row.target_database.empty() && looksLikeGeneratedInnerTableName(row.target_table)))
            targets_by_table.emplace(std::pair(row.database, row.name), parseCreateTargets(row));

    /// Maps a generated helper table to its owner; UUID-named helpers cannot survive replay by name.
    struct InnerOwner
    {
        std::pair<String, String> owner;
        bool uuid_named = false;
    };
    std::map<std::pair<String, String>, InnerOwner> inner_owner;

    std::set<std::pair<String, String>> implicit_inner;
    for (const auto & row : rows)
        if (row.engine == "MaterializedView" && !row.target_database.empty() && looksLikeGeneratedInnerTableName(row.target_table)
            && !targets_by_table.at({row.database, row.name}).external_materialized_view)
        {
            implicit_inner.emplace(row.target_database, row.target_table);
            inner_owner[{row.target_database, row.target_table}]
                = {{row.database, row.name}, row.target_table.starts_with(".inner_id.")};
        }

    /// Only UUID-backed `.tmp.inner_id.*` names prove ownership; name-based matches can be user tables.
    std::map<String, std::map<String, String>> mv_names_by_uuid_by_db;
    for (const auto & row : rows)
        if (row.engine == "MaterializedView" && row.uuid != UUIDHelpers::Nil)
            mv_names_by_uuid_by_db[row.database][toString(row.uuid)] = row.name;
    const String tmp_inner_id_prefix = ".tmp.inner_id.";
    for (const auto & row : rows)
    {
        if (!row.name.starts_with(tmp_inner_id_prefix))
            continue;
        const auto & mvs = mv_names_by_uuid_by_db[row.database];
        if (auto it = mvs.find(row.name.substr(tmp_inner_id_prefix.size())); it != mvs.end())
        {
            implicit_inner.emplace(row.database, row.name);
            inner_owner[{row.database, row.name}] = {{row.database, it->second}, true};
        }
    }

    /// TimeSeries helper tables are recreated by the owner; exact generated names avoid false matches.
    for (const auto & row : rows)
    {
        const StorageID owner_id{row.database, row.name, row.uuid};
        const bool uuid_named = owner_id.hasUUID();
        if (row.engine == "TimeSeries")
        {
            const auto & target_info = targets_by_table.at({row.database, row.name});
            for (auto kind : magic_enum::enum_values<ViewTarget::Kind>())
            {
                if (kind == ViewTarget::To || kind == ViewTarget::Inner || target_info.explicit_kinds.contains(kind))
                    continue;
                /// `buildTargets` builds the optional kinds only when the CREATE declares them.
                if (kind == ViewTarget::RecentSamples && !target_info.mentioned_kinds.contains(kind))
                    continue;
                inner_owner[{row.database, getTimeSeriesInnerTableName(kind, owner_id, TimeSeriesVersion::LATEST)}]
                    = {{row.database, row.name}, uuid_named};
            }
            auto table_exists = [&](const String & name)
            {
                return std::any_of(rows.begin(), rows.end(), [&](const auto & other)
                {
                    return other.database == row.database && other.name == name;
                });
            };
            /// An older table names a helper differently. Each legacy name is implicit only while the
            /// modern one is absent, so a user table carrying it stays in the dump.
            for (auto [kind, legacy_name] : {std::pair{ViewTarget::Samples, "data"}, std::pair{ViewTarget::MetricFamilies, "metrics"}})
            {
                const String modern_name = getTimeSeriesInnerTableName(kind, owner_id, TimeSeriesVersion::LATEST);
                if (!target_info.explicit_kinds.contains(kind) && !table_exists(modern_name))
                    inner_owner[{row.database, getTimeSeriesInnerTableName(legacy_name, owner_id)}]
                        = {{row.database, row.name}, uuid_named};
            }
        }
    }
    for (const auto & row : rows)
        if (inner_owner.contains({row.database, row.name}))
            implicit_inner.emplace(row.database, row.name);

    std::map<std::pair<String, String>, RawTableRow *> rows_by_name;
    for (auto & row : rows)
        rows_by_name[{row.database, row.name}] = &row;
    for (const auto & row : rows)
        for (const auto & dependent : row.dependents)
            if (auto it = rows_by_name.find(dependent); it != rows_by_name.end())
                it->second->loading_dependencies.emplace_back(row.database, row.name);

    for (auto & row : rows)
        if (row.engine == "MaterializedView" && !row.target_database.empty()
            && !implicit_inner.contains({row.target_database, row.target_table}))
            row.loading_dependencies.emplace_back(row.target_database, row.target_table);

    /// `target_*` above covers only materialized views; a TimeSeries table names its target tables
    /// in the CREATE itself and resolves them at CREATE time just the same.
    for (auto & row : rows)
        if (row.engine == "TimeSeries")
            for (const auto & target_id : targets_by_table.at({row.database, row.name}).explicit_tables)
            {
                /// `InterpreterCreateQuery` stamps the creator's session database onto every target
                /// (`ASTViewTargets::setCurrentDatabase`) before storing, so the stored name is qualified.
                if (!implicit_inner.contains({target_id.database_name, target_id.table_name}))
                    row.loading_dependencies.emplace_back(target_id.database_name, target_id.table_name);
            }

    /// An `Alias` table, such as a table of an `Overlay` database, reads its target's columns at CREATE.
    for (auto & row : rows)
    {
        if (row.engine != "Alias")
            continue;
        std::optional<std::pair<String, String>> target;
        try
        {
            ParserCreateQuery create_parser;
            const ASTPtr create_ast = parseQuery(
                create_parser, row.create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            const auto * create = create_ast->as<ASTCreateQuery>();
            const auto * engine = create && create->storage ? create->storage->engine : nullptr;
            const ASTs arguments = engine && engine->arguments ? engine->arguments->children : ASTs{};
            const auto database = arguments.size() == 2 ? tryFoldNameArgument(arguments[0], clusters.context) : std::nullopt;
            const auto table = arguments.empty() ? std::nullopt : tryFoldNameArgument(arguments.back(), clusters.context);
            if (database && table)
                target = std::pair(*database, *table);
            /// Like `registerStorageAlias`, the first dot of a single argument ends the database name.
            else if (arguments.size() == 1 && table)
                target = table->contains('.') ? std::pair(table->substr(0, table->find('.')), table->substr(table->find('.') + 1))
                                              : std::pair(row.database, *table);
        }
        catch (const Exception &) // NOLINT(bugprone-empty-catch)
        {
            /// Refused below.
        }
        if (!target)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot resolve the target of Alias table {}.{} for --dump-schema, so it cannot be ordered after it",
                backQuoteIfNeed(row.database), backQuoteIfNeed(row.name));
        if (*target != std::pair(row.database, row.name))
            row.loading_dependencies.push_back(*target);
    }

    std::set<std::pair<String, String>> known_tables;
    std::map<String, std::map<String, String>> table_engines_by_db;
    /// Match `merge` against all tables, then remap omitted helpers to their owners.
    std::map<String, std::set<String>> all_table_names_by_db;
    for (const auto & row : rows)
    {
        all_table_names_by_db[row.database].insert(row.name);
        if (!implicit_inner.contains({row.database, row.name}))
        {
            known_tables.emplace(row.database, row.name);
            table_engines_by_db[row.database].emplace(row.name, row.engine);
        }
    }

    /// Remote proxy rows are graph-only, but a local proxy must still follow its effective source.
    for (auto & row : rows)
    {
        const auto & database_engine = database_info.at(row.database).engine;
        const bool cluster_database = database_engine == "Cluster";
        if (database_engine != "Remote" && database_engine != "RemoteSecure" && !cluster_database)
            continue;

        /// A `Cluster` proxy is always resolved through its database's `Cluster(...)` arguments.
        const bool use_database_create = row.create_query.empty() || cluster_database;
        const String & create_query = use_database_create ? database_queries.at(row.database) : row.create_query;
        ASTPtr create_ast;
        try
        {
            ParserCreateQuery create_parser;
            create_ast = parseQuery(create_parser, create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        }
        catch (const Exception & e)
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Cannot parse the stored CREATE for external proxy {}.{} to resolve its local source for --dump-schema: {}",
                backQuoteIfNeed(row.database),
                backQuoteIfNeed(row.name),
                e.message());
        }

        const auto * create = create_ast->as<ASTCreateQuery>();
        const auto * stored_engine = create && create->storage ? create->storage->engine : nullptr;
        const ASTFunction * engine = stored_engine;
        ASTPtr effective_engine;
        if (use_database_create && stored_engine
            && (equalsCaseInsensitive(stored_engine->name, "Remote") || equalsCaseInsensitive(stored_engine->name, "RemoteSecure")))
        {
            effective_engine = stored_engine->clone();
            auto * proxy_engine = effective_engine->as<ASTFunction>();
            auto & arguments = proxy_engine->arguments->children;
            String collection_name;
            if (!arguments.empty() && tryGetIdentifierNameInto(arguments.front(), collection_name))
                arguments.push_back(
                    makeASTOperator("equals", make_intrusive<ASTIdentifier>("table"), make_intrusive<ASTLiteral>(row.name)));
            else if (arguments.size() >= 2)
                arguments.insert(arguments.begin() + 2, make_intrusive<ASTLiteral>(row.name));
            else
                continue;
            engine = proxy_engine;
        }
        else if (use_database_create && stored_engine && equalsCaseInsensitive(stored_engine->name, "Cluster"))
        {
            /// `Cluster('name', 'db')` serves each table the way `cluster('name', 'db', 'table')` reads it.
            if (!stored_engine->arguments || stored_engine->arguments->children.size() != 2)
                continue;
            effective_engine = makeASTFunction(
                "cluster",
                stored_engine->arguments->children[0]->clone(),
                stored_engine->arguments->children[1]->clone(),
                make_intrusive<ASTLiteral>(row.name));
            engine = effective_engine->as<ASTFunction>();
        }
        if (!engine
            || (!equalsCaseInsensitive(engine->name, "Remote") && !equalsCaseInsensitive(engine->name, "RemoteSecure")
                && !equalsCaseInsensitive(engine->name, "cluster")))
        {
            if (use_database_create)
                continue;
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Cannot resolve the stored CREATE for external proxy {}.{} for --dump-schema: expected a Remote engine",
                backQuoteIfNeed(row.database),
                backQuoteIfNeed(row.name));
        }

        std::vector<TableReference> references;
        collectFunctionArgumentReferences(*engine, clusters, references, /* constant_keys= */ true);
        for (const auto & reference : references)
        {
            if (!reference.remote_via.empty())
            {
                const std::pair<String, String> target{reference.database, reference.table};
                if (known_tables.contains(target) || implicit_inner.contains(target))
                    row.unproven_remote_reads.emplace_back(reference.database, reference.table, reference.remote_via);
            }
            else if (std::pair(reference.database, reference.table) != std::pair(row.database, row.name))
                row.loading_dependencies.emplace_back(reference.database, reference.table);
        }
    }

    /// Scan only CREATE slots whose runtime parsers accept named collections.
    for (auto & row : rows)
        if (!database_info.at(row.database).is_external && !row.create_query.empty())
            row.named_collections = namedCollectionsOfCreate(row.create_query, clusters);

    for (auto & row : rows)
    {
        /// A view's select sources are deliberately not in `loading_dependencies_*`, so they are
        /// only discoverable by parsing the stored `SELECT`.
        ASTPtr select_ast;
        /// Set for a dictionary source on a host not shown to be this server: what it reads only warns.
        String unproven_source;
        /// Set for a dictionary source: its query session starts in this database, which its database-less names resolve against.
        String source_database;
        /// Set for a table created `AS` a table function: the structures it reads, whose defaults its CREATE analyzes.
        std::vector<ASTPtr> structures;
        if ((row.engine == "Distributed" || row.engine == "Proxy") && !row.create_query.empty()
            && !database_info.at(row.database).is_external)
        {
            /// A table with `ENGINE = Remote(...)` also reads its local shard's table-function target at CREATE. A table
            /// created `AS` a table function is a `Proxy` that resolves the function when it is first read, which a reader
            /// analyzed at CREATE, such as a materialized view, does.
            ASTPtr create_ast;
            try
            {
                ParserCreateQuery create_parser;
                create_ast = parseQuery(
                    create_parser, row.create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            }
            catch (const Exception & e)
            {
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot parse the stored CREATE for {}.{} to resolve its dependencies for --dump-schema: {}",
                    row.database, row.name, e.message());
            }
            auto * create = create_ast->as<ASTCreateQuery>();
            ASTFunction * engine = create && create->storage ? create->storage->engine : nullptr;
            if (create && create->as_table_function)
            {
                select_ast = create->as_table_function->ptr();
                if (const auto * function = create->as_table_function->as<ASTFunction>())
                    structures = tableFunctionStructures(*function, clusters.context, clusters.named_collections, nullptr);
            }
            else if (engine && (equalsCaseInsensitive(engine->name, "Remote") || equalsCaseInsensitive(engine->name, "RemoteSecure")))
                select_ast = engine->ptr();
            else
                continue;
        }
        else if (row.engine != "View" && row.engine != "MaterializedView")
        {
            /// CREATE analyzes the column and storage expressions and runs constraint subqueries, which need what they read.
            /// An eager dictionary runs its local CLICKHOUSE source query.
            const bool reads_at_create = row.create_query.contains("predictXGBoost") || row.create_query.contains("CONSTRAINT")
                || row.create_query.starts_with("CREATE DICTIONARY");
            if (!reads_at_create || database_info.at(row.database).is_external)
                continue;
            ParserCreateQuery create_parser;
            ASTPtr create_ast = parseQuery(
                create_parser, row.create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            const auto * create = create_ast->as<ASTCreateQuery>();
            if (create && create->dictionary)
            {
                String unproven_host;
                select_ast = localDictionarySourceQuery(
                    *create->dictionary, create->dictionary_attributes_list, clusters, {row.database, row.name}, unproven_host);
                if (!select_ast)
                    continue;
                if (!unproven_host.empty())
                    unproven_source = "the dictionary source CLICKHOUSE(HOST " + quoteString(unproven_host) + " ...)";
                source_database = clusters.server_defaults().database;
            }
            else if (create && create->columns_list)
            {
                auto parts = make_intrusive<ASTExpressionList>();
                parts->children.push_back(create->columns_list->ptr());
                if (create->storage)
                    for (IAST * part : {create->storage->partition_by, create->storage->primary_key, create->storage->order_by,
                                              create->storage->sample_by, create->storage->ttl_table})
                        if (part)
                            parts->children.push_back(part->ptr());
                select_ast = parts;
            }
            else
                continue;
        }
        else
        {
            try
            {
                /// `as_select` is server-produced SQL already known to be valid, not untrusted input;
                /// max_query_size=0 disables the size cap so a legitimately large SELECT still parses.
                ParserSelectWithUnionQuery select_parser;
                select_ast = parseQuery(
                    select_parser, row.as_select, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            }
            catch (const Exception & e)
            {
                /// A dependency this parse would have found stays undiscovered otherwise, and the dump
                /// can come out unreplayable without any indication why; fail loudly instead.
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Cannot parse the stored SELECT for {}.{} to resolve its dependencies for --dump-schema: {}. "
                    "The dump would be incomplete without this view/materialized view's dependency edges",
                    row.database, row.name, e.message());
            }
            /// The inner table's storage expressions are analyzed at CREATE too.
            if (row.engine == "MaterializedView" && row.create_query.contains("predictXGBoost"))
                if (const ASTPtr create_ast = tryParseCreate(row.create_query))
                    if (const auto * create = create_ast->as<ASTCreateQuery>(); create && create->targets)
                    {
                        auto parts = make_intrusive<ASTExpressionList>();
                        parts->children.push_back(select_ast);
                        for (const auto * inner : create->targets->getInnerEngines())
                            for (IAST * part : {inner->partition_by, inner->primary_key, inner->order_by, inner->sample_by, inner->ttl_table})
                                if (part)
                                    parts->children.push_back(part->ptr());
                        select_ast = parts;
                    }
        }

        auto add_dependency = [&](const TableReference & candidate)
        {
            std::pair<String, String> resolved{candidate.database, candidate.table};
            if (!candidate.remote_via.empty())
            {
                if (known_tables.contains(resolved) || implicit_inner.contains(resolved))
                    row.unproven_remote_reads.emplace_back(resolved.first, resolved.second, candidate.remote_via);
                return;
            }
            if (resolved.first.empty())
            {
                /// Replay resolves unqualified names under `USE <owner database>`; reject ambiguous rebinding.
                /// Only an object the reference can actually bind to competes for the name.
                String other_databases;
                for (const auto & [db, engines] : table_engines_by_db)
                {
                    auto engine_it = engines.find(resolved.second);
                    if (db == row.database || engine_it == engines.end() || !engineCanBind(candidate.kind, engine_it->second))
                        continue;
                    if (!other_databases.empty())
                        other_databases += ", ";
                    other_databases += backQuoteIfNeed(db);
                }
                /// Present in the owning database AND elsewhere in the dump: the CREATE-time session
                /// could have bound either one, so replaying under `USE <own db>` may silently rebind.
                if (!other_databases.empty()
                    && (known_tables.contains({row.database, resolved.second})
                        || implicit_inner.contains({row.database, resolved.second})))
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot statically resolve the database-less reference {} in {}.{} for --dump-schema: "
                        "it exists in more than one dumped database ({} besides {}), and the session database "
                        "it was created under is not stored with the object",
                        backQuoteIfNeed(resolved.second), backQuoteIfNeed(row.database), backQuoteIfNeed(row.name),
                        other_databases, backQuoteIfNeed(row.database));
                if (!known_tables.contains({row.database, resolved.second})
                    && !implicit_inner.contains({row.database, resolved.second}))
                {
                    /// A name absent everywhere is external; a match in another dumped database is ambiguous.
                    if (other_databases.empty())
                    {
                        /// Record unresolved function references so qualified and unqualified forms warn equally.
                        row.unresolved_references.push_back(resolved.second);
                        return;
                    }
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot statically resolve the database-less reference {} in {}.{} for --dump-schema: "
                        "it resolves against the session database, which is not stored with the object; "
                        "database {} does not contain it, but {} in the dump does",
                        backQuoteIfNeed(resolved.second), backQuoteIfNeed(row.database), backQuoteIfNeed(row.name),
                        backQuoteIfNeed(row.database), other_databases);
                }
                /// The name is in the owning database; also check undumped databases for ambiguity.
                /// If an omitted database has the same table, the create-time session could have
                /// been that database, and replaying under `USE <own db>` would silently rebind.
                String omitted_databases;
                for (const auto & [db, engines] : omitted_tables().by_database)
                {
                    auto engine_it = engines.find(resolved.second);
                    if (db == row.database || engine_it == engines.end() || !engineCanBind(candidate.kind, engine_it->second))
                        continue;
                    if (!omitted_databases.empty())
                        omitted_databases += ", ";
                    omitted_databases += backQuoteIfNeed(db);
                }
                if (!omitted_databases.empty())
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "Cannot statically resolve the database-less reference {} in {}.{} for --dump-schema: "
                        "it exists in the owning database {} but also in omitted database(s) {}; "
                        "the session database it was created under is not stored with the object, "
                        "so replaying under USE {} could silently rebind it",
                        backQuoteIfNeed(resolved.second), backQuoteIfNeed(row.database), backQuoteIfNeed(row.name),
                        backQuoteIfNeed(row.database), omitted_databases, backQuoteIfNeed(row.database));
                /// An unlisted database is one served by an outside service, which holds no dictionary or Join table.
                if (candidate.kind == ReferenceKind::Any && !omitted_tables().unlisted.empty())
                    row.unchecked_references.push_back(backQuoteIfNeed(resolved.second));
                resolved.first = row.database;
            }
            if (resolved != std::pair(row.database, row.name))
                row.loading_dependencies.emplace_back(resolved);
        };

        std::vector<TableReference> references;
        std::vector<String> unproven_unchecked_references;
        const String & session_database = source_database.empty() ? row.database : source_database;
        const auto visit = [&](const IAST & node, bool in_table_expression, const EvalQuery * eval_query)
        {
            /// The server qualifies the tables a stored query names, but not the ones in the query `eval` generates or a
            /// dictionary source runs: those resolve against the session database like a database-less name, unless a `WITH`
            /// subquery in scope has the name.
            if (const auto * table_id = node.as<ASTTableIdentifier>())
            {
                if (!table_id->getDatabaseName().empty())
                    references.push_back({table_id->getDatabaseName(), table_id->shortName()});
                else if (eval_query && !eval_query->cte_reads.contains(&node))
                    references.push_back({"", table_id->shortName()});
            }
            /// A bare name after `IN` there is read as a column or an alias first, so it counts only when it names a table
            /// of the session database, which replay resolves it against.
            if (const auto * function = node.as<ASTFunction>(); eval_query && function && functionIsInOrGlobalInOperator(function->name)
                && function->arguments && function->arguments->children.size() == 2)
                if (const auto * identifier = function->arguments->children[1]->as<ASTIdentifier>(); identifier && !identifier->compound()
                    && !eval_query->cte_reads.contains(identifier) && known_tables.contains({session_database, identifier->name()}))
                    references.push_back({"", identifier->name()});
            /// A parameterized view is called like a table function, by its `[db.]name`, which the analyzer splits at the dot.
            const auto * table_expression = node.as<ASTTableExpression>();
            if (const auto * call = table_expression && table_expression->table_function
                    ? table_expression->table_function->as<ASTFunction>() : nullptr;
                call && !TableFunctionFactory::instance().isTableFunctionName(call->name))
            {
                const size_t dot = call->name.find('.');
                if (dot == String::npos)
                {
                    /// The server stores the name as written, and replay resolves it in the session database.
                    if (known_tables.contains({session_database, call->name}))
                        references.push_back({"", call->name});
                }
                else if (call->name.find('.', dot + 1) == String::npos)
                    references.push_back({call->name.substr(0, dot), call->name.substr(dot + 1)});
            }
            collectFunctionArgumentReferences(node, clusters, references, /* constant_keys= */ !in_table_expression);
            collectMergeAndLoopReferences(
                node, all_table_names_by_db, undumped_databases, omitted_tables, row.database,
                clusters.context, references, unproven_source.empty() ? row.unchecked_references : unproven_unchecked_references);
        };
        /// A dictionary source query is scoped like the query `eval` generates.
        EvalQuery source_scope;
        if (!source_database.empty())
        {
            source_scope.ast = select_ast;
            std::vector<WithScope> scopes;
            collectWithSubqueryReads(
                *select_ast, scopes, clusters.context->getSettingsRef()[Setting::enable_global_with_statement], source_scope.cte_reads);
        }
        const EvalQuery * scope = source_scope.ast ? &source_scope : nullptr;
        if (unproven_source.empty())
            visitLocalAST(select_ast.get(), clusters, {row.database, row.name}, visit, false, scope);
        else
        {
            try
            {
                visitLocalAST(select_ast.get(), clusters, {row.database, row.name}, visit, false, scope);
            }
            catch (const Exception &) // NOLINT(bugprone-empty-catch)
            {
                /// The source reads as remote, so a target the dump cannot name is skipped, not refused.
            }
            for (auto & candidate : references)
                candidate.remote_via = unproven_source;
        }
        /// A structure is stored as written, so replay resolves a database-less name in it under `USE` of the table's database.
        const size_t structure_references = references.size();
        for (const auto & structure : structures)
            visitLocalAST(structure.get(), clusters, {row.database, row.name}, visit);
        for (size_t i = structure_references; i < references.size(); ++i)
            if (references[i].database.empty())
                references[i].database = row.database;
        if (!source_database.empty())
            for (auto & candidate : references)
                if (candidate.database.empty())
                    candidate.database = source_database;
        for (const auto & candidate : references)
            add_dependency(candidate);
    }

    /// A row that is not emitted, such as an `Overlay` alias, may stand for a UUID-named helper: an emitted reader of it
    /// names that UUID too.
    std::map<std::pair<String, String>, std::pair<String, String>> uuid_aliases;
    for (const auto & row : rows)
        if (database_info.at(row.database).is_external)
            for (const auto & dependency : row.loading_dependencies)
                if (auto it = inner_owner.find(dependency); it != inner_owner.end() && it->second.uuid_named)
                    uuid_aliases[{row.database, row.name}] = it->second.owner;

    /// An omitted helper is created by its owner, so the owner needs what the helper reads at CREATE.
    for (const auto & row : rows)
        if (auto it = inner_owner.find({row.database, row.name}); it != inner_owner.end() && implicit_inner.contains(it->first))
            if (auto owner = rows_by_name.find(it->second.owner); owner != rows_by_name.end() && owner->second != &row)
                for (const auto & dependency : row.loading_dependencies)
                    owner->second->loading_dependencies.push_back(dependency);

    const auto function_context = makeFunctionFlagsContext(clusters.context);

    std::vector<TableInfo> tables;
    for (auto & row : rows)
    {
        if (implicit_inner.contains({row.database, row.name}))
            continue;

        const bool emit = !database_info.at(row.database).is_external;
        /// Empty emitted CREATE text means concurrent deletion or unreadable catalog metadata.
        if (emit && row.create_query.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot dump {}.{} for --dump-schema: the server returned an empty CREATE for it, "
                "which happens when the table is being dropped concurrently or its metadata cannot "
                "be read. Re-run the dump",
                backQuoteIfNeed(row.database), backQuoteIfNeed(row.name));

        TableInfo table;
        table.database = row.database;
        table.name = row.name;
        table.create_query = std::move(row.create_query);
        table.emit = emit;
        table.dependencies = std::move(row.loading_dependencies);
        table.unresolved_references = std::move(row.unresolved_references);
        table.unchecked_references = std::move(row.unchecked_references);
        table.unproven_remote_reads = std::move(row.unproven_remote_reads);
        table.named_collections = std::move(row.named_collections);
        if (emit)
            prepareCreateForReplay(table, row.engine, function_context);
        auto refuse_uuid_reference = [&](const std::pair<String, String> & dependency, const std::pair<String, String> & owner)
        {
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot dump {}.{} for --dump-schema: it references {}.{}, the generated inner storage of {}.{}, "
                "and that name embeds a UUID which will not match the object recreated on replay. "
                "Reference the owning object instead",
                backQuoteIfNeed(row.database), backQuoteIfNeed(row.name),
                backQuoteIfNeed(dependency.first), backQuoteIfNeed(dependency.second),
                backQuoteIfNeed(owner.first), backQuoteIfNeed(owner.second));
        };
        /// A dependency on an omitted helper table is remapped onto the owning object - which is what
        /// creates the helper on replay - so the edge survives instead of dangling on a skipped row.
        for (auto & dependency : table.dependencies)
        {
            auto it = inner_owner.find(dependency);
            if (it == inner_owner.end())
            {
                if (auto alias = uuid_aliases.find(dependency); emit && alias != uuid_aliases.end())
                    refuse_uuid_reference(dependency, alias->second);
                continue;
            }
            /// A row that is not emitted is only a graph node, and nothing on replay names the UUID through it.
            if (emit && it->second.uuid_named && it->second.owner != std::pair(row.database, row.name))
                refuse_uuid_reference(dependency, it->second.owner);
            dependency = it->second.owner;
        }
        tables.push_back(std::move(table));
    }
    return tables;
}

/// Fetches and resolves every dumpable table in `databases`; see `resolveTables`. `undumped_databases`
/// are the server's other databases, which a `merge(REGEXP(...), ...)` can still reach. `probed_tables`
/// receives every table of `databases` as fetched, for deciding which stored queries can be probed.
std::vector<TableInfo> fetchTables(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    ContextPtr context,
    const NamedCollectionsReader & named_collections,
    const std::vector<String> & databases,
    const std::set<String> & undumped_databases,
    const std::map<String, String> & database_queries,
    const std::map<String, DatabaseInfo> & database_info,
    std::map<String, NamedCollectionDependencies> & database_named_collections,
    std::set<String> & unlisted_databases,
    ProbedTables & probed_tables)
{
    ClusterLocality clusters;
    clusters.context = context;
    /// Most schemas need no cluster metadata, and reading system.clusters requires a separate grant.
    clusters.names = [&, cached = std::optional<ClusterNames>{}]() mutable -> const ClusterNames &
    {
        if (!cached)
        {
            cached.emplace();
            for (auto & name : fetchStringColumn(
                     connection, timeouts, client_info, "SELECT DISTINCT cluster FROM system.clusters", context->getSettingsRef()))
                cached->known.insert(std::move(name));
            for (auto & name : fetchStringColumn(
                     connection, timeouts, client_info, "SELECT DISTINCT cluster FROM system.clusters WHERE is_local", context->getSettingsRef()))
                cached->local.insert(std::move(name));
        }
        return *cached;
    };
    clusters.tcp_port = parse<UInt16>(
        fetchStringColumn(connection, timeouts, client_info, "SELECT toString(tcpPort())", context->getSettingsRef()).at(0));
    clusters.tcp_port_secure = [&, cached = std::optional<UInt16>{}]() mutable
    {
        if (!cached)
        {
            try
            {
                cached = parse<UInt16>(fetchStringColumn(connection, timeouts, client_info,
                    "SELECT toString(getServerPort('tcp_port_secure'))", context->getSettingsRef()).at(0));
            }
            catch (const Exception & e)
            {
                /// No secure port configured: `remoteSecure` then defaults to the well-known one.
                if (e.code() != ErrorCodes::CLUSTER_DOESNT_EXIST)
                    throw;
                cached = DBMS_DEFAULT_SECURE_PORT;
            }
        }
        return *cached;
    };
    clusters.treat_local_port_as_remote = context->getApplicationType() == Context::ApplicationType::LOCAL;
    /// The caller's reader keeps one copy of the collections for the whole dump.
    clusters.named_collections = [&named_collections]() -> const NamedCollectionMap & { return named_collections(); };
    /// Macro metadata is needed only when a cluster name actually contains a placeholder.
    clusters.macros = [&, cached = std::optional<std::map<String, String>>{}]() mutable -> const std::map<String, String> &
    {
        if (!cached)
        {
            cached.emplace();
            auto names = fetchStringColumn(
                connection, timeouts, client_info, "SELECT macro FROM system.macros ORDER BY macro", context->getSettingsRef());
            auto values = fetchStringColumn(
                connection, timeouts, client_info, "SELECT substitution FROM system.macros ORDER BY macro", context->getSettingsRef());
            if (names.size() == values.size())
                for (size_t i = 0; i < names.size(); ++i)
                    cached->emplace(std::move(names[i]), std::move(values[i]));
        }
        return *cached;
    };
    /// Local hostnames and cluster replica addresses, queried lazily on first remote* check.
    /// A failure refuses the dump: without these names a same-server address would pass for a remote one.
    clusters.local_hostnames = [&, cached = std::optional<std::set<String>>{}]() mutable -> const std::set<String> &
    {
        if (!cached)
        {
            cached.emplace();
            auto add_hosts = [&](const String & query)
            {
                for (auto & host : fetchStringColumn(connection, timeouts, client_info, query, context->getSettingsRef()))
                    if (!host.empty())
                        cached->insert(std::move(host));
            };
            add_hosts("SELECT hostName() UNION DISTINCT SELECT fqdn()");
            try
            {
                add_hosts("SELECT host_name FROM system.clusters WHERE is_local "
                          "UNION DISTINCT SELECT host_address FROM system.clusters WHERE is_local");
            }
            catch (const Exception & e)
            {
                /// Without a grant on system.clusters, an address only a cluster could show local stays unknown.
                if (e.code() != ErrorCodes::ACCESS_DENIED)
                    throw;
            }
        }
        return *cached;
    };
    clusters.server_defaults = [&, cached = std::optional<ServerDefaults>{}]() mutable -> const ServerDefaults &
    {
        if (!cached)
        {
            const auto values = fetchStringColumn(connection, timeouts, client_info,
                "SELECT value FROM system.server_settings WHERE name IN ('default_database', 'dictionaries_lazy_load') ORDER BY name",
                context->getSettingsRef());
            cached = ServerDefaults{.database = values.at(0), .dictionaries_lazy_load = values.at(1) != "0"};
            /// clickhouse-local starts its sessions in the `--database` one, which the server setting does not show.
            if (context->getApplicationType() == Context::ApplicationType::LOCAL)
                cached->database = context->getGlobalContext()->getCurrentDatabase();
        }
        return *cached;
    };

    /// Fetch table names from undumped databases so unqualified references and empty-database
    /// merge() calls can be checked for ambiguity against them, not just against dumped databases.
    /// A predefined database is never dumped and exists wherever the dump is replayed, so a
    /// namesake there never competes for a database-less reference's binding.
    std::set<String> undumped_databases_to_scan;
    for (const auto & db : undumped_databases)
        if (!DatabaseCatalog::isPredefinedDatabase(db))
            undumped_databases_to_scan.insert(db);

    /// Listed on first need only: most dumps have no database-less reference to check.
    /// An external database is never listed: its tables live in an outside service (a remote server, MySQL,
    /// PostgreSQL, a catalog), and the dump must not contact one it was not asked to dump. Its tables stay
    /// unknown, and the references they could compete for are reported instead of checked.
    std::optional<OmittedTables> omitted;
    const OmittedTablesGetter omitted_tables = [&]() -> const OmittedTables &
    {
        if (omitted)
            return *omitted;
        OmittedTables scanned;
        String plain_list;
        for (const auto & db : undumped_databases_to_scan)
        {
            auto it = database_info.find(db);
            if (it != database_info.end() && it->second.is_external)
                scanned.unlisted.insert(db);
            else
                plain_list += (plain_list.empty() ? "" : ", ") + quoteString(db);
        }
        if (!plain_list.empty())
            executeQuery(connection, timeouts, client_info,
                "SELECT database, name, engine FROM system.tables WHERE database IN (" + plain_list + ") AND NOT is_temporary",
                [&](const Block & block)
                {
                    if (block.empty())
                        return;
                    const Block full = unwrapColumns(block);
                    const auto & db_col = typeid_cast<const ColumnString &>(*full.getByPosition(0).column);
                    const auto & name_col = typeid_cast<const ColumnString &>(*full.getByPosition(1).column);
                    const auto & engine_col = typeid_cast<const ColumnString &>(*full.getByPosition(2).column);
                    for (size_t i = 0; i < db_col.size(); ++i)
                        scanned.by_database[db_col[i].safeGet<String>()].emplace(
                            name_col[i].safeGet<String>(), engine_col[i].safeGet<String>());
                }, context->getSettingsRef());
        return omitted.emplace(std::move(scanned));
    };

    /// A database engine carries a collection the same way a table engine does.
    for (const auto & [db, create_query] : database_queries)
        database_named_collections.emplace(db, namedCollectionsOfCreate(create_query, clusters));

    auto rows = fetchRawRows(connection, timeouts, client_info, databases, context->getSettingsRef());
    for (const auto & row : rows)
        probed_tables[{row.database, row.name}] = {row.engine, row.create_query, {row.target_database, row.target_table}};
    auto tables = resolveTables(
        std::move(rows),
        clusters,
        undumped_databases,
        omitted_tables,
        database_queries,
        database_info);
    if (omitted)
        unlisted_databases = omitted->unlisted;
    return tables;
}

/// Warns when stored CREATE statements contain masked credentials.
void reportMaskedSecrets(
    const std::vector<TableInfo> & tables, const std::map<String, String> & database_queries, std::ostream & err)
{
    std::set<std::pair<String, String>> masked;
    for (const auto & table : tables)
        if (table.emit && table.create_query.contains("[HIDDEN]"))
            masked.emplace(table.database, table.name);

    /// `SHOW CREATE DATABASE` is masked by the same path, and a credential lives on the database
    /// itself for the engines that carry one (`PostgreSQL`, `MySQL`, a data lake catalog, ...).
    std::set<String> masked_databases;
    for (const auto & [database, create_query] : database_queries)
        if (create_query.contains("[HIDDEN]"))
            masked_databases.insert(database);

    for (const auto & database : masked_databases)
        err << "Warning: database " << backQuoteIfNeed(database)
            << " has credentials masked as [HIDDEN] in its stored CREATE; replaying this dump would "
               "create it with that literal instead of the real value.\n";

    for (const auto & [database, name] : masked)
        err << "Warning: " << backQuoteIfNeed(database) << "." << backQuoteIfNeed(name)
            << " has credentials masked as [HIDDEN] in its stored CREATE; replaying this dump would "
               "create it with that literal instead of the real value.\n";

    if (!masked.empty() || !masked_databases.empty())
        err << "Warning: re-run with a session allowed to see secrets to dump those objects faithfully.\n";
}

void reportDependenciesOutsideDumpSet(
    const std::vector<TableInfo> & tables,
    const std::map<String, NamedCollectionDependencies> & database_named_collections,
    const std::vector<String> & target_databases,
    const std::set<String> & unlisted_databases,
    std::ostream & err)
{
    std::set<String> dumped_databases(target_databases.begin(), target_databases.end());

    /// A proxy row is never replayed, so what it reads is required by the emitted objects that read through it.
    std::map<std::pair<String, String>, const TableInfo *> proxy_rows;
    for (const auto & table : tables)
        if (!table.emit)
            proxy_rows.emplace(std::pair(table.database, table.name), &table);

    /// A map so the same missing dependency is reported once, in a deterministic order, naming the proxy
    /// it is reached through if any. Predefined databases are skipped: they exist wherever the dump is replayed.
    std::map<std::tuple<String, String, String, String>, std::optional<std::pair<String, String>>> missing;
    for (const auto & table : tables)
    {
        if (!table.emit)
            continue;
        for (const auto & direct : table.dependencies)
        {
            std::set<std::pair<String, String>> visited;
            std::vector<std::pair<String, String>> pending{direct};
            while (!pending.empty())
            {
                auto dependency = pending.back();
                pending.pop_back();
                if (!visited.insert(dependency).second)
                    continue;
                if (auto it = proxy_rows.find(dependency); it != proxy_rows.end())
                    pending.insert(pending.end(), it->second->dependencies.begin(), it->second->dependencies.end());
                else if (!dumped_databases.contains(dependency.first) && !DatabaseCatalog::isPredefinedDatabase(dependency.first))
                {
                    auto [entry, inserted] = missing.try_emplace({table.database, table.name, dependency.first, dependency.second});
                    if (dependency == direct)
                        entry->second.reset();
                    else if (inserted)
                        entry->second = direct;
                }
            }
        }
        /// A refreshable view whose `DEPENDS ON` view is missing is created, but waits for it and never refreshes.
        for (const auto & dependency : table.refresh_dependencies)
            if (!dumped_databases.contains(dependency.first) && !DatabaseCatalog::isPredefinedDatabase(dependency.first))
                missing[{table.database, table.name, dependency.first, dependency.second}].reset();
    }

    /// A user is not in any database either, and replay fails with `UNKNOWN_USER` where the user a view runs as is missing.
    std::set<std::tuple<String, String, String>> definers;
    for (const auto & table : tables)
        if (table.emit && table.definer)
            definers.emplace(table.database, table.name, *table.definer);

    /// A named collection is not in any database, so it is outside every dump set. Its values can
    /// include credentials, which a schema dump must not print, so it is reported rather than emitted.
    std::set<std::tuple<String, String, String>> collections;
    for (const auto & table : tables)
        if (table.emit)
            for (const auto & collection : table.named_collections.confirmed)
                collections.emplace(table.database, table.name, collection);
    std::set<std::tuple<String, String, String>> unconfirmed_collections;
    for (const auto & table : tables)
        if (table.emit)
            for (const auto & collection : table.named_collections.unconfirmed)
                unconfirmed_collections.emplace(table.database, table.name, collection);
    std::set<std::pair<String, String>> database_collections;
    std::set<std::pair<String, String>> unconfirmed_database_collections;
    for (const auto & [database, dependencies] : database_named_collections)
    {
        for (const auto & collection : dependencies.confirmed)
            database_collections.emplace(database, collection);
        for (const auto & collection : dependencies.unconfirmed)
            unconfirmed_database_collections.emplace(database, collection);
    }

    /// The original session database is unknown; replay binds these names to the owner database.
    std::set<std::tuple<String, String, String>> unresolved;
    for (const auto & table : tables)
        if (table.emit)
            for (const auto & reference : table.unresolved_references)
                unresolved.emplace(table.database, table.name, reference);

    for (const auto & [key, through] : missing)
    {
        const auto & [database, name, dependency_database, dependency_name] = key;
        err << "Warning: " << backQuoteIfNeed(database) << "." << backQuoteIfNeed(name) << " depends on "
            << backQuoteIfNeed(dependency_database) << "." << backQuoteIfNeed(dependency_name);
        if (through)
            err << " (through " << backQuoteIfNeed(through->first) << "." << backQuoteIfNeed(through->second) << ")";
        err << ", which is outside the dumped database(s) and will not be created by this dump.\n";
    }

    for (const auto & [database, name, collection] : collections)
        err << "Warning: " << backQuoteIfNeed(database) << "." << backQuoteIfNeed(name) << " depends on named collection "
            << backQuoteIfNeed(collection) << ", which lives on the server rather than in a database and will not be "
            << "created by this dump; its values can include credentials, so the dump does not carry them.\n";

    for (const auto & [database, name, user] : definers)
        err << "Warning: " << backQuoteIfNeed(database) << "." << backQuoteIfNeed(name) << " runs as definer user "
            << backQuoteIfNeed(user) << ", which lives on the server rather than in a database and will not be created by "
            << "this dump.\n";

    for (const auto & table : tables)
        if (table.emit && table.named_collections.unscannable)
            err << "Warning: the stored CREATE of " << backQuoteIfNeed(table.database) << "." << backQuoteIfNeed(table.name)
                << " could not be parsed here, so it was not checked for named collections, a definer user or an index that "
                << "only ATTACH accepts; it is dumped as it is stored.\n";

    for (const auto & [database, name, collection] : unconfirmed_collections)
        err << "Warning: " << backQuoteIfNeed(database) << "." << backQuoteIfNeed(name) << " may depend on named collection "
            << backQuoteIfNeed(collection) << ", but this session cannot see that name in system.named_collections; "
            << "the collection is not included in this dump.\n";

    for (const auto & [database, collection] : database_collections)
        err << "Warning: database " << backQuoteIfNeed(database) << " depends on named collection "
            << backQuoteIfNeed(collection) << ", which lives on the server rather than in a database and will not be "
            << "created by this dump; its values can include credentials, so the dump does not carry them.\n";

    for (const auto & [database, dependencies] : database_named_collections)
        if (dependencies.unscannable)
            err << "Warning: the stored CREATE of database " << backQuoteIfNeed(database)
                << " could not be parsed here, so it was not checked for named collections; it is dumped as it is stored.\n";

    for (const auto & [database, collection] : unconfirmed_database_collections)
        err << "Warning: database " << backQuoteIfNeed(database) << " may depend on named collection " << backQuoteIfNeed(collection)
            << ", but this session cannot see that name in system.named_collections; "
            << "the collection is not included in this dump.\n";

    for (const auto & [database, name, reference] : unresolved)
        err << "Warning: " << backQuoteIfNeed(database) << "." << backQuoteIfNeed(name) << " references "
            << backQuoteIfNeed(reference) << " without a database; no dumped database contains it, and on replay it "
            << "will resolve against " << backQuoteIfNeed(database) << ", which does not contain it either.\n";

    String unlisted;
    for (const auto & database : unlisted_databases)
        unlisted += (unlisted.empty() ? "" : ", ") + backQuoteIfNeed(database);
    std::set<std::tuple<String, String, String>> unchecked;
    for (const auto & table : tables)
        if (table.emit)
            for (const auto & reference : table.unchecked_references)
                unchecked.emplace(table.database, table.name, reference);
    for (const auto & [database, name, reference] : unchecked)
        err << "Warning: " << backQuoteIfNeed(database) << "." << backQuoteIfNeed(name) << " references " << reference
            << " without a database, and the tables of omitted external database(s) " << unlisted
            << " are not listed to rule out the same name there; if one has it, the object may have been created "
            << "reading that one, while replay reads the one in " << backQuoteIfNeed(database) << ".\n";

    /// A proxy row is listed too: readers through it would also need the table first.
    std::set<std::tuple<String, String, String, String, String>> unproven;
    for (const auto & table : tables)
        for (const auto & [database, name, call] : table.unproven_remote_reads)
            unproven.emplace(table.database, table.name, database, name, call);
    for (const auto & [database, name, read_database, read_name, call] : unproven)
        err << "Warning: " << backQuoteIfNeed(database) << "." << backQuoteIfNeed(name) << " reads " << backQuoteIfNeed(read_database)
            << "." << backQuoteIfNeed(read_name) << ", which is in this dump, through " << call
            << ", and the server's metadata does not show that address to be this server, so the dump treats it as another "
            << "server and does not order the reader after it.\n";

    if (!missing.empty() || !unresolved.empty() || !collections.empty() || !database_collections.empty() || !unconfirmed_collections.empty()
        || !unconfirmed_database_collections.empty() || !definers.empty())
        err << "Warning: replaying this dump into a fresh instance requires those objects to already exist.\n";
}

/// Orders tables with `TablesDependencyGraph`; ties are broken by `(database, name)`.
std::vector<size_t> orderTablesByDependencies(const std::vector<TableInfo> & tables)
{
    std::map<std::pair<String, String>, size_t> index_by_key;
    for (size_t i = 0; i < tables.size(); ++i)
        index_by_key[{tables[i].database, tables[i].name}] = i;

    TablesDependencyGraph graph("--dump-schema");
    for (const auto & table : tables)
    {
        StorageID table_id(table.database, table.name);
        std::vector<StorageID> dependency_ids;
        for (const auto & dependency : table.dependencies)
            if (dependency != std::pair(table.database, table.name) && index_by_key.contains(dependency))
                dependency_ids.emplace_back(dependency.first, dependency.second);

        graph.addDependencies(table_id, dependency_ids);
    }

    graph.checkNoCyclicDependencies();

    std::vector<size_t> order;
    order.reserve(tables.size());
    for (auto & level : graph.getTablesSplitByDependencyLevel())
    {
        std::sort(level.begin(), level.end(), [](const StorageID & a, const StorageID & b)
        {
            return std::tie(a.database_name, a.table_name) < std::tie(b.database_name, b.table_name);
        });
        for (const auto & storage_id : level)
            order.push_back(index_by_key.at({storage_id.database_name, storage_id.table_name}));
    }

    return order;
}

/// Orders `target_databases` by cross-database table dependency and by the databases each one needs at CREATE, for
/// `--dump-schema-dir` file replay order. Returns `std::nullopt` on a database-level cycle (distinct from a table-level one).
std::optional<std::vector<String>> orderDatabasesByDependencies(
    const std::vector<String> & target_databases,
    const std::vector<TableInfo> & tables,
    const std::map<String, std::set<String>> & database_prerequisites)
{
    std::set<String> db_set(target_databases.begin(), target_databases.end());

    std::map<String, std::set<String>> depends_on;
    for (const auto & db : target_databases)
        depends_on[db]; /// every database gets an entry, even with no dependencies
    for (const auto & [db, prerequisites] : database_prerequisites)
        for (const auto & prerequisite : prerequisites)
            if (db_set.contains(db) && db_set.contains(prerequisite) && prerequisite != db)
                depends_on[db].insert(prerequisite);

    /// A proxy row is not emitted, so its readers must also wait for the source it reads.
    std::map<std::pair<String, String>, const TableInfo *> proxy_rows;
    for (const auto & table : tables)
        if (!table.emit)
            proxy_rows.emplace(std::pair(table.database, table.name), &table);

    for (const auto & table : tables)
    {
        if (!table.emit)
            continue;
        auto add_dependency = [&](const String & database)
        {
            if (database != table.database && db_set.contains(database))
                depends_on[table.database].insert(database);
        };
        /// A proxy can read through another proxy, so follow the chain to the real source.
        std::set<std::pair<String, String>> visited;
        auto pending = table.dependencies;
        while (!pending.empty())
        {
            auto dependency = pending.back();
            pending.pop_back();
            if (!visited.insert(dependency).second)
                continue;
            add_dependency(dependency.first);
            if (auto it = proxy_rows.find(dependency); it != proxy_rows.end())
                pending.insert(pending.end(), it->second->dependencies.begin(), it->second->dependencies.end());
        }
    }

    std::map<String, size_t> remaining_dependencies;
    std::map<String, std::vector<String>> dependents;
    for (const auto & [db, deps] : depends_on)
    {
        remaining_dependencies[db] = deps.size();
        for (const auto & dep : deps)
            dependents[dep].push_back(db);
    }

    std::set<String> ready;
    for (const auto & [db, count] : remaining_dependencies)
        if (count == 0)
            ready.insert(db);

    std::vector<String> order;
    order.reserve(target_databases.size());
    while (!ready.empty())
    {
        String db = *ready.begin();
        ready.erase(ready.begin());
        order.push_back(db);

        for (const auto & dependent : dependents[db])
            if (--remaining_dependencies.at(dependent) == 0)
                ready.insert(dependent);
    }

    if (order.size() != target_databases.size())
        return std::nullopt;
    return order;
}

/// Replay gates detected from parsed CREATE statements rather than text substrings.
struct ReplayGateNeeds
{
    bool explicit_uuid = false;
    bool replicated_engine_arguments = false;
    bool non_replicated_table = false; /// a table that stores data on disk without replication, in a maybe-Replicated database
    bool materialized_view = false;
    bool parse_failed = false; /// a statement did not parse, so the gates it might need are unknown
    bool analyzer_group_by = false; /// a GROUP BY or window PARTITION BY in analyzed text
    bool analyzer_order_by = false; /// an ORDER BY or window ORDER BY in analyzed text
    bool analyzer_subquery = false; /// a subquery in analyzed text, which may be correlated
    bool analyzer_lateral = false; /// a LATERAL join in analyzed text
    bool ordinary_database = false;
    bool materialized_postgresql_database = false;
    bool materialized_postgresql_table = false;
    bool time_series_table = false;
    bool kafka_keeper_offsets = false;
    bool nullable_tuple_type = false;
    bool unique_key = false;
    bool data_lake_catalog_database = false;
    bool ytsaurus_table = false;
    bool paimon_table = false;
    bool delta_lake_table = false;
    bool archive_path = false; /// a table engine or table function argument that names a file inside an archive (`a.tar :: f.csv`)
    bool nested_column = false; /// a column of type `Nested`, which CREATE flattens unless `flatten_nested = 0`
    bool column_declaration = false; /// a column, which CREATE makes `Nullable` when `data_type_default_nullable = 1`

    /// Carriers of the shared gates, `parse_failed` keeps all of them.
    bool funnel_functions = false;
    bool nlp_functions = false;
    bool fuzz_query_functions = false;
    bool error_prone_window_functions = false;
    bool hyperscan_functions = false;
    bool time_series_aggregate_functions = false;
    bool ytsaurus_table_function = false;
    bool eval_table_function = false;
    bool ytsaurus_dictionary_source = false;
    bool low_cardinality_type = false;
    bool fixed_string_type = false;
    bool variant_type = false;
    bool time_type = false;
    bool suspicious_codecs = false;
    bool deprecated_merge_tree_syntax = false;
    bool suspicious_primary_key = false;
    bool reserved_column_names = false;
    bool suspicious_ttl_expressions = false;
    bool full_text_index = false;
    bool queue_hive_partitioning = false;
    bool url_wildcard = false;
    bool statistics = false;
    bool xgboost = false;
    bool ipcrypt_functions = false;
    bool subcolumn_codecs = false; /// a `CODEC name (...)` declaration for a subcolumn
    bool elasticsearch = false; /// the `Elasticsearch` table engine, or the `elasticsearch` table function where CREATE reads it
    bool client_http_header_function = false;
    bool introspection_functions = false;
    bool nonconst_timezone_argument = false; /// a time zone argument that is not a literal, where only a constant is allowed
    bool throw_if_error_code = false; /// `throwIf` with an error code argument
    bool rank_arguments = false; /// `rank` or `dense_rank` with arguments
    bool streaming_query = false; /// a table expression read with `STREAM`
    bool shuffle_query = false; /// a SELECT with `SHUFFLE`
    bool executed_join = false; /// a JOIN in a query that CREATE runs, such as a constraint's scalar subquery
    bool kafka_consumers_over_limit = false; /// `kafka_num_consumers` may be above the per-server limit
    bool dynamic_disk_from_env = false;
    bool dynamic_disk_from_zk = false;
    bool dynamic_disk_include = false;
    bool iceberg_geo_types = false; /// an Iceberg table with a `Geometry` column, which its metadata holds as a geo field
    std::set<String> codec_gates; /// `enable_<family>_codec` of the codecs the statements name
    std::set<String> data_lake_catalog_gates; /// gates of the known `catalog_type`s; `data_lake_catalog_database` keeps all
};

/// The engines `database_replicated_allow_only_replicated_engine` rejects in a `Replicated` database. Older servers also
/// reject `Distributed`, newer ones every `File` table except one over a file descriptor; both are kept.
bool storesDataOnDiskWithoutReplication(const ASTFunction & engine)
{
    if (equalsCaseInsensitive(engine.name, "File"))
    {
        if (!engine.arguments || engine.arguments->children.size() < 2)
            return true;
        const auto & source = engine.arguments->children[1];
        const auto * literal = source->as<ASTLiteral>();
        return !source->as<ASTIdentifier>()
            && !(literal && (literal->value.getType() == Field::Types::Int64 || literal->value.getType() == Field::Types::UInt64));
    }
    if (startsWithCaseInsensitive(engine.name, "Replicated"))
        return false;
    static const std::set<std::string_view> names
        = {"Log", "TinyLog", "StripeLog", "Set", "Join", "EmbeddedRocksDB", "Distributed", "Remote", "RemoteSecure"};
    return endsWithCaseInsensitive(engine.name, "MergeTree")
        || std::ranges::any_of(names, [&](std::string_view name) { return equalsCaseInsensitive(engine.name, name); });
}

/// Kafka reads its Keeper-offsets gate only when `kafka_keeper_path` or `kafka_replica_name` is set,
/// in SETTINGS or by a named collection, so any non-literal engine argument keeps the gate.
bool kafkaMayStoreOffsetsInKeeper(const ASTStorage & storage)
{
    if (storage.engine->arguments)
        for (const auto & argument : storage.engine->arguments->children)
            if (!argument->as<ASTLiteral>())
                return true;
    if (storage.settings)
        for (const auto & change : storage.settings->changes)
            if (change.name == "kafka_keeper_path" || change.name == "kafka_replica_name")
                return true;
    return false;
}

/// A fresh Kafka table may have as many consumers as the server has CPU cores, or 16 on a smaller server, unless
/// `kafka_disable_num_consumers_limit` is set. The count is the seventh engine argument or a SETTING, and a named
/// collection or a computed argument may set it too.
bool kafkaMayExceedConsumerLimit(const ASTStorage & storage)
{
    constexpr UInt64 limit_on_any_server = 16;
    const auto may_exceed = [&](const Field & value)
    {
        return value.getType() != Field::Types::UInt64 || value.safeGet<UInt64>() > limit_on_any_server;
    };
    if (storage.engine->arguments)
    {
        const auto & arguments = storage.engine->arguments->children;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            const auto * literal = arguments[i]->as<ASTLiteral>();
            if (!literal || (i == 6 && may_exceed(literal->value)))
                return true;
        }
    }
    if (storage.settings)
        for (const auto & change : storage.settings->changes)
            if (change.name == "kafka_num_consumers" && may_exceed(change.value))
                return true;
    return false;
}

/// A `disk = disk(...)` SETTING reads `dynamic_disk_allow_include` for an `include` key, and `dynamic_disk_allow_from_env`
/// or `dynamic_disk_allow_from_zk` for a value that starts with `from_env` or `from_zk` (`getDiskConfigurationFromAST`).
void addDynamicDiskGateNeeds(const ASTSetQuery & settings, ReplayGateNeeds & needs)
{
    for (const auto & change : settings.changes)
    {
        CustomType custom;
        if (change.name != "disk" || !change.value.tryGet<CustomType>(custom)
            || std::string_view(custom.getTypeName()) != FieldFromASTImpl::name)
            continue;
        forEachNode(*dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast, [&](const IAST & node)
        {
            const auto * function = node.as<ASTFunction>();
            if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2)
                return;
            const auto & key = function->arguments->children[0];
            const auto & value = function->arguments->children[1];
            if (const auto * identifier = key->as<ASTIdentifier>(); identifier && identifier->name() == "include")
                needs.dynamic_disk_include = true;
            /// An identifier value is read as its name.
            String text;
            if (const auto * literal = value->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
                text = literal->value.safeGet<String>();
            else if (const auto * identifier = value->as<ASTIdentifier>())
                text = identifier->name();
            needs.dynamic_disk_from_env |= text.starts_with("from_env");
            needs.dynamic_disk_from_zk |= text.starts_with("from_zk");
        });
    }
}

/// Whether a call passes a time zone that is not a literal to a function that takes only a constant one unless
/// `allow_nonconst_timezone_arguments` is set. A constant expression is over-approximated as not constant.
bool hasNonConstantTimeZoneArgument(const ASTFunction & function)
{
    static const std::vector<std::pair<std::string_view, size_t>> time_zone_positions = {
        {"now", 0}, {"current_timestamp", 0}, {"localtimestamp", 0}, {"nowInBlock", 0},
        {"toTimeZone", 1}, {"toTimezone", 1}, {"now64", 1},
        {"fromUnixTimestamp64Second", 1}, {"fromUnixTimestamp64Milli", 1}, {"fromUnixTimestamp64Micro", 1},
        {"fromUnixTimestamp64Nano", 1},
        {"snowflakeIDToDateTime", 2}, {"snowflakeIDToDateTime64", 2},
    };
    if (!function.arguments)
        return false;
    const auto & arguments = function.arguments->children;
    for (const auto & [name, position] : time_zone_positions)
        if (equalsCaseInsensitive(function.name, name))
            return position < arguments.size() && !arguments[position]->as<ASTLiteral>();
    return false;
}

/// The column or subcolumn a `CODEC name (...)` declaration of a column list names. `SHOW CREATE` prints the name
/// first, before the codecs in brackets. The declaration is read through `IAST` (its id is `CodecDeclaration`), so this
/// builds against servers with and without that syntax.
std::optional<String> codecDeclarationName(const IAST & declaration)
{
    const String text = declaration.formatWithSecretsOneLine();
    Tokens tokens(text.data(), text.data() + text.size());
    IParser::Pos pos(tokens, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    ASTPtr name;
    Expected expected;
    if (!ParserCompoundIdentifier().parse(pos, name, expected) || !name->as<ASTIdentifier>())
        return std::nullopt;
    return name->as<ASTIdentifier &>().name();
}

/// Whether the lowercase `text` has `token` starting at an identifier boundary, and ending at one unless `prefix`.
bool hasToken(std::string_view text, std::string_view token, bool prefix = false)
{
    for (size_t pos = text.find(token); pos != std::string_view::npos; pos = text.find(token, pos + 1))
    {
        if (pos > 0 && isWordCharASCII(text[pos - 1]))
            continue;
        const size_t end = pos + token.size();
        if (prefix || end == text.size() || !isWordCharASCII(text[end]))
            return true;
    }
    return false;
}

/// A `timeSeries*` aggregate function; the bare `TimeSeries` engine name does not match.
bool hasTimeSeriesFunction(std::string_view text)
{
    constexpr std::string_view token = "timeseries";
    for (size_t pos = text.find(token); pos != std::string_view::npos; pos = text.find(token, pos + 1))
    {
        const size_t end = pos + token.size();
        if ((pos == 0 || !isWordCharASCII(text[pos - 1])) && end < text.size() && isAlphaASCII(text[end]))
            return true;
    }
    return false;
}

/// The queue engines read `use_hive_partitioning` from SETTINGS, or from a named collection.
bool queueMayUseHivePartitioning(const ASTStorage & storage)
{
    if (storage.engine->arguments && !storage.engine->arguments->children.empty()
        && !storage.engine->arguments->children.front()->as<ASTLiteral>())
        return true;
    if (storage.settings)
        for (const auto & change : storage.settings->changes)
        {
            std::string_view name = change.name;
            if (name.starts_with("s3queue_"))
                name.remove_prefix(std::string_view("s3queue_").size());
            if (name == "use_hive_partitioning")
                return true;
        }
    return false;
}

/// `url`, `urlCluster` and `ENGINE = URL` list index pages only for a URL the server's own predicate accepts;
/// a URL that is not a string literal (a named collection) may be one.
bool urlMayHaveWildcard(const ASTFunction & function_or_engine)
{
    const size_t url_position = equalsCaseInsensitive(function_or_engine.name, "urlCluster") ? 1 : 0;
    if (!function_or_engine.arguments || function_or_engine.arguments->children.size() <= url_position)
        return true;
    const auto * literal = function_or_engine.arguments->children[url_position]->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::String)
        return true;
    return urlPathHasListableGlobs(literal->value.safeGet<String>());
}

/// The `DataLakeCatalog` creator reads only the gate of its `catalog_type`; nullopt when the type is not known here.
std::optional<std::vector<String>> dataLakeCatalogGates(const ASTStorage & storage)
{
    /// A named collection can carry the settings, so only literal arguments can be trusted.
    if (storage.engine->arguments)
        for (const auto & argument : storage.engine->arguments->children)
            if (!argument->as<ASTLiteral>())
                return std::nullopt;
    const Field * type = storage.settings ? storage.settings->changes.tryGet("catalog_type") : nullptr;
    if (!type || type->getType() != Field::Types::String)
        return std::nullopt;
    String name = type->safeGet<String>();
    std::ranges::transform(name, name.begin(), [](unsigned char c) { return std::tolower(c); });
    if (name == "rest" || name == "onelake" || name == "biglake" || name == "horizon" || name == "s3tables" || name == "delta_sharing")
        return std::vector<String>{"allow_database_iceberg", "allow_experimental_database_iceberg"};
    if (name == "glue")
        return std::vector<String>{"allow_database_glue_catalog", "allow_experimental_database_glue_catalog"};
    if (name == "unity")
        return std::vector<String>{"allow_database_unity_catalog", "allow_experimental_database_unity_catalog"};
    if (name == "hive")
        return std::vector<String>{"allow_experimental_database_hms_catalog"};
    if (name == "paimon_rest")
        return std::vector<String>{"allow_experimental_database_paimon_rest_catalog"};
    return std::nullopt;
}

/// Whether `path` names a file inside an archive (`a.tar :: f.csv`). `File` splits it with `splitToArchivePathAndPathInArchive`,
/// `S3` and `URL` with `getURIAndArchivePattern`, which also takes a `::` with spaces around it; either reads
/// `allow_archive_path_syntax` first.
bool isArchivePath(const String & path)
{
    return !splitToArchivePathAndPathInArchive(path).first.empty() || getURIAndArchivePattern(path).second.has_value();
}

/// Whether the table engine or table function `name` builds an `S3` or `URL` configuration, which reads its location from
/// the `url` of a named collection, joined with its `filename` for `S3`, and splits an archive path in it.
bool readsLocationFromNamedCollection(std::string_view name)
{
    static constexpr std::string_view names[] = {
        "url",
        "urlCluster",
        "s3",
        "s3Cluster",
        "S3Queue",
        "gcs",
        "cosn",
        "oss",
        "iceberg",
        "icebergCluster",
        "icebergS3",
        "icebergS3Cluster",
        "deltaLake",
        "deltaLakeCluster",
        "deltaLakeS3",
        "deltaLakeS3Cluster",
        "hudi",
        "hudiCluster",
        "paimon",
        "paimonCluster",
        "paimonS3",
        "paimonS3Cluster",
    };
    return std::ranges::any_of(names, [&](std::string_view n) { return equalsCaseInsensitive(n, name); });
}

/// Whether the location `function` reads from the named collection it names may be inside an archive: the collection's
/// `url` and `filename` with the call's `key = value` overrides applied. A collection the dump session cannot see, or
/// sees masked, may hold one.
bool namedCollectionMayNameArchivePath(const ASTFunction & function, const NamedCollectionsReader & named_collections)
{
    if (!function.arguments || !readsLocationFromNamedCollection(function.name))
        return false;
    const auto & arguments = function.arguments->children;
    const size_t slot = endsWithCaseInsensitive(function.name, "Cluster") ? 1 : 0;
    String name;
    if (arguments.size() <= slot || !tryGetIdentifierNameInto(arguments[slot], name))
        return false;
    const auto & collections = named_collections();
    const auto collection = collections.find(name);
    if (collection == collections.end())
        return true;

    std::map<String, String> values = collection->second;
    for (size_t i = slot + 1; i < arguments.size(); ++i)
    {
        const auto * equals = arguments[i]->as<ASTFunction>();
        if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() != 2)
            continue;
        /// A table engine also reads a key written as a string.
        String key;
        const auto * key_literal = equals->arguments->children[0]->as<ASTLiteral>();
        if (key_literal && key_literal->value.getType() == Field::Types::String)
            key = key_literal->value.safeGet<String>();
        else if (!tryGetIdentifierNameInto(equals->arguments->children[0], key))
            return true;
        if (key != "url" && key != "filename")
            continue;
        const auto * value = equals->arguments->children[1]->as<ASTLiteral>();
        if (!value || value->value.getType() != Field::Types::String)
            return true;
        values[key] = value->value.safeGet<String>();
    }

    const String url = values.contains("url") ? values.at("url") : "";
    const String filename = values.contains("filename") ? values.at("filename") : "";
    if (url == "[HIDDEN]" || filename == "[HIDDEN]")
        return true;
    return isArchivePath(url) || isArchivePath(filename)
        || (!url.empty() && !filename.empty() && isArchivePath((std::filesystem::path(url) / filename).string()));
}

/// Whether the location of `function`, a table function or, with `is_engine`, a table engine, may name a file inside an
/// archive: the path of `File` and `file`, or the URL of the `S3` and `URL` families, in a string or through a named
/// collection, which the dump session reads only if a call names one. Only the location is split, not the other arguments,
/// such as a format or a structure, and not the arguments of other functions, such as the rows of `values`.
bool locationMayNameArchivePath(const ASTFunction & function, bool is_engine, const NamedCollectionsReader & named_collections)
{
    const bool is_file = equalsCaseInsensitive(function.name, "file") || equalsCaseInsensitive(function.name, "fileCluster");
    if (!function.arguments || !(is_file || readsLocationFromNamedCollection(function.name)))
        return false;
    if (namedCollectionMayNameArchivePath(function, named_collections))
        return true;
    /// `File(format, path)` names its path second, and a `*Cluster` function names its cluster first.
    const size_t slot = (is_file && is_engine) || endsWithCaseInsensitive(function.name, "Cluster") ? 1 : 0;
    const auto & arguments = function.arguments->children;
    if (arguments.size() <= slot)
        return false;
    const ASTPtr & location = arguments[slot];
    if (const auto * literal = location->as<ASTLiteral>())
        return literal->value.getType() == Field::Types::String && isArchivePath(literal->value.safeGet<String>());
    /// A named collection is read above. Any other location, which CREATE computes or reads from an alias, may name one.
    String name;
    return !tryGetIdentifierNameInto(location, name) || !readsLocationFromNamedCollection(function.name);
}

/// Whether `carrier`, a table function or, with `is_engine`, a table engine that CREATE parses, or a table function among its
/// arguments, may name a file inside an archive in its location.
bool mayNameArchivePath(const IAST & carrier, bool is_engine, const NamedCollectionsReader & named_collections)
{
    bool found = false;
    forEachNode(carrier, [&](const IAST & node)
    {
        if (const auto * function = node.as<ASTFunction>(); function && !found)
            found = locationMayNameArchivePath(*function, is_engine && &node == &carrier, named_collections);
    });
    return found;
}

/// Table functions without a structure argument, and `values`, which reads one only from a literal: no computed
/// argument of theirs is a structure.
bool tableFunctionTakesNoComputedStructure(std::string_view name)
{
    static constexpr std::string_view names[] = {
        "remote",
        "remoteSecure",
        "cluster",
        "clusterAllReplicas",
        "merge",
        "loop",
        "view",
        "viewIfPermitted",
        "viewExplain",
        "values",
        "numbers",
        "numbers_mt",
        "zeros",
        "zeros_mt",
        "generateSeries",
        "generate_series",
        "primes",
        "mysql",
        "postgresql",
        "jdbc",
        "odbc",
        "sqlite",
        "dictionary",
        "filesystem",
        "traceView",
        "mergeTreeIndex",
        "mergeTreeProjection",
        "mergeTreeTextIndex",
        "mergeTreeAnalyzeIndexes",
        "mergeTreeAnalyzeIndexesUUID",
        "mergeTreeCodecBlockCounts",
        "timeSeriesData",
        "timeSeriesMetrics",
        "timeSeriesTags",
        "timeSeriesSamples",
        "timeSeriesSelector",
        "timeSeriesMetricFamilies",
        "timeSeriesTimeRanges",
        "prometheusQuery",
        "prometheusQueryRange",
    };
    return std::ranges::any_of(names, [&](std::string_view n) { return equalsCaseInsensitive(n, name); });
}

/// The constant the server folds a table-function argument to before reading it as a structure, or nullopt when this
/// client cannot fold it the same way: it reads the session, the server, a table or a file, or calls a function this
/// client does not know.
std::optional<Field> tryFoldStructureArgument(const ASTPtr & argument, const ContextPtr & context)
{
    bool foldable = true;
    forEachNode(*argument, [&foldable](const IAST & node)
    {
        /// A scalar function named like a table function, such as `file`, reads this machine.
        const auto * function = node.as<ASTFunction>();
        if (node.as<ASTSubquery>() || (function && TableFunctionFactory::instance().isTableFunctionName(function->name)))
            foldable = false;
    });
    if (!foldable || dependsOnUnstoredContext(*argument, context))
        return std::nullopt;
    try
    {
        const ASTPtr evaluated = evaluateConstantExpressionAsLiteral(argument->clone(), context);
        if (const auto * literal = evaluated->as<ASTLiteral>())
            return literal->value;
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch)
    {
        /// Not a constant on this client: the caller keeps every type gate.
    }
    return std::nullopt;
}

/// The column lists that a table function may read as its structure, whose defaults its CREATE and every ATTACH analyze: each
/// argument, or value of a `key = value` one, that is a string or folds to one and parses as `parseColumnsListFromString` parses it,
/// and the `structure` of the named collection it names, unless an argument overrides it. A collection this session cannot read,
/// or sees masked, is named in `unreadable_collection` instead.
std::vector<ASTPtr> tableFunctionStructures(
    const ASTFunction & function, const ContextPtr & context, const NamedCollectionsReader & named_collections,
    String * unreadable_collection)
{
    std::vector<ASTPtr> structures;
    auto add = [&](const String & text)
    {
        ParserColumnDeclarationList parser(true, true);
        String error;
        const char * begin = text.data();
        if (ASTPtr columns = tryParseQuery(parser, begin, text.data() + text.size(), error, false, "columns declaration list", false, 0,
                DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, true))
            structures.push_back(std::move(columns));
    };
    const ASTs arguments = function.arguments ? function.arguments->children : ASTs{};
    bool overrides_structure = false;
    for (ASTPtr argument : arguments)
    {
        /// `getKeyValueFromAST` also reads a key written as a string.
        if (const auto * equals = argument->as<ASTFunction>(); equals && equals->name == "equals" && equals->arguments
            && equals->arguments->children.size() == 2)
        {
            String key;
            const auto * key_literal = equals->arguments->children[0]->as<ASTLiteral>();
            if (key_literal && key_literal->value.getType() == Field::Types::String)
                key = key_literal->value.safeGet<String>();
            else if (const auto * key_identifier = equals->arguments->children[0]->as<ASTIdentifier>())
                key = key_identifier->name();
            if (!key.empty())
            {
                overrides_structure |= key == "structure";
                argument = equals->arguments->children[1];
            }
        }
        std::optional<Field> value;
        if (const auto * literal = argument->as<ASTLiteral>())
            value = literal->value;
        else if (argument->as<ASTFunction>())
            value = tryFoldStructureArgument(argument, context);
        if (value && value->getType() == Field::Types::String)
            add(value->safeGet<String>());
    }
    const size_t slot = endsWithCaseInsensitive(function.name, "Cluster") ? 1 : 0;
    String name;
    if (!overrides_structure && tableFunctionUsesNamedCollections(function.name) && !tableFunctionTakesNoComputedStructure(function.name)
        && arguments.size() > slot && tryGetIdentifierNameInto(arguments[slot], name))
    {
        const auto & collections = named_collections();
        const auto collection = collections.find(name);
        const String * structure = nullptr;
        if (collection != collections.end())
            if (const auto it = collection->second.find("structure"); it != collection->second.end())
                structure = &it->second;
        if (collection == collections.end() || (structure && *structure == "[HIDDEN]"))
        {
            if (unreadable_collection)
                *unreadable_collection = name;
        }
        else if (structure)
            add(*structure);
    }
    return structures;
}

/// Lowercase function names and type names of `ast`, without the column, table and database names, so that
/// a gate matched on them is never carried by an object's name.
String nameTokens(
    const IAST & ast, const IAST * skip, bool with_types, const ContextPtr & context, std::vector<ASTPtr> * validated_types = nullptr,
    std::vector<ASTPtr> * structure_columns = nullptr)
{
    String names;
    std::set<const IAST *> table_functions;
    /// `validateDataType` reads strings only as a table-function structure or a CAST target type; other strings are data.
    const auto add_types_in_string = [&](const String & text, bool is_structure)
    {
        try
        {
            ParserColumnDeclarationList structure_parser;
            ParserDataType type_parser;
            IParser & parser = is_structure ? static_cast<IParser &>(structure_parser) : type_parser;
            const ASTPtr parsed = parseQuery(parser, text, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            names += nameTokens(*parsed, nullptr, true, context, validated_types, structure_columns);
            /// CREATE also checks the statistics and codecs that a structure declares, like those of its own columns.
            if (structure_columns && is_structure)
                for (const auto & child : parsed->children)
                    if (child->as<ASTColumnDeclaration>())
                        structure_columns->push_back(child);
            if (validated_types && !is_structure)
                validated_types->push_back(parsed);
            else if (validated_types)
                for (const auto & child : parsed->children)
                    if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType())
                    {
                        /// `InterpreterCreateQuery::getColumnType` validates the type that the `NULL` modifier makes.
                        if (column->null_modifier.value_or(false))
                            validated_types->push_back(makeASTDataType("Nullable", column->getType()->clone()));
                        else
                            validated_types->push_back(column->getType());
                    }
        }
        catch (const Exception &) // NOLINT(bugprone-empty-catch)
        {
        }
    };
    const auto add_types_in_literal = [&](const IAST & node, bool is_structure)
    {
        const auto * literal = node.as<ASTLiteral>();
        if (literal && literal->value.getType() == Field::Types::String)
            add_types_in_string(literal->value.safeGet<String>(), is_structure);
    };
    /// The analyzer reads an identifier argument of a table function as the constant of the alias it names.
    std::multimap<String, ASTPtr> aliases;
    std::function<void(const IAST &)> collect_aliases = [&](const IAST & node)
    {
        for (const auto & child : node.children)
        {
            if (child.get() == skip)
                continue;
            if (String alias = child->tryGetAlias(); !alias.empty())
                aliases.emplace(std::move(alias), child);
            collect_aliases(*child);
        }
    };
    collect_aliases(ast);
    /// Reads a structure argument as the server resolves it before parsing it. One this client cannot resolve keeps
    /// every type gate: an expression is not a type, so `typeGateNeeds` keeps them all for it.
    std::set<const IAST *> resolved_values;
    std::function<void(const ASTPtr &)> add_types_in_value = [&](const ASTPtr & value)
    {
        if (!resolved_values.insert(value.get()).second)
            return;
        if (value->as<ASTLiteral>())
            add_types_in_literal(*value, true);
        else if (const auto * identifier = value->as<ASTIdentifier>())
        {
            /// `evaluateConstantExpressionOrIdentifierAsLiteral` reads a bare identifier as its name.
            add_types_in_string(identifier->name(), true);
            const auto range = aliases.equal_range(identifier->name());
            for (auto it = range.first; it != range.second; ++it)
                add_types_in_value(it->second);
        }
        else if (value->as<ASTFunction>() || value->as<ASTSubquery>())
        {
            if (const auto folded = tryFoldStructureArgument(value, context))
            {
                if (folded->getType() == Field::Types::String)
                    add_types_in_string(folded->safeGet<String>(), true);
            }
            else if (validated_types)
                validated_types->push_back(value);
        }
    };
    /// A local `Remote` table resolves its table-function target at CREATE, and a table created `AS` a table function
    /// resolves it when a reader such as a materialized view is created, so their structures are read like the ones
    /// of a table expression.
    if (const auto * create = ast.as<ASTCreateQuery>())
    {
        if (create->as_table_function)
            table_functions.insert(create->as_table_function);
        std::vector<const ASTStorage *> storages;
        if (create->storage)
            storages.push_back(create->storage);
        if (create->targets)
            for (const auto * inner : create->targets->getInnerEngines())
                storages.push_back(inner);
        for (const auto * storage : storages)
            if (const auto * engine = storage->engine; engine && engine->arguments
                && (equalsCaseInsensitive(engine->name, "Remote") || equalsCaseInsensitive(engine->name, "RemoteSecure")))
                for (const auto & argument : engine->arguments->children)
                    if (const auto * function = argument->as<ASTFunction>();
                        function && TableFunctionFactory::instance().isTableFunctionName(function->name))
                        table_functions.insert(argument.get());
    }
    forEachNode(ast, [&](const IAST & node)
    {
        if (const auto * table_expression = node.as<ASTTableExpression>(); table_expression && table_expression->table_function)
            table_functions.insert(table_expression->table_function.get());
        else if (const auto * function = node.as<ASTFunction>())
        {
            /// A table function such as `fuzzQuery` or `timeSeriesData` reads none of these gates.
            if (table_functions.contains(&node))
            {
                if (function->arguments)
                {
                    /// `values` and `format` also take rows, which are data, and `executable` input queries: only their
                    /// structure argument is one.
                    const auto & args = function->arguments->children;
                    size_t begin = 0;
                    size_t end = args.size();
                    if (equalsCaseInsensitive(function->name, "values"))
                        end = args.size() >= 2 ? 1 : 0;
                    else if (equalsCaseInsensitive(function->name, "format"))
                    {
                        begin = args.size() == 3 ? 1 : 0;
                        end = args.size() == 3 ? 2 : 0;
                    }
                    else if (equalsCaseInsensitive(function->name, "executable"))
                        end = std::min<size_t>(args.size(), 3);
                    const bool reads_computed = !tableFunctionTakesNoComputedStructure(function->name);
                    for (size_t i = begin; i < end; ++i)
                    {
                        const ASTPtr & argument = args[i];
                        const auto * argument_function = argument->as<ASTFunction>();
                        /// The analyzer reads a nested table function as one, as `remote`, `loop` and `viewIfPermitted` take it,
                        /// while `evaluateConstantExpressionOrIdentifierAsLiteral` calls it as a scalar function, which the
                        /// dump does not fold: as an argument that may be a structure, it keeps every type gate.
                        if (argument_function && TableFunctionFactory::instance().isTableFunctionName(argument_function->name))
                            table_functions.insert(argument.get());
                        /// A `key = value` argument overrides a key of a named collection; `headers` and `extra_credentials`
                        /// hold request options.
                        const bool key_value = argument_function && argument_function->name == "equals" && argument_function->arguments
                            && argument_function->arguments->children.size() == 2;
                        const bool request_options = argument_function
                            && (argument_function->name == "headers" || argument_function->name == "extra_credentials");
                        if (argument->as<ASTLiteral>())
                            add_types_in_literal(*argument, true);
                        else if (reads_computed && key_value)
                            add_types_in_value(argument_function->arguments->children[1]);
                        else if (reads_computed && !request_options)
                            add_types_in_value(argument);
                    }
                    /// A named collection can carry the structure, which the statement does not show; the call is not a type.
                    const size_t collection_slot = endsWithCaseInsensitive(function->name, "Cluster") ? 1 : 0;
                    if (reads_computed && validated_types && tableFunctionUsesNamedCollections(function->name)
                        && collection_slot < args.size() && args[collection_slot]->as<ASTIdentifier>())
                        validated_types->push_back(node.clone());
                }
            }
            else
            {
                names += function->name + ' ';
                /// These build the aggregate function their first argument names, with its combinators and parameters, read
                /// like `getAggregateFunctionNameAndParametersArray` does. A name this client cannot fold may be any one, so it
                /// stands for every gated aggregate function that `collectReplayGateNeeds` matches.
                if ((function->name == "arrayReduce" || function->name == "arrayReduceInRanges"
                        || function->name == "initializeAggregation")
                    && function->arguments && !function->arguments->children.empty())
                {
                    const auto folded = tryFoldStructureArgument(function->arguments->children[0], context);
                    if (folded && folded->getType() == Field::Types::String && !folded->safeGet<String>().empty())
                    {
                        const String & aggregate = folded->safeGet<String>();
                        names += (aggregate.back() == ')' ? aggregate.substr(0, aggregate.find('(')) : aggregate) + ' ';
                    }
                    else
                        names += "flameGraph sequenceNextNode timeSeriesGroupArray ";
                }
                const bool cast_or_default = function->name == "accurateCastOrDefault";
                const bool is_cast = equalsCaseInsensitive(function->name, "CAST") || equalsCaseInsensitive(function->name, "_CAST")
                    || function->name == "accurateCast" || function->name == "accurateCastOrNull" || cast_or_default;
                if (is_cast && function->arguments && function->arguments->children.size() >= (cast_or_default ? 2 : 1))
                {
                    /// `accurateCastOrDefault(x, T[, default])` names its type second.
                    const auto & args = function->arguments->children;
                    const auto & target = cast_or_default ? args[1] : args.back();
                    if (target->as<ASTLiteral>())
                        add_types_in_literal(*target, false);
                    else if (validated_types)
                        /// A computed target type is folded only by the server: an unbuildable type keeps every type gate.
                        validated_types->push_back(target);
                }
            }
        }
        else if (const auto * data_type = node.as<ASTDataType>(); data_type && with_types)
        {
            names += data_type->name + ' ';
            /// `AggregateFunction(sum, UInt64)` names its function with a bare identifier.
            if (const auto arguments = data_type->getArguments())
                for (const auto & argument : arguments->children)
                    if (const auto * identifier = argument->as<ASTIdentifier>())
                        names += identifier->name() + ' ';
        }
    }, skip);
    std::ranges::transform(names, names.begin(), [](unsigned char c) { return std::tolower(c); });
    return names;
}

/// Which type gates `validateDataType` reads for a type: each is switched off alone, and is needed when that throws.
/// A type this client cannot build needs all of them.
struct TypeGateNeeds
{
    bool low_cardinality = true;
    bool fixed_string = true;
    bool variant = true;
    bool time = true;
    bool nullable_tuple = true;
};

TypeGateNeeds typeGateNeeds(const ASTPtr & type_ast)
{
    DataTypePtr type;
    try
    {
        type = DataTypeFactory::instance().get(type_ast);
    }
    catch (const Exception &)
    {
        return {};
    }
    const auto fails_without = [&type](bool DataTypeValidationSettings::*gate)
    {
        DataTypeValidationSettings settings;
        settings.*gate = false;
        try
        {
            validateDataType(type, settings);
            return false;
        }
        catch (const Exception &)
        {
            return true;
        }
    };
    return {
        .low_cardinality = fails_without(&DataTypeValidationSettings::allow_suspicious_low_cardinality_types),
        .fixed_string = fails_without(&DataTypeValidationSettings::allow_suspicious_fixed_string_types),
        .variant = fails_without(&DataTypeValidationSettings::allow_suspicious_variant_types),
        .time = fails_without(&DataTypeValidationSettings::enable_time_time64_type),
        .nullable_tuple = fails_without(&DataTypeValidationSettings::enable_nullable_tuple_type),
    };
}

/// The codec gates the codec factory reads for a codec of a column or subcolumn of `type`: each is switched off alone,
/// and is needed when that throws.
std::vector<String> codecGateNeedsForType(const ASTPtr & codec, const DataTypePtr & type, const std::vector<String> & gates)
{
    std::vector<String> needed;
    for (const auto & gate : gates)
    {
        Settings settings;
        for (const auto & other : gates)
            settings.set(other, Field(other != gate));
        try
        {
            CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(codec, type, CodecValidationSettings(settings));
        }
        catch (const Exception &)
        {
            needed.push_back(gate);
        }
    }
    return needed;
}

/// The same for a column's CODEC. A column type this client cannot build needs all of them.
std::vector<String> codecGateNeeds(const ASTPtr & codec, const ASTPtr & type_ast, const std::vector<String> & gates)
{
    DataTypePtr type;
    try
    {
        if (type_ast)
            type = DataTypeFactory::instance().get(type_ast);
    }
    catch (const Exception &)
    {
        return gates;
    }
    if (!type)
        return gates;
    return codecGateNeedsForType(codec, type, gates);
}

/// The same for a codec given as a string, as the MergeTree `*_compression_codec` settings are.
std::vector<String> codecStringGateNeeds(const String & codec, const std::vector<String> & gates)
{
    std::vector<String> needed;
    for (const auto & gate : gates)
    {
        Settings settings;
        for (const auto & other : gates)
            settings.set(other, Field(other != gate));
        try
        {
            CompressionCodecFactory::instance().validateCodecString(codec, CodecValidationSettings(settings));
        }
        catch (const Exception &)
        {
            needed.push_back(gate);
        }
    }
    return needed;
}

bool isCastFunctionName(const String & name)
{
    static const std::set<String, std::less<>> names
        = {"cast", "_cast", "accuratecast", "accuratecastornull", "accuratecastordefault"};
    String lower = name;
    std::transform(lower.begin(), lower.end(), lower.begin(), [](unsigned char c) { return std::tolower(c); });
    return names.contains(lower);
}

/// `verifySortingKey` rejects only a `SimpleAggregateFunction` key type, so only a key that may produce one needs
/// `allow_suspicious_primary_key`. The old `MergeTree(date, key, ...)` form keeps its key in the engine arguments.
bool sortingKeyMayUseSimpleAggregateFunction(const ASTStorage & storage, const ASTCreateQuery & create)
{
    if (!create.columns_list || !create.columns_list->columns)
        return true;
    /// A type, or a type name in a string such as a CAST target, that has the wrapper anywhere inside it.
    const auto names_wrapper = [](const IAST & node)
    {
        if (const auto * type = node.as<ASTDataType>())
            return equalsCaseInsensitive(type->name, "SimpleAggregateFunction");
        const auto * literal = node.as<ASTLiteral>();
        if (!literal || literal->value.getType() != Field::Types::String)
            return false;
        String text = literal->value.safeGet<String>();
        std::transform(text.begin(), text.end(), text.begin(), [](unsigned char c) { return std::tolower(c); });
        return hasToken(text, "simpleaggregatefunction");
    };
    std::set<String> columns;
    for (const auto & child : create.columns_list->columns->children)
        if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType())
            forEachNode(*column->getType(), [&](const IAST & node)
            {
                if (names_wrapper(node))
                    columns.insert(column->name);
            });
    bool found = false;
    const auto visit = [&](const IAST & node)
    {
        /// A subcolumn such as `v.a` reads its column through the first name part.
        if (const auto * identifier = node.as<ASTIdentifier>(); identifier
            && (columns.contains(identifier->name()) || columns.contains(identifier->name_parts.front())
                || columns.contains(identifier->shortName())))
            found = true;
        found |= names_wrapper(node);
        /// A cast whose target type is computed, not a string literal, may produce the wrapper too.
        if (const auto * function = node.as<ASTFunction>(); function && function->arguments
            && function->arguments->children.size() >= 2 && isCastFunctionName(function->name))
        {
            const auto * target = function->arguments->children[1]->as<ASTLiteral>();
            found |= !target || target->value.getType() != Field::Types::String;
        }
    };
    for (const IAST * key : {storage.order_by, storage.primary_key, storage.engine->arguments.get()})
        if (key)
            forEachNode(*key, visit);
    return found;
}

/// `allow_suspicious_ttl_expressions` only skips the TTL checks: the expression reads a column and calls only
/// deterministic functions. A TTL that passes them on its AST alone does not need the gate.
bool ttlMayNeedSuspiciousGate(const IAST & expression, const std::set<String> & columns, const ContextPtr & context)
{
    bool reads_column = false;
    bool suspicious = false;
    FunctionFlagsReader functions(context);
    forEachNode(expression, [&](const IAST & node)
    {
        if (const auto * identifier = node.as<ASTIdentifier>())
            reads_column |= columns.contains(identifier->shortName());
        else if (const auto * function = node.as<ASTFunction>())
        {
            /// An aggregate function or a lambda is not a regular function, and keeps the gate.
            const auto resolver = functions.tryGet(function->name);
            suspicious |= !resolver || !resolver->isDeterministic();
        }
        else if (!node.as<ASTLiteral>() && !node.as<ASTExpressionList>())
            suspicious = true;
    });
    return suspicious || !reads_column;
}

/// Runs a SELECT through the source server's analyzer under setting changes, and says whether it analyzes.
using AnalyzesOnSource = std::function<bool(const String & select_query, const SettingsChanges & changes)>;

bool tableFunctionHasStaticStructure(const ASTFunction & function);

/// Whether the source server builds the storage of this table function from its arguments alone, with no I/O. Analysis
/// executes every table function it reads, so a probe builds these storages on the source, and a static structure does
/// not make that passive: `s3` and the other object storages create a client and, under the default
/// `use_hive_partitioning`, list a wildcard path for a sample; `url` with a `*` in its path lists HTTP index pages,
/// with retries, under `allow_url_wildcard_from_index_pages`; `file` stats and lists files while parsing its arguments.
/// So only an allowlist is probed: `StorageURL` without such a wildcard, `StorageInput`, `StorageExecutable` (the script
/// runs on read), `StorageFilesystem` (it lists on read) and `traceView` (it reads the span log on read).
bool tableFunctionBuildsPassively(const ASTFunction & function)
{
    /// `tableFunctionHasStaticStructure` knows these five only; without a static structure the storage reads the source
    /// to infer one.
    if (!tableFunctionHasStaticStructure(function))
        return false;
    return !equalsCaseInsensitive(function.name, "url") || !urlMayHaveWildcard(function);
}

/// A table function whose storage the server builds in memory from its arguments: a local generator, or one
/// `tableFunctionBuildsPassively` admits.
bool tableFunctionIsGeneratorOrPassive(const ASTFunction & function)
{
    static const std::set<std::string_view> generators = {"numbers", "numbers_mt", "zeros", "zeros_mt", "values", "generateRandom",
        "generateSeries", "generate_series", "primes", "null"};
    return std::ranges::any_of(generators, [&](std::string_view name) { return equalsCaseInsensitive(function.name, name); })
        || tableFunctionBuildsPassively(function);
}

/// Whether a SELECT can be probed on the source server: it analyzes there the same as at replay, and its analysis does no
/// I/O. Every table function in it is a local generator, builds its storage passively, or is a `merge` or `loop` that
/// names its database. `eval` is none of them, so the query it generates is never probed.
bool analyzesOnlyLocally(const IAST & select)
{
    bool local = true;
    forEachNode(select, [&](const IAST & node)
    {
        const auto * table_expression = node.as<ASTTableExpression>();
        const auto * function = table_expression && table_expression->table_function
            ? table_expression->table_function->as<ASTFunction>() : nullptr;
        if (!function)
            return;
        const auto is = [&](std::string_view name) { return equalsCaseInsensitive(function->name, name); };
        if (tableFunctionIsGeneratorOrPassive(*function))
            return;
        /// `merge` and `loop` read local tables; a database-less one would resolve in the dump session's database.
        const auto & arguments = function->arguments ? function->arguments->children : ASTs{};
        if (is("merge") && arguments.size() == 2)
            if (const auto * database = arguments[0]->as<ASTLiteral>();
                database && database->value.getType() == Field::Types::String && !database->value.safeGet<String>().empty())
                return;
        if (is("loop") && arguments.size() == 1)
            if (const auto * table = arguments[0]->as<ASTIdentifier>(); table && table->compound())
                return;
        local = false;
    });
    return local;
}

/// Whether analyzing `query` runs a subquery: the analyzer runs a scalar one, or a CTE used as a value, at once,
/// while a FROM subquery, a CTE body and the set of an IN are only planned.
bool analysisMayRunSubquery(const IAST & query)
{
    std::set<const IAST *> planned;
    std::set<String> cte_names;
    forEachNode(query, [&](const IAST & node)
    {
        if (const auto * table_expression = node.as<ASTTableExpression>(); table_expression && table_expression->subquery)
            planned.insert(table_expression->subquery.get());
        else if (const auto * with = node.as<ASTWithElement>())
        {
            cte_names.insert(with->name);
            if (!with->is_materialized && with->subquery)
                planned.insert(with->subquery.get());
        }
        else if (const auto * function = node.as<ASTFunction>(); function && functionIsInOrGlobalInOperator(function->name)
                 && function->arguments && function->arguments->children.size() == 2)
            planned.insert(function->arguments->children[1].get());
    });
    bool runs = false;
    forEachNode(query, [&](const IAST & node)
    {
        if (planned.contains(&node))
            return;
        const auto * identifier = node.as<ASTIdentifier>();
        if (node.as<ASTSubquery>() || (identifier && !node.as<ASTTableIdentifier>() && cte_names.contains(identifier->name())))
            runs = true;
    });
    return runs;
}

ReplayGateNeeds collectReplayGateNeeds(
    const std::vector<String> & create_queries, const ContextPtr & context, const AnalyzesOnSource & analyzes_on_source,
    const NamedCollectionsReader & named_collections)
{
    ReplayGateNeeds needs;
    std::vector<String> codec_gates_to_check = {"allow_suspicious_codecs"};
    for (const auto & name : allExperimentalSettingNames())
        if (name.starts_with("enable_") && name.ends_with("_codec"))
            codec_gates_to_check.push_back(name);

    /// Whether a dumped database is, or may be, `Replicated` at replay.
    std::map<String, bool> database_may_be_replicated;
    for (const auto & create_query : create_queries)
    {
        ASTPtr create_ast;
        try
        {
            ParserCreateQuery create_parser;
            create_ast = parseQuery(create_parser, create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        }
        catch (const Exception &)
        {
            /// Cannot rule any gate out for a statement that does not parse, so keep them all.
            return {.explicit_uuid = true, .replicated_engine_arguments = true, .non_replicated_table = true, .materialized_view = true,
                    .parse_failed = true, .analyzer_group_by = true, .analyzer_order_by = true,
                    .analyzer_subquery = true, .analyzer_lateral = true, .ordinary_database = true,
                    .materialized_postgresql_database = true,
                    .materialized_postgresql_table = true, .time_series_table = true,
                    .kafka_keeper_offsets = true, .nullable_tuple_type = true, .unique_key = true,
                    .data_lake_catalog_database = true, .ytsaurus_table = true, .paimon_table = true,
                    .delta_lake_table = true, .archive_path = true, .nested_column = true, .column_declaration = true,
                    .codec_gates = {}, .data_lake_catalog_gates = {}};
        }

        const auto * create = create_ast->as<ASTCreateQuery>();
        if (!create)
            continue;

        /// The explicit-UUID and engine-argument checks run only for an object created in a `Replicated` database.
        /// The dump creates its databases before their objects; `IF NOT EXISTS` (`default`) keeps whatever engine exists.
        bool in_replicated_database = true;
        if (create->getTable().empty())
            database_may_be_replicated[create->getDatabase()] = create->if_not_exists
                || (create->storage && create->storage->engine && equalsCaseInsensitive(create->storage->engine->name, "Replicated"));
        else if (auto it = database_may_be_replicated.find(create->getDatabase()); it != database_may_be_replicated.end())
            in_replicated_database = it->second;

        /// What `assertOrSetUUID` re-enters on when the dump is replayed into a `Replicated` database.
        if (!create->getTable().empty() && in_replicated_database && (create->has_uuid || create->has_uuid_clause))
            needs.explicit_uuid = true;

        /// All three `allow_materialized_view_with_bad_select` checks sit inside
        /// `InterpreterCreateQuery`'s materialized-view branch, so none can fire without one;
        /// whether one can fire for a given view is decided by `needs_bad_select_gate`.
        if (create->is_materialized_view)
            needs.materialized_view = true;

        /// A plain view stores its columns, so replay neither analyzes its SELECT nor validates its column types.
        const bool plain_view = create->is_ordinary_view
            && (create->isParameterizedView()
                || (create->columns_list && create->columns_list->columns && !create->columns_list->columns->children.empty()));
        const IAST * unread_select = plain_view ? create->select : nullptr;

        /// The analyzer-side gates fire only where stored query text is re-analysed at replay: a
        /// view's AS SELECT, or a projection (`ProjectionsDescription` runs `runOnlyResolve` on it).
        struct AnalyzerCarriers
        {
            bool group_by = false;
            bool order_by = false;
            bool subquery = false;
            bool lateral = false;
        };
        const auto scan_analyzed = [](const IAST & query)
        {
            /// Each is read for its own clause: GROUP BY or PARTITION BY keys, ORDER BY keys, a correlated subquery, a LATERAL join.
            AnalyzerCarriers carriers;
            forEachNode(query, [&carriers](const IAST & node)
            {
                if (const auto * select = node.as<ASTSelectQuery>())
                {
                    carriers.group_by |= select->groupBy() || select->group_by_all;
                    carriers.order_by |= select->orderBy() != nullptr;
                }
                else if (const auto * projection = node.as<ASTProjectionSelectQuery>())
                {
                    carriers.group_by |= projection->groupBy() != nullptr;
                    carriers.order_by |= projection->orderBy() != nullptr;
                }
                else if (const auto * window = node.as<ASTWindowDefinition>())
                {
                    carriers.group_by |= window->partition_by != nullptr;
                    carriers.order_by |= window->order_by != nullptr;
                }
                else if (node.as<ASTSubquery>())
                    carriers.subquery = true;
                else if (const auto * join = node.as<ASTTableJoin>())
                    carriers.lateral |= join->lateral;
            });
            return carriers;
        };
        const auto add_carriers = [&needs](const AnalyzerCarriers & carriers)
        {
            needs.analyzer_group_by |= carriers.group_by;
            needs.analyzer_order_by |= carriers.order_by;
            needs.analyzer_subquery |= carriers.subquery;
            needs.analyzer_lateral |= carriers.lateral;
        };
        /// Asks the source server which gates `select_query` really reads; without a query or an answer, the clauses decide.
        const auto add_gates_read = [&](const AnalyzerCarriers & carriers, const String & select_query)
        {
            SettingsChanges all_on = {{"allow_suspicious_types_in_group_by", Field(true)},
                {"allow_suspicious_types_in_order_by", Field(true)}, {"allow_experimental_correlated_subqueries", Field(true)}};
            /// Only a LATERAL query names this gate, so a source server older than the gate is still asked about the others.
            if (carriers.lateral)
                all_on.setSetting("allow_experimental_lateral_join", Field(true));
            if (select_query.empty() || !analyzes_on_source(select_query, all_on))
            {
                add_carriers(carriers);
                return;
            }
            const auto fails_without = [&](const String & gate)
            {
                SettingsChanges changes = all_on;
                changes.setSetting(gate, Field(false));
                return !analyzes_on_source(select_query, changes);
            };
            needs.analyzer_group_by |= carriers.group_by && fails_without("allow_suspicious_types_in_group_by");
            needs.analyzer_order_by |= carriers.order_by && fails_without("allow_suspicious_types_in_order_by");
            needs.analyzer_subquery |= carriers.subquery && fails_without("allow_experimental_correlated_subqueries");
            needs.analyzer_lateral |= carriers.lateral && fails_without("allow_experimental_lateral_join");
        };
        const auto has_carrier = [](const AnalyzerCarriers & carriers)
        {
            return carriers.group_by || carriers.order_by || carriers.subquery || carriers.lateral;
        };
        if (create->select && !plain_view)
        {
            const AnalyzerCarriers carriers = scan_analyzed(*create->select);
            /// A SELECT that may analyze differently on the source (current database, remote data), or whose analysis does
            /// I/O there, is not asked: its analyzer gates stay on its clauses.
            const bool ask_source = create->is_materialized_view && analyzes_on_source && has_carrier(carriers)
                && analyzesOnlyLocally(*create->select) && !analysisMayRunSubquery(*create->select);
            add_gates_read(carriers, ask_source ? create->select->formatWithSecretsOneLine() : "");
        }
        if (create->columns_list && create->columns_list->projections)
            for (const auto & child : create->columns_list->projections->children)
            {
                const auto * declaration = child->as<ASTProjectionDeclaration>();
                const auto * projection = declaration && declaration->query ? declaration->query->as<ASTProjectionSelectQuery>() : nullptr;
                const AnalyzerCarriers carriers = scan_analyzed(*child);
                /// A projection is analyzed as this SELECT over its table's columns, which the source table has too.
                String select_query;
                if (projection && analyzes_on_source && has_carrier(carriers) && !create->getDatabase().empty()
                    && !create->getTable().empty() && !analysisMayRunSubquery(*child))
                {
                    ASTPtr select = projection->cloneToASTSelect();
                    select->as<ASTSelectQuery &>().setExpression(ASTSelectQuery::Expression::SETTINGS, nullptr);
                    select->as<ASTSelectQuery &>().replaceDatabaseAndTable(create->getDatabase(), create->getTable());
                    select_query = select->formatWithSecretsOneLine();
                }
                add_gates_read(carriers, select_query);
            }
        /// The query an `eval` call generates is analyzed where the call is, an engine argument too, as if it were written
        /// there. Its clauses alone decide the analyzer gates: no SELECT that reads `eval` is probed (`analyzesOnlyLocally`).
        const std::vector<ASTPtr> eval_queries = evalQueries(*create_ast, unread_select, context);
        for (const auto & query : eval_queries)
            add_carriers(scan_analyzed(*query));
        /// CREATE also analyzes a query in the storage definition: a table function that a `Remote` table reads, or that the
        /// table is created `AS`, folds its arguments, and a scalar subquery in one, such as a computed structure, with them.
        /// CREATE runs the scalar subqueries of a constraint, and each runs as a SELECT of its own.
        if (create->columns_list && create->columns_list->constraints)
            forEachNode(*create->columns_list->constraints, [&](const IAST & node)
            {
                if (!node.as<ASTSubquery>())
                    return;
                for (const auto & query : node.children)
                {
                    add_carriers(scan_analyzed(*query));
                    /// The subquery runs, so its JOIN is planned and reads the Dynamic key gate, a JOIN of a query `eval` makes too.
                    forEachNode(*query, [&needs](const IAST & inner) { needs.executed_join |= inner.as<ASTTableJoin>() != nullptr; });
                    for (const auto & generated : evalQueries(*query, nullptr, context))
                        forEachNode(*generated, [&needs](const IAST & inner) { needs.executed_join |= inner.as<ASTTableJoin>() != nullptr; });
                }
            });
        if (create->as_table_function)
            add_carriers(scan_analyzed(*create->as_table_function));
        if (create->storage)
            add_carriers(scan_analyzed(*create->storage));
        if (create->targets)
            for (const auto * inner : create->targets->getInnerEngines())
                add_carriers(scan_analyzed(*inner));

        /// `registerStorageMergeTree` re-enters its check only for an engine that kept its arguments.
        if (create->getTable().empty())
        {
            if (create->storage && create->storage->engine)
            {
                const auto & engine = *create->storage->engine;

                /// CREATE DATABASE: gate on the database engine name.
                if (equalsCaseInsensitive(engine.name, "Ordinary"))
                    needs.ordinary_database = true;
                else if (equalsCaseInsensitive(engine.name, "MaterializedPostgreSQL"))
                    needs.materialized_postgresql_database = true;
                else if (equalsCaseInsensitive(engine.name, "DataLakeCatalog"))
                {
                    if (auto gates = dataLakeCatalogGates(*create->storage))
                        needs.data_lake_catalog_gates.insert(gates->begin(), gates->end());
                    else
                        needs.data_lake_catalog_database = true;
                }
            }
        }
        else
        {
            std::vector<const ASTStorage *> table_storages;
            if (create->storage && create->storage->engine)
                table_storages.push_back(create->storage);
            /// A view or TimeSeries keeps its inner table engines in `targets`.
            if (create->targets)
                for (const auto * inner : create->targets->getInnerEngines())
                    if (inner->engine)
                        table_storages.push_back(inner);

            /// An Iceberg table parses the schema of its metadata at CREATE, where a `geometry` or `geography` field, which it
            /// stores as a `Geometry` column, needs `allow_geo_types_in_iceberg`.
            bool has_geometry_column = false;
            if (create->columns_list && create->columns_list->columns)
                for (const auto & child : create->columns_list->columns->children)
                    if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType())
                        forEachNode(*column->getType(), [&](const IAST & node)
                        {
                            const auto * type = node.as<ASTDataType>();
                            has_geometry_column |= type && equalsCaseInsensitive(type->name, "Geometry");
                        });
            const auto * as_function = create->as_table_function ? create->as_table_function->as<ASTFunction>() : nullptr;
            if (has_geometry_column && as_function && startsWithCaseInsensitive(as_function->name, "Iceberg"))
                needs.iceberg_geo_types = true;

            /// CREATE TABLE: gate on the table engine name.
            for (const auto * storage : table_storages)
            {
                const auto * engine = storage->engine;
                if (in_replicated_database && startsWithCaseInsensitive(engine->name, "Replicated") && engine->arguments
                    && !engine->arguments->children.empty())
                    needs.replicated_engine_arguments = true;
                if (in_replicated_database && storesDataOnDiskWithoutReplication(*engine))
                    needs.non_replicated_table = true;
                if (equalsCaseInsensitive(engine->name, "MaterializedPostgreSQL"))
                    needs.materialized_postgresql_table = true;
                if (equalsCaseInsensitive(engine->name, "TimeSeries"))
                    needs.time_series_table = true;
                if (equalsCaseInsensitive(engine->name, "Kafka") && kafkaMayStoreOffsetsInKeeper(*storage))
                    needs.kafka_keeper_offsets = true;
                if (equalsCaseInsensitive(engine->name, "Kafka") && kafkaMayExceedConsumerLimit(*storage))
                    needs.kafka_consumers_over_limit = true;
                if (equalsCaseInsensitive(engine->name, "YTsaurus"))
                    needs.ytsaurus_table = true;
                if (startsWithCaseInsensitive(engine->name, "Paimon"))
                    needs.paimon_table = true;
                if (startsWithCaseInsensitive(engine->name, "DeltaLake"))
                    needs.delta_lake_table = true;
                if (startsWithCaseInsensitive(engine->name, "Iceberg") && has_geometry_column)
                    needs.iceberg_geo_types = true;
                /// `File`, `URL` and the `S3` family split an archive path at CREATE only under `allow_archive_path_syntax`.
                if (mayNameArchivePath(*engine, /* is_engine= */ true, named_collections))
                    needs.archive_path = true;
            }
        }

        /// The same split happens wherever CREATE parses a table function's arguments: a table created `AS` one keeps
        /// the source it parsed until it is attached again, and a SELECT that CREATE analyzes (a materialized view's)
        /// parses its table functions, where an `S3` URI with an archive path does not parse without the setting.
        /// A plain view's SELECT is parsed only when the view is read, under the reader's setting.
        if (create->as_table_function && mayNameArchivePath(*create->as_table_function, /* is_engine= */ false, named_collections))
            needs.archive_path = true;
        auto find_archive_path = [&](const IAST & node)
        {
            const auto * table_expression = node.as<ASTTableExpression>();
            if (table_expression && table_expression->table_function
                && mayNameArchivePath(*table_expression->table_function, /* is_engine= */ false, named_collections))
                needs.archive_path = true;
        };
        if (create->select)
            forEachNode(*create->select, find_archive_path, unread_select);
        /// CREATE runs the scalar subqueries of a constraint, which parse their table functions too.
        if (create->columns_list && create->columns_list->constraints)
            forEachNode(*create->columns_list->constraints, find_archive_path);
        /// The query an `eval` call generates parses its table functions where the call is.
        for (const auto & query : eval_queries)
            forEachNode(*query, find_archive_path);

        /// A table, or a database, builds a `disk = disk(...)` of its SETTINGS at CREATE.
        if (create->storage && create->storage->settings)
            addDynamicDiskGateNeeds(*create->storage->settings, needs);
        if (create->targets)
            for (const auto * inner_engine : create->targets->getInnerEngines())
                if (inner_engine->settings)
                    addDynamicDiskGateNeeds(*inner_engine->settings, needs);

        /// `enable_unique_key` is checked only for a UNIQUE KEY; a view or TimeSeries keeps its engines in `targets`.
        if (create->storage && create->storage->unique_key)
            needs.unique_key = true;
        if (create->targets)
            for (const auto * inner_engine : create->targets->getInnerEngines())
                if (inner_engine->unique_key)
                    needs.unique_key = true;

        /// Shared gates: each carrier is matched on the statement's names or AST, over-approximated
        /// where the exact check site is not worth mirroring.
        std::vector<ASTPtr> validated_types;
        std::vector<ASTPtr> declared_columns;
        String names = nameTokens(*create_ast, unread_select, /* with_types= */ !plain_view, context, &validated_types, &declared_columns);
        for (const auto & query : eval_queries)
            names += nameTokens(*query, nullptr, /* with_types= */ true, context, &validated_types, &declared_columns);

        /// `nameTokens` names one of each gated aggregate function for an aggregate function name it cannot fold.
        needs.funnel_functions |= hasToken(names, "sequencenextnode", true);
        needs.nlp_functions |= hasToken(names, "synonyms") || hasToken(names, "lemmatize") || hasToken(names, "detectlanguage", true)
            || hasToken(names, "detectcharset") || hasToken(names, "detecttonality");
        needs.fuzz_query_functions |= hasToken(names, "fuzzquery");
        needs.error_prone_window_functions |= hasToken(names, "runningaccumulate") || hasToken(names, "runningdifference", true)
            || hasToken(names, "neighbor");
        needs.hyperscan_functions |= hasToken(names, "multimatch", true) || hasToken(names, "multifuzzymatch", true);
        needs.time_series_aggregate_functions |= hasTimeSeriesFunction(names);
        needs.xgboost |= hasToken(names, "predictxgboost");
        needs.ipcrypt_functions |= hasToken(names, "ipcrypt", true);
        needs.client_http_header_function |= hasToken(names, "getclienthttpheader");
        /// `flameGraph` also as the function of an `AggregateFunction` type, named by `arrayReduce`, and with combinators.
        needs.introspection_functions |= hasToken(names, "addresstoline", true) || hasToken(names, "addresstosymbol")
            || hasToken(names, "demangle") || hasToken(names, "flamegraph", true);

        /// Type gates come from `validateDataType` itself. `InterpreterCreateQuery` validates the stored columns except a
        /// view's; a materialized view's inner table validates them on its own CREATE.
        const bool columns_validated = !plain_view && !(create->is_materialized_view && create->hasTargetTableID(ViewTarget::To));
        if (columns_validated && create->columns_list && create->columns_list->columns)
            for (const auto & child : create->columns_list->columns->children)
                if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType())
                    validated_types.push_back(column->getType());
        for (const auto & type : validated_types)
        {
            const TypeGateNeeds type_needs = typeGateNeeds(type);
            needs.low_cardinality_type |= type_needs.low_cardinality;
            needs.fixed_string_type |= type_needs.fixed_string;
            needs.variant_type |= type_needs.variant;
            needs.time_type |= type_needs.time;
            needs.nullable_tuple_type |= type_needs.nullable_tuple;
        }

        /// `getColumnsDescription` flattens a `Nested` column on CREATE, while the source kept it.
        if (create->columns_list && create->columns_list->columns)
            for (const auto & child : create->columns_list->columns->children)
                if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType())
                    if (const auto * type = column->getType()->as<ASTDataType>(); type && equalsCaseInsensitive(type->name, "Nested"))
                        needs.nested_column = true;

        /// A stored column never spells its nullability out, so the target session's default would decide it.
        if (create->columns_list && create->columns_list->columns)
            for (const auto & child : create->columns_list->columns->children)
                needs.column_declaration |= child->as<ASTColumnDeclaration>() != nullptr;

        /// `allow_statistics` is read for every column STATISTICS (`getColumnsDescription`), also in a table-function structure.
        if (create->columns_list && create->columns_list->columns)
            declared_columns.insert(
                declared_columns.end(), create->columns_list->columns->children.begin(), create->columns_list->columns->children.end());
        for (const auto & child : declared_columns)
            if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getStatisticsDesc())
                needs.statistics = true;

        /// Codec gates come from the codec factory itself, for every column CODEC (`getColumnsDescription`).
        const auto add_codec_gates = [&needs](const std::vector<String> & gates)
        {
            for (const auto & gate : gates)
            {
                if (gate == "allow_suspicious_codecs")
                    needs.suspicious_codecs = true;
                else
                    needs.codec_gates.insert(gate);
            }
        };
        for (const auto & child : declared_columns)
            if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getCodec())
                add_codec_gates(codecGateNeeds(column->getCodec(), column->getType(), codec_gates_to_check));

        /// `SHOW CREATE` lists the codecs declared for subcolumns after the columns, as `CODEC name (codecs)`. CREATE reads
        /// `enable_subcolumn_codecs` for each, and validates its codecs against the type of the subcolumn like a column
        /// CODEC (`applyCodecDeclarations`). A name is a column if there is one with that name.
        if (create->columns_list)
        {
            std::map<String, ASTPtr> column_types;
            if (create->columns_list->columns)
                for (const auto & child : create->columns_list->columns->children)
                    if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType())
                        column_types.emplace(column->name, column->getType());
            const auto subcolumn_type = [&](const String & name) -> DataTypePtr
            {
                for (size_t dot = name.find('.'); dot != String::npos; dot = name.find('.', dot + 1))
                    if (const auto column = column_types.find(name.substr(0, dot)); column != column_types.end())
                        if (const auto column_type = DataTypeFactory::instance().tryGet(column->second))
                            if (auto type = column_type->tryGetSubcolumnType(name.substr(dot + 1)))
                                return type;
                return nullptr;
            };
            for (const auto & list : create->columns_list->children)
                for (const auto & declaration : list->children)
                {
                    if (declaration->getID('_') != "CodecDeclaration" || declaration->children.empty())
                        continue;
                    const ASTPtr & codec = declaration->children.front();
                    const std::optional<String> name = codecDeclarationName(*declaration);
                    if (name && column_types.contains(*name))
                    {
                        add_codec_gates(codecGateNeeds(codec, column_types.at(*name), codec_gates_to_check));
                        continue;
                    }
                    needs.subcolumn_codecs = true;
                    /// A subcolumn this client cannot resolve, or whose column type it cannot build, keeps every codec gate.
                    const DataTypePtr type = name ? subcolumn_type(*name) : nullptr;
                    add_codec_gates(type ? codecGateNeedsForType(codec, type, codec_gates_to_check) : codec_gates_to_check);
                }
        }

        if (create->dictionary && create->dictionary->source && equalsCaseInsensitive(create->dictionary->source->name, "ytsaurus"))
            needs.ytsaurus_dictionary_source = true;
        if (create->dictionary && create->dictionary->layout && equalsCaseInsensitive(create->dictionary->layout->layout_type, "xgboost"))
            needs.xgboost = true;

        const IAST * main_engine = create->storage ? create->storage->engine : nullptr;
        const auto visit_gated_function = [&](const IAST & node)
        {
            const auto * function = node.as<ASTFunction>();
            if (!function)
                return;
            if (equalsCaseInsensitive(function->name, "ytsaurus") && &node != main_engine)
                needs.ytsaurus_table_function = true;
            else if (equalsCaseInsensitive(function->name, "eval"))
                needs.eval_table_function = true;
            /// A `URL` database engine never reads the gate.
            else if ((equalsCaseInsensitive(function->name, "url") || equalsCaseInsensitive(function->name, "urlCluster"))
                     && !(create->getTable().empty() && &node == main_engine) && urlMayHaveWildcard(*function))
                needs.url_wildcard = true;
            /// Both the table engine and the table function.
            else if (equalsCaseInsensitive(function->name, "elasticsearch"))
                needs.elasticsearch = true;
            else if (function->name == "throwIf" && function->arguments && function->arguments->children.size() == 3)
                needs.throw_if_error_code = true;
            else if ((equalsCaseInsensitive(function->name, "rank") || equalsCaseInsensitive(function->name, "dense_rank")
                      || equalsCaseInsensitive(function->name, "denseRank"))
                     && function->arguments && !function->arguments->children.empty())
                needs.rank_arguments = true;
            else
                needs.nonconst_timezone_argument |= hasNonConstantTimeZoneArgument(*function);
        };
        /// The analyzer reads `enable_streaming_queries` for a table expression with `STREAM`.
        const auto visit_streaming_table = [&](const IAST & node)
        {
            if (const auto * table_expression = node.as<ASTTableExpression>(); table_expression && table_expression->stream_settings)
                needs.streaming_query = true;
            /// The query tree builder reads `allow_experimental_shuffle_query` for a SELECT with `SHUFFLE`.
            if (const auto * select = node.as<ASTSelectQuery>(); select && select->shuffle)
                needs.shuffle_query = true;
        };
        forEachNode(*create_ast, visit_streaming_table, unread_select);
        for (const auto & query : eval_queries)
            forEachNode(*query, visit_streaming_table);
        forEachNode(*create_ast, visit_gated_function, unread_select);
        for (const auto & query : eval_queries)
            forEachNode(*query, visit_gated_function);

        const bool has_indices = create->columns_list && create->columns_list->indices && !create->columns_list->indices->children.empty();
        const bool has_projections = create->columns_list && create->columns_list->projections
            && !create->columns_list->projections->children.empty();
        if (has_indices)
            for (const auto & child : create->columns_list->indices->children)
                if (const auto * index = child->as<ASTIndexDeclaration>())
                    if (const auto type = index->getType(); type && equalsCaseInsensitive(type->name, "text"))
                        needs.full_text_index = true;

        std::vector<const ASTStorage *> storages;
        if (create->storage && create->storage->engine)
            storages.push_back(create->storage);
        if (create->targets)
            for (const auto * inner : create->targets->getInnerEngines())
                if (inner->engine)
                    storages.push_back(inner);

        bool has_merge_tree = false;
        for (const auto * storage : storages)
        {
            const auto & engine = *storage->engine;
            if (endsWithCaseInsensitive(engine.name, "MergeTree"))
            {
                has_merge_tree = true;
                /// The old `MergeTree(date, key, granularity)` form: arguments and no extended clause.
                if (engine.arguments && !engine.arguments->children.empty() && !storage->isExtendedStorageDefinition()
                    && !has_indices && !has_projections)
                    needs.deprecated_merge_tree_syntax = true;
            }
            else if ((equalsCaseInsensitive(engine.name, "S3Queue") || equalsCaseInsensitive(engine.name, "AzureQueue"))
                     && queueMayUseHivePartitioning(*storage))
                needs.queue_hive_partitioning = true;
        }

        if (has_merge_tree)
        {
            std::set<String> columns;
            /// The TTL build is stricter for `Variant`/`Dynamic` values without the gate, so a TTL reading one keeps it.
            std::set<String> variant_or_dynamic_columns;
            if (create->columns_list && create->columns_list->columns)
                for (const auto & child : create->columns_list->columns->children)
                    if (const auto * column = child->as<ASTColumnDeclaration>())
                    {
                        columns.insert(column->name);
                        const String type = column->getType() ? column->getType()->formatWithSecretsOneLine() : "";
                        if (type.empty() || type.contains("Variant") || type.contains("Dynamic") || type.contains("JSON")
                            || type.contains("Object"))
                            variant_or_dynamic_columns.insert(column->name);
                    }
            /// Virtual columns of MergeTree start with `_`; a fresh CREATE refuses such a column name without the gate.
            for (const auto & column : columns)
                needs.reserved_column_names |= column.starts_with('_');
            const auto ttl_needs_gate = [&](const IAST & expression)
            {
                bool reads_variant_or_dynamic = false;
                forEachNode(expression, [&](const IAST & node)
                {
                    if (const auto * identifier = node.as<ASTIdentifier>())
                        reads_variant_or_dynamic |= variant_or_dynamic_columns.contains(identifier->shortName());
                });
                return reads_variant_or_dynamic || ttlMayNeedSuspiciousGate(expression, columns, context);
            };
            for (const auto * storage : storages)
            {
                if (!endsWithCaseInsensitive(storage->engine->name, "MergeTree"))
                    continue;
                /// A fresh CREATE validates the codec settings like a column CODEC.
                if (storage->settings)
                    for (const auto & change : storage->settings->changes)
                        if ((change.name == "default_compression_codec" || change.name == "marks_compression_codec"
                             || change.name == "primary_key_compression_codec")
                            && change.value.getType() == Field::Types::String)
                            for (const auto & gate : codecStringGateNeeds(change.value.safeGet<String>(), codec_gates_to_check))
                            {
                                if (gate == "allow_suspicious_codecs")
                                    needs.suspicious_codecs = true;
                                else
                                    needs.codec_gates.insert(gate);
                            }
                needs.suspicious_primary_key |= sortingKeyMayUseSimpleAggregateFunction(*storage, *create);
                if (storage->ttl_table)
                    for (const auto & child : storage->ttl_table->children)
                    {
                        /// A WHERE, GROUP BY, SET or RECOMPRESS part goes through more checks; keep the gate, which skips them all.
                        const auto * element = child->as<ASTTTLElement>();
                        needs.suspicious_ttl_expressions |= !element || !element->ttl() || element->where()
                            || !element->group_by_key.empty() || !element->group_by_assignments.empty() || element->recompression_codec
                            || ttl_needs_gate(*element->ttl());
                    }
            }
            if (create->columns_list && create->columns_list->columns)
                for (const auto & child : create->columns_list->columns->children)
                    if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getTTL())
                        needs.suspicious_ttl_expressions |= ttl_needs_gate(*column->getTTL());
        }
    }
    return needs;
}

String replaySettingsPrelude(
    const std::set<String> & settings_known_to_server,
    const std::vector<String> & create_queries,
    bool materialized_view_may_need_bad_select,
    const ContextPtr & context,
    const AnalyzesOnSource & analyzes_on_source,
    const NamedCollectionsReader & named_collections)
{
    /// Nothing to replay means no gate can fire. Reachable whenever every database is predefined
    /// or excluded, which leaves the dump empty.
    if (create_queries.empty())
        return {};

    /// Additional gates required when replay revalidates stored metadata.
    static const std::vector<std::pair<String, String>> dump_specific =
    {
        {"allow_deprecated_database_ordinary", "1"},
        {"allow_experimental_database_materialized_postgresql", "1"},
        {"allow_experimental_materialized_postgresql_table", "1"},
        {"allow_experimental_time_series_table", "1"},
        {"allow_experimental_kafka_offsets_storage_in_keeper", "1"},
        {"enable_nullable_tuple_type", "1"},
        /// Materialized-view target compatibility is revalidated on replay.
        {"allow_materialized_view_with_bad_select", "1"},
        /// Value 3 preserves explicit engine arguments without per-table warnings.
        {"database_replicated_allow_replicated_engine_arguments", "3"},
        /// Value 3 preserves explicit UUIDs; value 2 would replace them.
        {"database_replicated_allow_explicit_uuid", "3"},
        /// Value 0 keeps a table that stores data on disk without replication in a `Replicated` database.
        {"database_replicated_allow_only_replicated_engine", "0"},
        /// Without it a File table, or one created `AS file`, reads the archive path as a plain file name, and an S3
        /// table, or a materialized view that reads `s3` over an archive, fails to create.
        {"allow_archive_path_syntax", "1"},
        /// Value 0 keeps a `Nested` column as the source stored it, instead of `n.a Array(...)` columns.
        {"flatten_nested", "0"},
        /// Value 0 keeps a column's stored type, instead of making it `Nullable`.
        {"data_type_default_nullable", "0"},
    };
    /// Emit only dump-specific gates known by the source server and required by these statements.
    const ReplayGateNeeds needs = collectReplayGateNeeds(create_queries, context, analyzes_on_source, named_collections);
    auto is_needed = [&needs, materialized_view_may_need_bad_select](const String & name)
    {
        if (name == "database_replicated_allow_explicit_uuid")
            return needs.explicit_uuid;
        if (name == "database_replicated_allow_replicated_engine_arguments")
            return needs.replicated_engine_arguments;
        if (name == "database_replicated_allow_only_replicated_engine")
            return needs.non_replicated_table;
        if (name == "allow_materialized_view_with_bad_select")
            return needs.materialized_view && (needs.parse_failed || materialized_view_may_need_bad_select);
        if (name == "allow_deprecated_database_ordinary")
            return needs.ordinary_database;
        if (name == "allow_experimental_database_materialized_postgresql")
            return needs.materialized_postgresql_database;
        if (name == "allow_experimental_materialized_postgresql_table")
            return needs.materialized_postgresql_table;
        if (name == "allow_experimental_time_series_table")
            return needs.time_series_table;
        if (name == "allow_experimental_kafka_offsets_storage_in_keeper")
            return needs.kafka_keeper_offsets;
        if (name == "enable_nullable_tuple_type")
            return needs.nullable_tuple_type;
        if (name == "allow_archive_path_syntax")
            return needs.archive_path;
        if (name == "flatten_nested")
            return needs.nested_column;
        if (name == "data_type_default_nullable")
            return needs.column_declaration;
        return false;
    };

    String res;
    /// Gates no replayed CREATE reads; a statement that does not parse cannot need them either.
    static const std::set<std::string_view> dead_settings = {
        "allow_experimental_window_functions",
        "allow_experimental_hash_functions",
        "allow_simdjson",
        /// Read only by `CREATE INDEX`, `UPDATE` and `ALTER`, never by a replayed `CREATE`.
        "allow_create_index_without_type",
        "allow_experimental_lightweight_update",
        "allow_experimental_json_lazy_type_hints",
        /// Read only by ALTER; CREATE checks the table's own MergeTree setting of the same name, kept in its SETTINGS.
        "allow_minmax_index_for_json",
        "allow_suspicious_indices",
        /// Read only by Iceberg INSERT, ALTER and EXECUTE.
        "allow_insert_into_iceberg",
        "allow_iceberg_remove_orphan_files",
        "allow_experimental_expire_snapshots",
    };
    /// Read only when a `DataLakeCatalog` database is created, each by its own `catalog_type`.
    static const std::set<std::string_view> data_lake_catalog_settings = {
        "allow_experimental_database_iceberg",
        "allow_experimental_database_hms_catalog",
        "allow_experimental_database_unity_catalog",
        "allow_experimental_database_glue_catalog",
        "allow_database_unity_catalog",
        "allow_database_glue_catalog",
        "allow_database_iceberg",
        "allow_experimental_database_paimon_rest_catalog",
    };
    /// Read only when a `DeltaLake*` table is created; a `DataLakeCatalog` database's tables are not replayed.
    static const std::set<std::string_view> delta_lake_settings = {
        "allow_delta_lake_create_table",
        "allow_experimental_delta_lake_writes",
    };
    /// The CREATE-statement feature that reads each shared gate. A gate with no carrier here is never emitted,
    /// except a per-codec `enable_<family>_codec`, which follows the codecs the columns use.
    static const std::map<std::string_view, bool ReplayGateNeeds::*> carriers = {
        {"allow_experimental_funnel_functions", &ReplayGateNeeds::funnel_functions},
        {"allow_experimental_nlp_functions", &ReplayGateNeeds::nlp_functions},
        {"allow_fuzz_query_functions", &ReplayGateNeeds::fuzz_query_functions},
        {"allow_deprecated_error_prone_window_functions", &ReplayGateNeeds::error_prone_window_functions},
        {"allow_hyperscan", &ReplayGateNeeds::hyperscan_functions},
        {"allow_experimental_time_series_aggregate_functions", &ReplayGateNeeds::time_series_aggregate_functions},
        {"allow_experimental_ytsaurus_table_function", &ReplayGateNeeds::ytsaurus_table_function},
        {"allow_experimental_eval_table_function", &ReplayGateNeeds::eval_table_function},
        {"allow_experimental_ytsaurus_dictionary_source", &ReplayGateNeeds::ytsaurus_dictionary_source},
        {"allow_suspicious_low_cardinality_types", &ReplayGateNeeds::low_cardinality_type},
        {"allow_suspicious_fixed_string_types", &ReplayGateNeeds::fixed_string_type},
        {"allow_suspicious_variant_types", &ReplayGateNeeds::variant_type},
        {"allow_experimental_time_time64_type", &ReplayGateNeeds::time_type},
        {"allow_experimental_nullable_tuple_type", &ReplayGateNeeds::nullable_tuple_type},
        {"allow_suspicious_codecs", &ReplayGateNeeds::suspicious_codecs},
        {"allow_deprecated_syntax_for_merge_tree", &ReplayGateNeeds::deprecated_merge_tree_syntax},
        {"allow_suspicious_primary_key", &ReplayGateNeeds::suspicious_primary_key},
        {"allow_reserved_column_names", &ReplayGateNeeds::reserved_column_names},
        {"allow_suspicious_ttl_expressions", &ReplayGateNeeds::suspicious_ttl_expressions},
        {"allow_experimental_full_text_index", &ReplayGateNeeds::full_text_index},
        {"allow_experimental_object_storage_queue_hive_partitioning", &ReplayGateNeeds::queue_hive_partitioning},
        {"allow_experimental_url_wildcard_from_index_pages", &ReplayGateNeeds::url_wildcard},
        {"allow_suspicious_types_in_group_by", &ReplayGateNeeds::analyzer_group_by},
        {"allow_suspicious_types_in_order_by", &ReplayGateNeeds::analyzer_order_by},
        {"allow_experimental_correlated_subqueries", &ReplayGateNeeds::analyzer_subquery},
        {"allow_experimental_lateral_join", &ReplayGateNeeds::analyzer_lateral},
        {"allow_experimental_unique_key", &ReplayGateNeeds::unique_key},
        {"allow_experimental_ytsaurus_table_engine", &ReplayGateNeeds::ytsaurus_table},
        {"allow_experimental_paimon_storage_engine", &ReplayGateNeeds::paimon_table},
        {"allow_statistics", &ReplayGateNeeds::statistics},
        {"enable_xgboost", &ReplayGateNeeds::xgboost},
        {"enable_ipcrypt", &ReplayGateNeeds::ipcrypt_functions},
        {"enable_subcolumn_codecs", &ReplayGateNeeds::subcolumn_codecs},
        {"enable_elasticsearch", &ReplayGateNeeds::elasticsearch},
        {"enable_streaming_queries", &ReplayGateNeeds::streaming_query},
        {"allow_experimental_shuffle_query", &ReplayGateNeeds::shuffle_query},
        {"allow_dynamic_type_in_join_keys", &ReplayGateNeeds::executed_join},
        {"allow_get_client_http_header", &ReplayGateNeeds::client_http_header_function},
        {"allow_introspection_functions", &ReplayGateNeeds::introspection_functions},
        {"allow_nonconst_timezone_arguments", &ReplayGateNeeds::nonconst_timezone_argument},
        {"allow_custom_error_code_in_throwif", &ReplayGateNeeds::throw_if_error_code},
        {"allow_rank_dense_rank_arguments", &ReplayGateNeeds::rank_arguments},
        {"kafka_disable_num_consumers_limit", &ReplayGateNeeds::kafka_consumers_over_limit},
        {"dynamic_disk_allow_from_env", &ReplayGateNeeds::dynamic_disk_from_env},
        {"dynamic_disk_allow_from_zk", &ReplayGateNeeds::dynamic_disk_from_zk},
        {"dynamic_disk_allow_include", &ReplayGateNeeds::dynamic_disk_include},
        {"allow_geo_types_in_iceberg", &ReplayGateNeeds::iceberg_geo_types},
    };
    /// Gates that CREATE reads besides `allExperimentalSettingNames`. That list is also what `enableAllExperimentalSettings`
    /// sets on server contexts, which these permissions are not meant to widen, so the dump keeps them here and sets each
    /// only where a statement carries it.
    static const std::vector<String> create_gates = {
        "enable_subcolumn_codecs",
        "enable_streaming_queries",
        "allow_get_client_http_header",
        "allow_introspection_functions",
        "allow_nonconst_timezone_arguments",
        "allow_custom_error_code_in_throwif",
        "allow_rank_dense_rank_arguments",
        "kafka_disable_num_consumers_limit",
        "dynamic_disk_allow_from_env",
        "dynamic_disk_allow_from_zk",
        "dynamic_disk_allow_include",
        "allow_geo_types_in_iceberg",
    };
    auto shared_needed = [&needs](const String & name)
    {
        if (dead_settings.contains(name))
            return false;
        if (needs.parse_failed)
            return true;
        if (auto it = carriers.find(name); it != carriers.end())
            return needs.*(it->second);
        if (data_lake_catalog_settings.contains(name))
            return needs.data_lake_catalog_database || needs.data_lake_catalog_gates.contains(name);
        if (delta_lake_settings.contains(name))
            return needs.delta_lake_table;
        return needs.codec_gates.contains(name);
    };
    /// A dump-specific gate is emitted by the loop below, with its own value and condition.
    std::set<String> dump_specific_names;
    for (const auto & [name, value] : dump_specific)
        dump_specific_names.insert(name);
    /// The name the source server knows the gate by: a renamed gate keeps its old name.
    /// Only non-obsolete names are known, so an obsolete gate is never emitted, even when a statement does not parse.
    auto server_spelling = [&settings_known_to_server](const String & name) -> std::optional<String>
    {
        if (settings_known_to_server.contains(name))
            return name;
        const std::string_view canonical = Settings::resolveName(name);
        for (const auto & known : settings_known_to_server)
            if (Settings::resolveName(known) == canonical)
                return known;
        return std::nullopt;
    };
    for (const auto & name : allExperimentalSettingNames())
        if (!dump_specific_names.contains(name) && shared_needed(name))
            if (const auto spelling = server_spelling(name))
                res += "SET " + *spelling + " = 1;\n";
    for (const auto & name : create_gates)
        if (shared_needed(name))
            if (const auto spelling = server_spelling(name))
                res += "SET " + *spelling + " = 1;\n";
    /// Emit dump-specific gates only when the dumped AST proves they are needed.
    for (const auto & [name, value] : dump_specific)
        if (const auto spelling = server_spelling(name); spelling && is_needed(name))
            res += "SET " + *spelling + " = " + value + ";\n";
    /// A stored CREATE can be longer than the default limit; the `;` counts too.
    size_t longest = 0;
    /// The source loads its metadata as an internal ATTACH, which skips the AST size limit the replay checks.
    size_t biggest = 0;
    for (const auto & create_query : create_queries)
    {
        longest = std::max(longest, create_query.size() + 1);
        if (const ASTPtr ast = tryParseCreate(create_query))
            biggest = std::max(biggest, ast->size());
    }
    if (longest > DBMS_DEFAULT_MAX_QUERY_SIZE)
        if (const auto spelling = server_spelling("max_query_size"))
            res += "SET " + *spelling + " = " + std::to_string(longest) + ";\n";
    if (biggest > Settings{}[Setting::max_ast_elements])
        if (const auto spelling = server_spelling("max_ast_elements"))
            res += "SET " + *spelling + " = " + std::to_string(biggest) + ";\n";
    res += "\n";
    return res;
}

ASTPtr tryParseCreate(const String & create_query)
{
    try
    {
        ParserCreateQuery create_parser;
        return parseQuery(create_parser, create_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    }
    catch (const Exception &)
    {
        return nullptr;
    }
}

/// The columns `InterpreterCreateQuery::validateMaterializedViewColumnsAndEngine` treats as insertable.
std::set<String> insertableColumnNames(const ASTCreateQuery & create)
{
    std::set<String> names;
    if (create.columns_list && create.columns_list->columns)
        for (const auto & child : create.columns_list->columns->children)
            if (const auto * column = child->as<ASTColumnDeclaration>();
                column && column->default_specifier != ColumnDefaultSpecifier::Materialized
                && column->default_specifier != ColumnDefaultSpecifier::Alias)
                names.insert(column->name);
    return names;
}

/// Whether the server builds this table function from a structure its arguments spell out (or a fixed one), for the five
/// table functions `tableFunctionBuildsPassively` admits; no other one can skip a probe's gates anyway. Decided from the
/// arguments alone: parsing them through `TableFunctionFactory` would run in this process, where `url` loads the named
/// collections (from disk or Keeper) and `traceView` looks a cluster up. An argument that is not a literal, or a plain
/// identifier where a name goes, answers false, and so does `auto`, which is resolved from the data.
bool tableFunctionHasStaticStructure(const ASTFunction & function)
{
    /// A stored definition keeps the spelling it was written with, such as `URL(...)`.
    const auto is = [&](std::string_view name) { return equalsCaseInsensitive(function.name, name); };
    const ASTs arguments = function.arguments ? function.arguments->children : ASTs{};
    const auto string_literal = [&](size_t i) -> std::optional<String>
    {
        const auto * literal = i < arguments.size() ? arguments[i]->as<ASTLiteral>() : nullptr;
        if (!literal || literal->value.getType() != Field::Types::String)
            return std::nullopt;
        return literal->value.safeGet<String>();
    };
    /// A format, compression or script name, written as a string or an identifier.
    const auto name = [&](size_t i)
    {
        const auto * identifier = i < arguments.size() ? arguments[i]->as<ASTIdentifier>() : nullptr;
        if (identifier && !identifier->compound())
            return !equalsCaseInsensitive(identifier->name(), "auto");
        const auto value = string_literal(i);
        return value && !equalsCaseInsensitive(*value, "auto");
    };
    const auto structure = [&](size_t i)
    {
        const auto value = string_literal(i);
        return value && !value->empty() && !equalsCaseInsensitive(*value, "auto");
    };
    /// `url(URL, format, structure[, compression])`; any other scheme is dispatched to another engine.
    if (is("url"))
    {
        const auto location = string_literal(0);
        return location && (startsWithCaseInsensitive(*location, "http://") || startsWithCaseInsensitive(*location, "https://"))
            && (arguments.size() == 3 || (arguments.size() == 4 && name(3))) && name(1) && structure(2);
    }
    if (is("input"))
        return arguments.size() == 1 && structure(0);
    /// The input queries and `SETTINGS` after the structure do not shape the storage.
    if (is("executable"))
        return arguments.size() >= 3 && name(0) && name(1) && structure(2);
    if (is("filesystem"))
        return arguments.empty() || (arguments.size() == 1 && string_literal(0));
    /// `traceView(trace_id[, timeline_width])`, also with named arguments. A cluster is looked up by whichever server
    /// analyzes it, which replay need not define.
    if (is("traceView"))
    {
        size_t positional = 0;
        for (const auto & argument : arguments)
        {
            const auto * named = argument->as<ASTFunction>();
            const ASTs named_arguments = named && named->arguments ? named->arguments->children : ASTs{};
            const auto * key = named_arguments.size() == 2 ? named_arguments[0]->as<ASTIdentifier>() : nullptr;
            if (argument->as<ASTLiteral>())
                ++positional;
            else if (!key || named->name != "equals" || !named_arguments[1]->as<ASTLiteral>()
                     || equalsCaseInsensitive(key->name(), "cluster"))
                return false;
        }
        return positional <= 2;
    }
    return false;
}

/// Always analyzes on replay: `numbers`/`zeros` with counts, `generateRandom`/`values` with constant arguments, a source with
/// a static structure, and a `merge` or `loop` reading another emitted table, which replay creates before `owner`.
bool tableFunctionAlwaysAnalyzes(
    const IAST & node, const TableInfo & owner, const std::map<std::pair<String, String>, const TableInfo *> & emitted_tables,
    const ContextPtr & context)
{
    const auto * function = node.as<ASTFunction>();
    if (!function || !function->arguments)
        return false;
    ASTs arguments = function->arguments->children;
    /// These local generators fold their arguments as constant expressions, so `numbers(1 + 1)` is checked as `numbers(2)`.
    static const std::set<std::string_view> generators = {"numbers", "numbers_mt", "zeros", "zeros_mt", "values", "generateRandom",
        "generateSeries", "generate_series", "primes", "null", "fuzzQuery"};
    const bool is_generator
        = std::ranges::any_of(generators, [&](std::string_view name) { return equalsCaseInsensitive(function->name, name); });
    if (is_generator)
    {
        for (auto & argument : arguments)
        {
            /// A trailing `SETTINGS` argument (`generateRandom`) is not folded.
            if (argument->as<ASTLiteral>() || argument->as<ASTSetQuery>())
                continue;
            if (dependsOnUnstoredContext(*argument, context))
                return false;
            try
            {
                argument = evaluateConstantExpressionAsLiteral(argument->clone(), context);
            }
            catch (const Exception &)
            {
                return false;
            }
        }
    }
    const auto is_count = [](const ASTPtr & argument)
    {
        const auto * literal = argument->as<ASTLiteral>();
        return literal && literal->value.getType() == Field::Types::UInt64;
    };
    /// `numbers`, `generateSeries` and `primes` convert any non-negative number to `UInt64`; a third argument is a step,
    /// which must not be zero.
    const auto counts_with_step = [&](size_t min_arguments)
    {
        const auto non_negative = [](const ASTPtr & argument) -> std::optional<UInt64>
        {
            const auto * literal = argument->as<ASTLiteral>();
            if (literal && literal->value.getType() == Field::Types::UInt64)
                return literal->value.safeGet<UInt64>();
            if (literal && literal->value.getType() == Field::Types::Int64 && literal->value.safeGet<Int64>() >= 0)
                return static_cast<UInt64>(literal->value.safeGet<Int64>());
            return std::nullopt;
        };
        return arguments.size() >= min_arguments && arguments.size() <= 3
            && std::ranges::all_of(arguments, [&](const ASTPtr & argument) { return non_negative(argument).has_value(); })
            && (arguments.size() < 3 || *non_negative(arguments[2]) != 0);
    };
    if (equalsCaseInsensitive(function->name, "numbers") || equalsCaseInsensitive(function->name, "numbers_mt"))
        return counts_with_step(0);
    if (equalsCaseInsensitive(function->name, "generateSeries") || equalsCaseInsensitive(function->name, "generate_series"))
        return counts_with_step(2);
    if (equalsCaseInsensitive(function->name, "primes"))
        return counts_with_step(1);
    /// `null` takes a structure, `fuzzQuery` a query and its limits.
    const auto is_literal = [](const ASTPtr & argument) { return argument->as<ASTLiteral>() != nullptr; };
    if (equalsCaseInsensitive(function->name, "null"))
    {
        const auto * structure = arguments.size() == 1 ? arguments[0]->as<ASTLiteral>() : nullptr;
        return structure && structure->value.getType() == Field::Types::String
            && !equalsCaseInsensitive(structure->value.safeGet<String>(), "auto");
    }
    if (equalsCaseInsensitive(function->name, "fuzzQuery"))
        return !arguments.empty() && std::ranges::all_of(arguments, is_literal);
    if (equalsCaseInsensitive(function->name, "zeros") || equalsCaseInsensitive(function->name, "zeros_mt"))
        return arguments.size() <= 1 && std::ranges::all_of(arguments, is_count);
    if (equalsCaseInsensitive(function->name, "generateRandom") && !arguments.empty() && arguments.back()->as<ASTSetQuery>())
        arguments.pop_back();
    const bool literal_arguments = !arguments.empty()
        && std::ranges::all_of(arguments, [](const ASTPtr & argument) { return argument->as<ASTLiteral>() != nullptr; });
    if (equalsCaseInsensitive(function->name, "values"))
        return literal_arguments;
    if (equalsCaseInsensitive(function->name, "generateRandom"))
        return literal_arguments && arguments[0]->as<ASTLiteral>()->value.getType() == Field::Types::String;
    /// `loop` analyzes over an emitted table, which replay creates before `owner`, or over a table function that does.
    if (equalsCaseInsensitive(function->name, "loop") && arguments.size() == 1 && arguments[0]->as<ASTFunction>())
        return tableFunctionAlwaysAnalyzes(*arguments[0], owner, emitted_tables, context);
    if (equalsCaseInsensitive(function->name, "loop") && (arguments.size() == 1 || arguments.size() == 2))
    {
        std::optional<std::pair<String, String>> table;
        if (arguments.size() == 1)
            table = tryGetQualifiedNameFromFunctionArgument(*function, 0);
        else if (auto database = tryFoldNameArgument(arguments[0], context), name = tryFoldNameArgument(arguments[1], context);
                 database && name)
            table = std::pair(*database, *name);
        if (!table)
            return false;
        if (table->first.empty())
            table->first = owner.database;
        return *table != std::pair(owner.database, owner.name) && emitted_tables.contains(*table);
    }
    if (equalsCaseInsensitive(function->name, "merge") && (arguments.size() == 1 || arguments.size() == 2))
    {
        bool database_is_regexp = false;
        bool table_is_regexp = false;
        const auto database = arguments.size() == 1 ? std::optional<String>(String{})
                                                    : tryFoldMergeArgument(arguments[0], database_is_regexp, context);
        const auto table = tryFoldMergeArgument(arguments.back(), table_is_regexp, context);
        if (!database || !table)
            return false;
        try
        {
            std::optional<OptimizedRegularExpression> database_regexp;
            if (database_is_regexp)
                database_regexp.emplace(*database);
            const OptimizedRegularExpression table_regexp(*table);
            const String & database_name = database->empty() ? owner.database : *database;
            return std::ranges::any_of(emitted_tables, [&](const auto & entry)
            {
                const auto & [db, name] = entry.first;
                return entry.first != std::pair(owner.database, owner.name)
                    && (database_regexp ? database_regexp->match(db) : db == database_name) && table_regexp.match(name);
            });
        }
        catch (const Exception &)
        {
            return false;
        }
    }
    return tableFunctionHasStaticStructure(*function);
}

bool containsTableFunction(
    const IAST & node, const TableInfo & owner, const std::map<std::pair<String, String>, const TableInfo *> & emitted_tables,
    const ContextPtr & context)
{
    if (const auto * table_expression = node.as<ASTTableExpression>(); table_expression && table_expression->table_function
        && !tableFunctionAlwaysAnalyzes(*table_expression->table_function, owner, emitted_tables, context))
        return true;
    return std::any_of(node.children.begin(), node.children.end(),
        [&](const auto & child) { return containsTableFunction(*child, owner, emitted_tables, context); });
}

/// True when the leftmost SELECT may output a column whose name is not in `target_columns`: the
/// output names of a UNION come from its first branch, and a name that cannot be read off the AST counts as unknown.
bool selectMayOutputUnknownColumn(const IAST & select, const std::set<String> & target_columns)
{
    const IAST * node = &select;
    while (!node->as<ASTSelectQuery>())
    {
        ASTs branches;
        if (const auto * union_query = node->as<ASTSelectWithUnionQuery>())
        {
            if (union_query->list_of_selects)
                branches = union_query->list_of_selects->children;
        }
        else if (const auto * intersect_except = node->as<ASTSelectIntersectExceptQuery>())
            branches = intersect_except->getListOfSelects();
        if (branches.empty())
            return true;
        node = branches.front().get();
    }

    const ASTPtr select_list = node->as<ASTSelectQuery>()->select();
    if (!select_list)
        return true;
    for (const auto & column : select_list->children)
    {
        if (column->as<ASTAsterisk>() || column->as<ASTQualifiedAsterisk>() || column->as<ASTColumnsRegexpMatcher>()
            || column->as<ASTColumnsListMatcher>() || column->as<ASTQualifiedColumnsRegexpMatcher>()
            || column->as<ASTQualifiedColumnsListMatcher>())
            return true;

        String name = column->tryGetAlias();
        if (name.empty())
        {
            const auto * identifier = column->as<ASTIdentifier>();
            if (!identifier || identifier->compound())
                return true;
            name = identifier->shortName();
        }
        if (!target_columns.contains(name))
            return true;
    }
    return false;
}

/// Whether replaying this materialized view can reach a check that `allow_materialized_view_with_bad_select`
/// relaxes in `validateMaterializedViewColumnsAndEngine`: a `TO` target that may not exist yet, a SELECT
/// that may not analyze, or an output column the target does not have. Every unknown answers true, so
/// the gate is only ever over-emitted. The stored `CREATE` always carries a column list, so the column
/// check runs at replay for every view. SQL UDFs the SELECT calls are not tracked.
bool materializedViewMayNeedBadSelectGate(
    const TableInfo & table, const std::map<std::pair<String, String>, const TableInfo *> & emitted_tables, const ContextPtr & context,
    const AnalyzesOnSource & analyzes_on_source)
{
    const ASTPtr ast = tryParseCreate(table.create_query);
    if (!ast)
        return true;
    const auto * create = ast->as<ASTCreateQuery>();
    if (!create || !create->is_materialized_view)
        return false;
    if (!create->select)
        return true;

    /// A target that is not an emitted table (generated helpers included) is not ordered before the view.
    std::set<String> target_columns;
    if (create->hasTargetTableID(ViewTarget::To))
    {
        const StorageID target_id = create->getTargetTableID(ViewTarget::To);
        auto it = emitted_tables.find({target_id.database_name, target_id.table_name});
        if (it == emitted_tables.end())
            return true;
        const ASTPtr target_ast = tryParseCreate(it->second->create_query);
        const auto * target_create = target_ast ? target_ast->as<ASTCreateQuery>() : nullptr;
        if (!target_create)
            return true;
        target_columns = insertableColumnNames(*target_create);
    }
    else
        target_columns = insertableColumnNames(*create);

    if (!table.unresolved_references.empty())
        return true;
    for (const auto & dependency : table.dependencies)
        if (!DatabaseCatalog::isPredefinedDatabase(dependency.first) && !emitted_tables.contains(dependency))
            return true;
    if (containsTableFunction(*create->select, table, emitted_tables, context))
        return true;

    if (selectMayOutputUnknownColumn(*create->select, target_columns))
        return true;

    /// Matching names do not prove the SELECT analyzes, so the source is asked, unless that runs a subquery, does I/O
    /// on the source (see `analyzesOnlyLocally`), or a table name could resolve against the dump session's database
    /// instead of the view's.
    std::set<String> cte_names;
    bool lateral = false;
    forEachNode(*create->select, [&](const IAST & node)
    {
        if (const auto * with = node.as<ASTWithElement>())
            cte_names.insert(with->name);
        else if (const auto * join = node.as<ASTTableJoin>())
            lateral |= join->lateral;
    });
    bool unqualified_table = false;
    forEachNode(*create->select, [&](const IAST & node)
    {
        if (const auto * identifier = node.as<ASTTableIdentifier>())
            unqualified_table |= identifier->getDatabaseName().empty() && !cte_names.contains(identifier->shortName());
    });
    if (!analyzes_on_source || unqualified_table || analysisMayRunSubquery(*create->select) || !analyzesOnlyLocally(*create->select))
        return true;
    SettingsChanges analyzer_gates = {{"allow_suspicious_types_in_group_by", Field(true)},
        {"allow_suspicious_types_in_order_by", Field(true)}, {"allow_experimental_correlated_subqueries", Field(true)}};
    if (lateral)
        analyzer_gates.setSetting("allow_experimental_lateral_join", Field(true));
    return !analyzes_on_source(create->select->formatWithSecretsOneLine(), analyzer_gates);
}

void markMaterializedViewsNeedingBadSelectGate(
    std::vector<TableInfo> & tables, const ContextPtr & context, const std::set<String> & user_defined_functions,
    const AnalyzesOnSource & analyzes_on_source, std::ostream & err)
{
    std::map<std::pair<String, String>, const TableInfo *> emitted_tables;
    for (const auto & table : tables)
        if (table.emit)
            emitted_tables.emplace(std::pair(table.database, table.name), &table);
    for (auto & table : tables)
    {
        if (!table.emit)
            continue;
        /// The dump does not create user-defined functions; a stored CREATE still calls one only if it predates the function.
        const ASTPtr ast = user_defined_functions.empty() ? nullptr : tryParseCreate(table.create_query);
        std::set<String> called;
        const auto visit_call = [&](const IAST & node)
        {
            if (const auto * function = node.as<ASTFunction>(); function && user_defined_functions.contains(function->name))
                called.insert(function->name);
        };
        if (ast)
        {
            forEachNode(*ast, visit_call);
            /// The query an `eval` call generates calls them as if it were written in its place.
            for (const auto & query : evalQueries(*ast, nullptr, context))
                forEachNode(*query, visit_call);
        }
        for (const auto & name : called)
            err << "Warning: " << backQuoteIfNeed(table.database) << "." << backQuoteIfNeed(table.name)
                << " calls user-defined function " << backQuoteIfNeed(name) << ", which this dump does not create.\n";
        /// Such a materialized view's SELECT does not analyze at replay, so it needs the gate. It is not probed:
        /// the analyzer expands the function body, which may run a scalar subquery.
        if (!called.empty() && ast->as<ASTCreateQuery>() && ast->as<ASTCreateQuery>()->is_materialized_view)
            table.needs_bad_select_gate = true;
        else
            table.needs_bad_select_gate = materializedViewMayNeedBadSelectGate(table, emitted_tables, context, analyzes_on_source);
    }
}

/// The source databases an `Overlay` database checks at CREATE, read like `registerDatabaseOverlay` does.
std::set<String> overlaySourceDatabases(const String & database, const String & create_query, const ContextPtr & context)
{
    const ASTPtr ast = tryParseCreate(create_query);
    const auto * create = ast ? ast->as<ASTCreateQuery>() : nullptr;
    const auto * engine = create && create->storage ? create->storage->engine : nullptr;
    if (!engine || !equalsCaseInsensitive(engine->name, "Overlay") || !engine->arguments)
        return {};
    std::set<String> sources;
    for (const auto & argument : engine->arguments->children)
    {
        auto source = tryFoldNameArgument(argument, context);
        if (!source)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Cannot resolve the source databases of Overlay database {} for --dump-schema, so it cannot be ordered after them",
                backQuoteIfNeed(database));
        sources.insert(*source);
    }
    return sources;
}

/// The engine and create query of each table, by database and name.
using PredefinedTables = std::map<std::pair<String, String>, std::pair<String, String>>;

/// What decides whether analyzing a stored query on the source server stays inside it.
struct ProbeCatalog
{
    /// Every table of `listed_databases`, generated inner tables included.
    ProbedTables tables;
    std::set<String> listed_databases;
    const std::map<String, DatabaseInfo> * databases = nullptr;
    /// The tables of the predefined databases, which are never dumped; read on first need.
    std::function<const PredefinedTables &()> predefined_tables;
    /// The analyzer resolves a table named in a query through the refresh task when it is the target of a refreshable
    /// materialized view, which first runs `SYSTEM SYNC REPLICA` on it in a `Replicated` database.
    std::set<std::pair<String, String>> refresh_targets;
    ContextPtr context;
};

std::set<std::pair<String, String>> refreshableViewTargets(const ProbedTables & tables)
{
    std::set<std::pair<String, String>> targets;
    for (const auto & [name, table] : tables)
        if (table.engine == "MaterializedView" && !table.target.first.empty())
        {
            const ASTPtr ast = tryParseCreate(table.create_query);
            const auto * create = ast ? ast->as<ASTCreateQuery>() : nullptr;
            if (!create || create->refresh_strategy)
                targets.insert(table.target);
        }
    return targets;
}

/// A database engine whose `tryGetTable` and `getTablesIterator` read only the server's memory. An external database
/// (`MySQL`, `PostgreSQL`, `URL`, `S3`, `Filesystem`, `DataLakeCatalog`, ...) asks its source, and `Lazy` loads tables from disk.
/// `Shared`, the ClickHouse Cloud counterpart of `Replicated`, keeps its catalog in memory the same way.
bool databaseResolvesLocally(const ProbeCatalog & catalog, const String & database)
{
    static const std::set<std::string_view> local = {"Atomic", "Ordinary", "Replicated", "Shared", "Memory"};
    const auto it = catalog.databases->find(database);
    return it != catalog.databases->end() && !it->second.is_external && local.contains(it->second.engine);
}

bool tableAnalyzesPassively(const ProbeCatalog & catalog, const std::pair<String, String> & table, size_t depth);
bool tableFunctionAnalyzesPassively(const ASTFunction & function, const ProbeCatalog & catalog, size_t depth);
bool functionAnalyzesPassively(const ASTFunction & function, const ContextPtr & context);

/// The analyzer expands and folds an ALIAS column, so it must pass the same function and `IN` table checks as the probed query.
bool aliasColumnsAnalyzePassively(const ASTCreateQuery & create, const ProbeCatalog & catalog, size_t depth)
{
    if (!create.columns_list || !create.columns_list->columns)
        return true;
    bool passive = true;
    for (const auto & child : create.columns_list->columns->children)
    {
        const auto * column = child->as<ASTColumnDeclaration>();
        if (!column || column->default_specifier != ColumnDefaultSpecifier::Alias || !column->getDefaultExpression())
            continue;
        forEachNode(*column->getDefaultExpression(), [&](const IAST & node)
        {
            const auto * function = node.as<ASTFunction>();
            passive = passive && !node.as<ASTSubquery>() && (!function || functionAnalyzesPassively(*function, catalog.context));
            const ASTs arguments = function && function->arguments ? function->arguments->children : ASTs{};
            const ASTIdentifier * identifier = nullptr;
            if (arguments.size() == 2 && functionIsInOrGlobalInOperator(function->name))
            {
                identifier = arguments[1]->as<ASTTableIdentifier>();
                if (!identifier)
                    identifier = arguments[1]->as<ASTIdentifier>();
            }
            /// The analyzer resolves the table of an `IN` by name, and a database-less name may resolve anywhere.
            if (passive && identifier)
                passive = identifier->name_parts.size() == 2
                    && !catalog.refresh_targets.contains({identifier->name_parts[0], identifier->name_parts[1]})
                    && tableAnalyzesPassively(catalog, {identifier->name_parts[0], identifier->name_parts[1]}, depth + 1);
        });
    }
    return passive;
}

/// A database or table name written as a string or an identifier.
std::optional<String> literalName(const ASTPtr & argument)
{
    if (const auto * literal = argument->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
        return literal->value.safeGet<String>();
    if (const auto * identifier = argument->as<ASTIdentifier>())
        return identifier->name();
    return std::nullopt;
}

/// `StorageMerge` lists the tables of its database while it is analyzed, so the database must hold no table that does I/O
/// there among those the regular expression matches, other than the `Merge` table `self` itself.
bool mergeSourcesAnalyzePassively(
    const ProbeCatalog & catalog, const String & database, const String & table_regexp, size_t depth,
    const std::pair<String, String> * self = nullptr)
{
    if (!catalog.listed_databases.contains(database) || !databaseResolvesLocally(catalog, database))
        return false;
    std::optional<OptimizedRegularExpression> regexp;
    try
    {
        regexp.emplace(table_regexp);
    }
    catch (const Exception &)
    {
        /// The server cannot compile it either, so the probe would only fail.
        return false;
    }
    return std::ranges::all_of(catalog.tables, [&](const auto & entry)
    {
        return entry.first.first != database || (self && entry.first == *self) || !regexp->match(entry.first.second)
            || tableAnalyzesPassively(catalog, entry.first, depth + 1);
    });
}

/// Whether the analyzer resolves this table without I/O. It looks the table up in its database, calls
/// `updateExternalDynamicMetadataIfExists`, and takes its metadata and a storage snapshot, which these engines keep in
/// memory: the `MergeTree` family (its parts), the Log family, `Memory`, `Null`, `Set`, `Join`, `View` (a probe does not
/// inline it), `Dictionary` (it loads the dictionary on read only) and `Distributed` (it connects to shards on read only).
/// A materialized view takes its target's metadata, an `Alias` its target's, `Merge` lists its source tables, and a
/// table created `AS` a table function builds that function's storage. A data lake refreshes its metadata from storage,
/// an object storage table may list it for a hive-partitioning sample, `SQLite` opens its file, and `Buffer` resolves
/// its destination: any engine not named here keeps the query unprobed.
bool tableAnalyzesPassively(const ProbeCatalog & catalog, const std::pair<String, String> & table, size_t depth)
{
    static const std::set<std::string_view> passive
        = {"Log", "TinyLog", "StripeLog", "Memory", "Null", "Set", "Join", "View", "Dictionary", "Distributed"};
    /// The server refuses a cycle of views and `Merge` tables; this only bounds the walk.
    if (depth > 16 || !databaseResolvesLocally(catalog, table.first))
        return false;
    if (DatabaseCatalog::isPredefinedDatabase(table.first))
    {
        /// A `System*` table is built at startup with a fixed structure; the `system.all_*` logs are `Proxy` tables.
        const auto & tables = catalog.predefined_tables();
        const auto it = tables.find(table);
        if (it == tables.end())
            return false;
        const auto & [engine, create_query] = it->second;
        if (engine.starts_with("System"))
            return true;
        /// Any other table there may be a user's, with its own ALIAS columns.
        const ASTPtr ast = tryParseCreate(create_query);
        const auto * create = ast ? ast->as<ASTCreateQuery>() : nullptr;
        return create && aliasColumnsAnalyzePassively(*create, catalog, depth)
            && (engine.ends_with("MergeTree") || passive.contains(engine));
    }
    const auto it = catalog.tables.find(table);
    if (it == catalog.tables.end())
        return false;
    const auto & [engine, create_query, target] = it->second;
    const ASTPtr ast = tryParseCreate(create_query);
    const auto * create = ast ? ast->as<ASTCreateQuery>() : nullptr;
    if (!create || !aliasColumnsAnalyzePassively(*create, catalog, depth))
        return false;
    if (create->as_table_function)
    {
        const auto * function = create->as_table_function->as<ASTFunction>();
        return function && tableFunctionAnalyzesPassively(*function, catalog, depth + 1);
    }
    if (engine.ends_with("MergeTree") || passive.contains(engine))
        return true;
    if (engine == "MaterializedView")
        return !target.first.empty() && tableAnalyzesPassively(catalog, target, depth + 1);
    const auto * storage = create->storage ? create->storage->engine : nullptr;
    const ASTs arguments = storage && storage->arguments ? storage->arguments->children : ASTs{};
    if (engine == "Alias")
    {
        /// `Alias(database, table)`, or `Alias(table)` with an optional `database.` prefix.
        std::optional<std::pair<String, String>> alias_target;
        if (arguments.size() == 2)
        {
            const auto database = literalName(arguments[0]);
            const auto name = literalName(arguments[1]);
            if (database && name)
                alias_target.emplace(*database, *name);
        }
        else if (const auto name = arguments.size() == 1 ? literalName(arguments[0]) : std::nullopt)
        {
            const size_t dot = name->find('.');
            alias_target = dot == String::npos ? std::pair(table.first, *name)
                                               : std::pair(name->substr(0, dot), name->substr(dot + 1));
        }
        return alias_target && tableAnalyzesPassively(catalog, *alias_target, depth + 1);
    }
    if (engine != "Merge" || arguments.size() != 2)
        return false;
    const auto database = literalName(arguments[0]);
    const auto * regexp = arguments[1]->as<ASTLiteral>();
    return database && regexp && regexp->value.getType() == Field::Types::String
        && mergeSourcesAnalyzePassively(catalog, *database, regexp->value.safeGet<String>(), depth + 1, &table);
}

/// Whether the defaults of the structure a table function reads, which the server parses and folds, pass the probe's checks,
/// failing for a structure this client cannot parse, or cannot fold as the server does (`null` and `generateRandom` fold one).
bool structureAnalyzesPassively(const ASTFunction & function, const ContextPtr & context)
{
    const auto is = [&](std::string_view name) { return equalsCaseInsensitive(function.name, name); };
    const ASTs arguments = function.arguments ? function.arguments->children : ASTs{};
    /// `values` reads its first argument as a structure only when it is a literal and rows follow it.
    size_t position = arguments.size();
    if (is("url") || is("executable"))
        position = 2;
    else if (is("input") || is("null") || is("generateRandom") || (is("values") && arguments.size() > 1))
        position = 0;
    if (position >= arguments.size() || arguments[position]->as<ASTSetQuery>())
        return true;
    std::optional<Field> structure;
    if (const auto * literal = arguments[position]->as<ASTLiteral>())
        structure = literal->value;
    else if (is("values"))
        return true;
    else
        structure = tryFoldStructureArgument(arguments[position], context);
    if (!structure)
        return false;
    if (structure->getType() != Field::Types::String || equalsCaseInsensitive(structure->safeGet<String>(), "auto"))
        return true;
    ASTPtr columns;
    try
    {
        ParserColumnDeclarationList parser;
        columns = parseQuery(parser, structure->safeGet<String>(), 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
    }
    catch (const Exception &)
    {
        return false;
    }
    bool passive = true;
    for (const auto & child : columns->children)
        if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getDefaultExpression())
            forEachNode(*column->getDefaultExpression(), [&](const IAST & node)
            {
                const auto * call = node.as<ASTFunction>();
                passive = passive && !node.as<ASTSubquery>() && (!call || functionAnalyzesPassively(*call, context));
            });
    return passive;
}

/// Whether the storage of a table function builds and analyzes without I/O, including the tables `merge` and `loop` read.
bool tableFunctionAnalyzesPassively(const ASTFunction & function, const ProbeCatalog & catalog, size_t depth)
{
    const ASTs arguments = function.arguments ? function.arguments->children : ASTs{};
    if (equalsCaseInsensitive(function.name, "merge"))
    {
        const auto database = arguments.size() == 2 ? literalName(arguments[0]) : std::nullopt;
        const auto * regexp = arguments.size() == 2 ? arguments[1]->as<ASTLiteral>() : nullptr;
        return database && regexp && regexp->value.getType() == Field::Types::String
            && mergeSourcesAnalyzePassively(catalog, *database, regexp->value.safeGet<String>(), depth + 1);
    }
    if (equalsCaseInsensitive(function.name, "loop"))
    {
        /// `loop(database.table)` or `loop(database, table)`.
        std::optional<std::pair<String, String>> source;
        if (const auto * identifier = arguments.size() == 1 ? arguments[0]->as<ASTIdentifier>() : nullptr;
            identifier && identifier->name_parts.size() == 2)
            source.emplace(identifier->name_parts[0], identifier->name_parts[1]);
        else if (arguments.size() == 2)
        {
            const auto database = literalName(arguments[0]);
            const auto name = literalName(arguments[1]);
            if (database && name)
                source.emplace(*database, *name);
        }
        return source && tableAnalyzesPassively(catalog, *source, depth + 1);
    }
    return tableFunctionIsGeneratorOrPassive(function) && structureAnalyzesPassively(function, catalog.context);
}

/// Whether the analyzer can resolve this function without I/O. It folds a function whose arguments are all constant, and
/// its passes ask a function about itself: a dictionary function then loads the dictionary from its source (the
/// injective-function and inverse-lookup passes do so even for a column argument), `joinGet` and `hasColumnInTable` look
/// up a table named in a string, `file` reads a file and the `filesystem*` functions query a disk. These are refused by
/// name, before `FunctionFactory` builds them in this process. Any other function is passive only when it is deterministic.
bool functionAnalyzesPassively(const ASTFunction & function, const ContextPtr & context)
{
    const String & name = function.name;
    for (std::string_view prefix : {"dict", "joinGet", "hasColumnInTable", "filesystem"})
        if (startsWithCaseInsensitive(name, prefix))
            return false;
    if (equalsCaseInsensitive(name, "file"))
        return false;
    try
    {
        /// An aggregate or window function is not folded, and a lambda is not a function.
        if (name == "lambda" || AggregateFunctionFactory::instance().isAggregateFunctionName(name))
            return true;
        const auto resolver = FunctionFactory::instance().tryGet(name, context);
        return resolver && resolver->isDeterministic();
    }
    catch (const Exception &)
    {
        /// A function this process cannot build, such as an experimental one, is not known to be passive.
        return false;
    }
}

/// Whether analyzing `query` on the source server stays inside it: every table it reads (directly, as the set of an `IN`,
/// or through `merge` and `loop`) and every table function and function in it is passive to analyze.
bool analysisStaysOnServer(const IAST & query, const ProbeCatalog & catalog, const ContextPtr & context)
{
    if (!analyzesOnlyLocally(query))
        return false;
    std::set<String> cte_names;
    std::set<const IAST *> table_functions;
    forEachNode(query, [&](const IAST & node)
    {
        if (const auto * with = node.as<ASTWithElement>())
            cte_names.insert(with->name);
        else if (const auto * table_expression = node.as<ASTTableExpression>(); table_expression && table_expression->table_function)
            table_functions.insert(table_expression->table_function.get());
    });
    /// A table the analyzer resolves by name. A database-less name is a CTE; the stored query names the database of every table.
    const auto reads_passively = [&](const IAST & name_node)
    {
        /// A table in FROM is an `ASTTableIdentifier`, and `as` matches the exact class, so both are tried.
        const ASTIdentifier * identifier = name_node.as<ASTTableIdentifier>();
        if (!identifier)
            identifier = name_node.as<ASTIdentifier>();
        if (!identifier || identifier->name_parts.empty() || identifier->name_parts.size() > 2)
            return false;
        if (identifier->name_parts.size() == 1)
            return cte_names.contains(identifier->name_parts[0]);
        const std::pair<String, String> table(identifier->name_parts[0], identifier->name_parts[1]);
        return !catalog.refresh_targets.contains(table) && tableAnalyzesPassively(catalog, table, 0);
    };
    bool passive = true;
    forEachNode(query, [&](const IAST & node)
    {
        if (!passive)
            return;
        if (const auto * table_expression = node.as<ASTTableExpression>())
        {
            const auto * function = table_expression->table_function ? table_expression->table_function->as<ASTFunction>() : nullptr;
            if (table_expression->database_and_table_name)
                passive = reads_passively(*table_expression->database_and_table_name);
            else if (function)
                passive = tableFunctionAnalyzesPassively(*function, catalog, 0);
        }
        else if (const auto * function = node.as<ASTFunction>(); function && !table_functions.contains(&node))
        {
            const ASTs arguments = function->arguments ? function->arguments->children : ASTs{};
            if (functionIsInOrGlobalInOperator(function->name) && arguments.size() == 2
                && (arguments[1]->as<ASTIdentifier>() || arguments[1]->as<ASTTableIdentifier>()))
                passive = reads_passively(*arguments[1]);
            passive = passive && functionAnalyzesPassively(*function, context);
        }
    });
    return passive;
}

/// The registered name behind a function alias, so `caseWithoutExpr` counts as `multiIf`.
String resolveFunctionAlias(const String & name)
{
    const auto & factory = FunctionFactory::instance();
    return factory.isAlias(name) ? factory.aliasTo(name) : name;
}

/// The typing settings that can change the result type of a function call in `ast`.
std::set<String> typingSettingsCarriedBy(const IAST & ast)
{
    std::set<String> res;
    forEachNode(ast, [&](const IAST & node)
    {
        const auto * function = node.as<ASTFunction>();
        if (!function)
            return;
        const String function_name = resolveFunctionAlias(function->name);
        for (const auto * name : {"if", "multiIf", "coalesce", "ifNull", "ifNotFinite", "array", "map"})
            if (equalsCaseInsensitive(function_name, name))
                res.insert("allow_lossy_numeric_supertype");
        /// Any element name lookup can depend on the names `tuple` gives, so every `tuple` with arguments is a carrier.
        if (equalsCaseInsensitive(function->name, "tuple") && function->arguments && !function->arguments->children.empty())
            res.insert("enable_named_columns_in_function_tuple");
    });
    return res;
}

/// Adds the typing settings of the stored queries that reading the tables `query` names analyzes: the query of a view and
/// the ALIAS columns. A table that the dump does not know adds every typing setting. The known ALIAS columns of the tables
/// `query` itself names, which analyzing `query` expands in place, unlike a view, also add to `expanded`.
void addTypingSettingsOfReads(
    const IAST & query, const String & database, const ProbeCatalog & catalog, size_t depth, std::set<String> & out,
    std::set<String> * expanded = nullptr)
{
    const std::set<String> all = {"allow_lossy_numeric_supertype", "enable_named_columns_in_function_tuple"};
    std::set<String> cte_names;
    forEachNode(query, [&](const IAST & node)
    {
        if (const auto * with = node.as<ASTWithElement>())
            cte_names.insert(with->name);
    });
    forEachNode(query, [&](const IAST & node)
    {
        const auto * table_expression = node.as<ASTTableExpression>();
        if (!table_expression || !table_expression->database_and_table_name)
            return;
        const ASTIdentifier * identifier = table_expression->database_and_table_name->as<ASTTableIdentifier>();
        if (!identifier)
            identifier = table_expression->database_and_table_name->as<ASTIdentifier>();
        if (!identifier || identifier->name_parts.empty() || identifier->name_parts.size() > 2
            || (identifier->name_parts.size() == 1 && cte_names.contains(identifier->name_parts[0])))
            return;
        const std::pair<String, String> table = identifier->name_parts.size() == 2
            ? std::pair(identifier->name_parts[0], identifier->name_parts[1])
            : std::pair(database, identifier->name_parts[0]);
        String create_query;
        if (DatabaseCatalog::isPredefinedDatabase(table.first))
        {
            const auto & tables = catalog.predefined_tables();
            const auto it = tables.find(table);
            if (it != tables.end() && it->second.first.starts_with("System"))
                return;
            if (it != tables.end())
                create_query = it->second.second;
        }
        else if (const auto it = catalog.tables.find(table); it != catalog.tables.end())
            create_query = it->second.create_query;
        const ASTPtr ast = depth < 16 ? tryParseCreate(create_query) : nullptr;
        const auto * create = ast ? ast->as<ASTCreateQuery>() : nullptr;
        if (!create)
        {
            out.insert(all.begin(), all.end());
            return;
        }
        if (create->select && !create->is_materialized_view)
        {
            const auto carried = typingSettingsCarriedBy(*create->select);
            out.insert(carried.begin(), carried.end());
            addTypingSettingsOfReads(*create->select, table.first, catalog, depth + 1, out);
        }
        if (create->columns_list && create->columns_list->columns)
            for (const auto & child : create->columns_list->columns->children)
                if (const auto * column = child->as<ASTColumnDeclaration>();
                    column && column->default_specifier == ColumnDefaultSpecifier::Alias && column->getDefaultExpression())
                {
                    const auto carried = typingSettingsCarriedBy(*column->getDefaultExpression());
                    out.insert(carried.begin(), carried.end());
                    if (expanded)
                        expanded->insert(carried.begin(), carried.end());
                }
    });
}

/// Whether the validator of a secondary index of this type refuses a type that holds `Variant` or `Dynamic`.
/// The one of `set` checks no type.
bool indexRefusesMixedTypes(const String & type)
{
    for (const auto * name : {"minmax", "bloom_filter", "ngrambf_v1", "tokenbf_v1", "sparse_grams", "vector_similarity", "text"})
        if (equalsCaseInsensitive(type, name))
            return true;
    return false;
}

/// For the settings that change how `if`, `array`, `tuple` and the like type their result, picks for each table the values all its
/// analyzed expressions analyze with together, else warns and keeps the dump session's, and warns when its storage needs non-defaults.
void markTypingSettings(
    std::vector<TableInfo> & tables, const std::map<String, bool> & session_values, const std::map<String, bool> & default_values,
    const AnalyzesOnSource & analyzes_on_source, const ProbeCatalog & catalog, const NamedCollectionsReader & named_collections,
    std::ostream & err)
{
    for (auto & table : tables)
    {
        if (!table.emit)
            continue;
        const ASTPtr ast = tryParseCreate(table.create_query);
        const auto * create = ast ? ast->as<ASTCreateQuery>() : nullptr;
        /// A plain view's query is not analyzed at CREATE.
        if (!create || (create->select && !create->is_materialized_view))
            continue;

        /// CREATE runs each scalar subquery of a constraint, not an `IN` set or `exists` argument, and so does every ATTACH.
        std::vector<const IAST *> constraint_subqueries;
        if (create->columns_list && create->columns_list->constraints)
        {
            std::set<const IAST *> not_run;
            forEachNode(*create->columns_list->constraints, [&](const IAST & node)
            {
                const auto * function = node.as<ASTFunction>();
                if (!function || !function->arguments)
                    return;
                const auto & arguments = function->arguments->children;
                if (functionIsInOrGlobalInOperator(function->name) && arguments.size() >= 2 && arguments[1]->as<ASTSubquery>())
                    not_run.insert(arguments[1].get());
                else if (function->name == "exists" && !arguments.empty() && arguments[0]->as<ASTSubquery>())
                    not_run.insert(arguments[0].get());
            });
            std::function<void(const IAST &)> collect_subqueries = [&](const IAST & node)
            {
                if (not_run.contains(&node))
                    return;
                if (node.as<ASTSubquery>() && !node.children.empty())
                    constraint_subqueries.push_back(&node);
                else
                    for (const auto & child : node.children)
                        collect_subqueries(*child);
            };
            collect_subqueries(*create->columns_list->constraints);
        }
        std::set<String> own_carried = typingSettingsCarriedBy(*ast);
        std::vector<ASTPtr> structures;
        String unreadable_collection;
        if (const auto * function = create->as_table_function ? create->as_table_function->as<ASTFunction>() : nullptr)
            structures = tableFunctionStructures(*function, catalog.context, named_collections, &unreadable_collection);
        /// The dependency loop cannot read that structure either, so this one warning covers its ordering too.
        if (!unreadable_collection.empty())
            err << "Warning: " << backQuoteIfNeed(table.database) << "." << backQuoteIfNeed(table.name)
                << " may read its structure from named collection " << backQuoteIfNeed(unreadable_collection)
                << ", whose values this session cannot read, so the dump does not order it after what the defaults of that structure "
                << "read, nor set the typing settings they need.\n";
        for (const auto & structure : structures)
        {
            const auto carried = typingSettingsCarriedBy(*structure);
            own_carried.insert(carried.begin(), carried.end());
        }
        /// The probes do not inline a view, so the stored queries that such a subquery reads stay unproven.
        std::set<String> read_carried;
        for (const auto * subquery : constraint_subqueries)
            addTypingSettingsOfReads(*subquery, table.database, catalog, 0, read_carried);
        /// A materialized view's SELECT, and so its probe, expands the ALIAS columns it reads.
        std::set<String> expanded_carried;
        if (create->is_materialized_view && create->select)
        {
            std::set<String> select_read_carried;
            addTypingSettingsOfReads(*create->select, table.database, catalog, 0, select_read_carried, &expanded_carried);
        }
        std::set<String> carried_names = own_carried;
        carried_names.insert(read_carried.begin(), read_carried.end());
        carried_names.insert(expanded_carried.begin(), expanded_carried.end());
        const std::vector<String> carried(carried_names.begin(), carried_names.end());
        if (carried.empty())
            continue;

        /// CREATE analyzes defaults and a view's SELECT with the session's settings, and the storage expressions with both the
        /// session's and the server's own, so a SET reaches every expression.
        std::set<const IAST *> carriers;
        std::set<const IAST *> probed_carriers;
        auto collect_carriers = [](const IAST & root, std::set<const IAST *> & out)
        {
            forEachNode(root, [&](const IAST & node)
            {
                const auto * function = node.as<ASTFunction>();
                if (!function)
                    return;
                const String function_name = resolveFunctionAlias(function->name);
                for (const auto * name : {"if", "multiIf", "coalesce", "ifNull", "ifNotFinite", "array", "map", "tuple", "tupleElement"})
                    if (equalsCaseInsensitive(function_name, name))
                        out.insert(&node);
            });
        };
        collect_carriers(*ast, carriers);
        const String table_relation = backQuoteIfNeed(table.database) + "." + backQuoteIfNeed(table.name);
        String session_relation = table_relation;
        String storage_relation = table_relation;
        if (create->is_materialized_view && create->select)
        {
            session_relation = "(" + create->select->formatWithSecretsOneLine() + ")";
            collect_carriers(*create->select, probed_carriers);
            /// The inner table's columns are stored, so its storage expressions are checked on them, not on the SELECT.
            String columns;
            if (create->columns_list && create->columns_list->columns)
                for (const auto & child : create->columns_list->columns->children)
                    if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType())
                        columns += String(columns.empty() ? "SELECT " : ", ") + "materialize(defaultValueOfTypeName("
                            + quoteString(column->getType()->formatWithSecretsOneLine()) + ")) AS " + backQuoteIfNeed(column->name);
            storage_relation = columns.empty() ? session_relation : "(" + columns + ")";
        }
        std::vector<String> session_expressions;
        std::vector<String> storage_expressions;
        std::vector<String> projection_probes;
        std::vector<String> constraint_probes;
        auto add = [&](const IAST * part, const String & text, std::vector<String> & to)
        {
            std::set<const IAST *> found;
            collect_carriers(*part, found);
            if (found.empty())
                return;
            probed_carriers.insert(found.begin(), found.end());
            to.push_back(text);
        };
        if (create->columns_list)
        {
            if (create->columns_list->columns)
                for (const auto & child : create->columns_list->columns->children)
                {
                    const auto * column = child->as<ASTColumnDeclaration>();
                    if (!column)
                        continue;
                    if (const auto expression = column->getDefaultExpression())
                    {
                        String text = expression->formatWithSecretsOneLine();
                        if (column->getType())
                            text = "CAST(" + text + ", " + quoteString(column->getType()->formatWithSecretsOneLine()) + ")";
                        add(expression.get(), text, session_expressions);
                    }
                    if (const auto ttl = column->getTTL())
                        add(ttl.get(), ttl->formatWithSecretsOneLine(), storage_expressions);
                }
            if (create->columns_list->indices)
                for (const auto & child : create->columns_list->indices->children)
                    if (const auto * index = child->as<ASTIndexDeclaration>(); index && index->getExpression())
                    {
                        String text = index->getExpression()->formatWithSecretsOneLine();
                        /// Such an index cannot hold `Variant` or `Dynamic`, so its probe fails analysis on such a type.
                        if (const auto type = index->getType(); type && indexRefusesMixedTypes(type->name))
                            text = "CAST(1, if(match(toTypeName(" + text
                                + "), '(^|[(, ])(Variant[(]|Dynamic)'), 'NotAllowedInIndex', 'UInt8'))";
                        add(index->getExpression().get(), text, storage_expressions);
                    }
            /// CREATE analyzes no constraint, but runs its scalar subqueries, which are probed apart from the rest.
            if (create->columns_list->constraints)
            {
                collect_carriers(*create->columns_list->constraints, probed_carriers);
                for (const auto * subquery : constraint_subqueries)
                    add(subquery, subquery->children[0]->formatWithSecretsOneLine(), constraint_probes);
            }
            if (create->columns_list->projections)
                for (const auto & child : create->columns_list->projections->children)
                {
                    const auto * projection = child->as<ASTProjectionDeclaration>();
                    if (projection && projection->index)
                        add(projection->index, projection->index->formatWithSecretsOneLine(), storage_expressions);
                    const auto * query = projection && projection->query ? projection->query->as<ASTProjectionSelectQuery>() : nullptr;
                    if (!query || !query->select())
                        continue;
                    String text = "SELECT " + query->select()->formatWithSecretsOneLine() + " FROM " + storage_relation;
                    if (query->with())
                        text = "WITH " + query->with()->formatWithSecretsOneLine() + " " + text;
                    if (query->where())
                        text += " WHERE " + query->where()->formatWithSecretsOneLine();
                    if (query->groupBy())
                        text += " GROUP BY " + query->groupBy()->formatWithSecretsOneLine();
                    if (query->orderBy())
                        text += " ORDER BY " + query->orderBy()->formatWithSecretsOneLine();
                    add(query, text, projection_probes);
                }
        }
        const ASTStorage * storage = create->is_materialized_view ? create->getTargetInnerEngine(ViewTarget::To) : create->storage;
        if (storage)
        {
            /// A key cannot hold `Variant`, `Dynamic` or `JSON`, so the probe fails analysis on such a type, through the CAST type name.
            for (const auto * key : {storage->order_by, storage->primary_key, storage->partition_by, storage->sample_by})
                if (key)
                    add(key, "CAST(1, if(match(toTypeName(" + key->formatWithSecretsOneLine()
                        + "), '(^|[(, ])(Variant[(]|Dynamic|JSON|Object[(])'), 'NotAllowedInKey', 'UInt8'))", storage_expressions);
            if (storage->ttl_table)
                for (const auto & child : storage->ttl_table->children)
                    if (const auto * element = child->as<ASTTTLElement>())
                    {
                        for (const auto & part : {element->ttl(), element->where()})
                            if (part)
                                add(part.get(), part->formatWithSecretsOneLine(), storage_expressions);
                        /// A GROUP BY TTL aggregates its SET expressions over its keys, so it is probed as that query.
                        String keys;
                        String outputs;
                        for (const auto & key : element->group_by_key)
                            keys += (keys.empty() ? "" : ", ") + key->formatWithSecretsOneLine();
                        for (const auto & assignment : element->group_by_assignments)
                            if (const auto * set = assignment->as<ASTAssignment>())
                                outputs += ", " + set->expression()->formatWithSecretsOneLine();
                        if (!keys.empty())
                            add(element, "SELECT " + keys + outputs + " FROM " + storage_relation + " GROUP BY " + keys, projection_probes);
                    }
            /// An engine argument such as a sharding key or the columns to sum.
            if (storage->engine && storage->engine->arguments)
                for (const auto & argument : storage->engine->arguments->children)
                    add(argument.get(), argument->formatWithSecretsOneLine(), storage_expressions);
        }
        auto select_of = [](const std::vector<String> & expressions, const String & relation)
        {
            String res;
            for (size_t i = 0; i < expressions.size(); ++i)
                res += (i ? ", " : "SELECT ") + expressions[i];
            return res + " FROM " + relation;
        };
        std::vector<String> storage_probes = projection_probes;
        /// The defaults of a structure are analyzed over its own columns.
        for (const auto & structure : structures)
        {
            String columns;
            std::vector<String> defaults;
            for (const auto & child : structure->children)
                if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType())
                {
                    const String type = quoteString(column->getType()->formatWithSecretsOneLine());
                    columns += String(columns.empty() ? "SELECT " : ", ") + "materialize(defaultValueOfTypeName(" + type + ")) AS "
                        + backQuoteIfNeed(column->name);
                    if (const auto expression = column->getDefaultExpression())
                        add(expression.get(), "CAST(" + expression->formatWithSecretsOneLine() + ", " + type + ")", defaults);
                }
            if (!defaults.empty())
                storage_probes.push_back(select_of(defaults, "(" + columns + ")"));
        }
        if (!storage_expressions.empty())
            storage_probes.push_back(select_of(storage_expressions, storage_relation));
        std::vector<String> session_probes = storage_probes;
        if (!session_expressions.empty())
            session_probes.push_back(select_of(session_expressions, session_relation));
        else if (create->is_materialized_view && create->select)
            session_probes.push_back(create->select->formatWithSecretsOneLine());

        /// A carrier outside the probes, or a probe that would run a subquery (see `analyzes_on_source`), leaves no proof.
        auto probes_run_no_subquery = [](const std::vector<String> & probes)
        {
            return std::all_of(probes.begin(), probes.end(), [](const String & probe)
            {
                try
                {
                    ParserSelectWithUnionQuery parser;
                    return !analysisMayRunSubquery(
                        *parseQuery(parser, probe, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS));
                }
                catch (const Exception &)
                {
                    return false;
                }
            });
        };
        const bool can_probe = analyzes_on_source
            && std::includes(probed_carriers.begin(), probed_carriers.end(), carriers.begin(), carriers.end())
            && probes_run_no_subquery(session_probes);
        /// A constraint subquery that cannot be proven leaves the proof of the rest of the table as it is.
        const bool can_probe_constraints = can_probe && read_carried.empty() && probes_run_no_subquery(constraint_probes);

        std::vector<std::pair<String, bool>> values;
        for (const auto & name : carried)
            if (const auto session_value = session_values.find(name); session_value != session_values.end())
                values.emplace_back(name, session_value->second);
        const SettingsChanges gates_on = {{"allow_suspicious_types_in_group_by", Field(true)},
            {"allow_suspicious_types_in_order_by", Field(true)}, {"allow_experimental_correlated_subqueries", Field(true)}};
        SettingsChanges gates_off = gates_on;
        for (auto & gate : gates_off)
            gate.value = Field(false);
        auto analyzes_with = [&](const std::vector<String> & probes, size_t mask, const SettingsChanges & gates)
        {
            SettingsChanges changes = gates;
            for (size_t i = 0; i < values.size(); ++i)
                changes.setSetting(values[i].first, Field(((mask >> i) & 1) != 0));
            return std::all_of(probes.begin(), probes.end(), [&](const String & probe) { return analyzes_on_source(probe, changes); });
        };
        /// The combination, with the fewest settings on, under which every probe analyzes.
        auto find_combination = [&](const std::vector<String> & probes, const SettingsChanges & gates) -> std::optional<size_t>
        {
            for (size_t ones = 0; ones <= values.size(); ++ones)
                for (size_t mask = 0; mask < (size_t{1} << values.size()); ++mask)
                    if (static_cast<size_t>(std::popcount(mask)) == ones && analyzes_with(probes, mask, gates))
                        return mask;
            return std::nullopt;
        };
        /// The analyzer gates are tried off first; a combination that needs one also sets it right before the CREATE.
        std::vector<String> gates_needed;
        auto solve = [&](const std::vector<String> & probes) -> std::optional<size_t>
        {
            gates_needed.clear();
            if (const auto without_gates = find_combination(probes, gates_off))
                return without_gates;
            const auto with_gates = find_combination(probes, gates_on);
            if (with_gates)
                for (const auto & gate : gates_on)
                {
                    SettingsChanges changes = gates_on;
                    changes.setSetting(gate.name, Field(false));
                    if (!analyzes_with(probes, *with_gates, changes))
                        gates_needed.push_back(gate.name);
                }
            return with_gates;
        };
        std::optional<size_t> mask;
        bool constraints_proven = constraint_probes.empty() && read_carried.empty();
        if (can_probe_constraints && !constraint_probes.empty())
        {
            std::vector<String> probes = session_probes;
            probes.insert(probes.end(), constraint_probes.begin(), constraint_probes.end());
            mask = solve(probes);
            constraints_proven = mask.has_value();
        }
        if (!mask && can_probe && !session_probes.empty())
            mask = solve(session_probes);
        /// A setting that only a stored query read by a constraint subquery carries keeps the session's value.
        if (mask)
            for (size_t i = 0; i < values.size(); ++i)
                if (own_carried.contains(values[i].first) || expanded_carried.contains(values[i].first))
                    values[i].second = ((*mask >> i) & 1) != 0;
        const bool unverified = !mask && !values.empty() && (!can_probe || !session_probes.empty());
        if (unverified)
            err << "Warning: the typing settings of " << table_relation
                << " could not be verified, so the dump keeps the session's values.\n";
        else if (!constraints_proven && !values.empty())
            err << "Warning: the typing settings of the constraint subqueries of " << table_relation
                << " could not be verified, so replaying the table or attaching it later may fail.\n";
        size_t default_mask = 0;
        for (size_t i = 0; i < values.size(); ++i)
            default_mask |= size_t{default_values.at(values[i].first)} << i;
        /// A constraint subquery runs again at every ATTACH, under the server's settings profile, as a storage expression does.
        std::vector<String> profile_probes = storage_probes;
        if (constraints_proven)
            profile_probes.insert(profile_probes.end(), constraint_probes.begin(), constraint_probes.end());
        /// Only an answer is a proof: a probe that was not sent fails under every combination.
        if (can_probe && !profile_probes.empty() && !analyzes_with(profile_probes, default_mask, gates_on))
            if (const auto storage_mask = find_combination(profile_probes, gates_on))
            {
                err << "Warning: the storage expressions of " << table_relation;
                for (size_t i = 0; i < values.size(); ++i)
                    err << (i ? ", " : " also need ") << values[i].first << " = " << ((*storage_mask >> i) & 1);
                err << " in the replaying server's settings profile.\n";
            }
        for (const auto & gate : gates_needed)
            values.emplace_back(gate, true);
        table.typing_settings = std::move(values);
    }
}

/// The SET statements that go right before a table's CREATE. A typing setting that an earlier prefix set (`replay_values`) and
/// this table does not pick goes back to the dump session's value, which the dump keeps for what it cannot tell, so the earlier
/// table's value does not leak into this CREATE.
String typingSettingsPrefix(
    const TableInfo & table, const std::map<String, bool> & session_values, std::map<String, bool> & replay_values)
{
    String res;
    for (auto & replayed : replay_values)
    {
        const bool session_value = session_values.at(replayed.first);
        if (replayed.second != session_value
            && std::ranges::none_of(table.typing_settings, [&](const auto & setting) { return setting.first == replayed.first; }))
        {
            replayed.second = session_value;
            res += "SET " + replayed.first + (session_value ? " = 1;\n" : " = 0;\n");
        }
    }
    for (const auto & [name, value] : table.typing_settings)
    {
        res += "SET " + name + (value ? " = 1;\n" : " = 0;\n");
        /// An analyzer gate only allows more, and the prelude may set it for every CREATE.
        if (session_values.contains(name))
            replay_values[name] = value;
    }
    return res;
}

}

void dumpDatabaseSchema(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    ContextPtr context,
    const String & databases,
    const String & exclude_databases,
    const String & output_dir,
    std::ostream & out,
    std::ostream & err)
{
    /// The dump's own queries are ClickHouse SQL and must fail rather than return part of a result.
    /// A value derived from `compatibility` is not sent as the user's change, like an ordinary query.
    Settings internal_settings = context->getSettingsRef();
    if (internal_settings.hasSettingsChangedByCompatibility())
        internal_settings.markSettingsChangedByCompatibilityAsUnchanged();
    internal_settings.set("dialect", String("clickhouse"));
    for (const auto * mode : {"result_overflow_mode", "timeout_overflow_mode", "timeout_overflow_mode_leaf", "read_overflow_mode",
             "read_overflow_mode_leaf", "group_by_overflow_mode", "sort_overflow_mode", "set_overflow_mode", "join_overflow_mode",
             "transfer_overflow_mode", "distinct_overflow_mode"})
        internal_settings.set(mode, String("throw"));
    /// The settings that reshape the result of a SELECT apply to every query of the session, the dump's own catalog reads
    /// too: `executeQueryImpl` wraps such a query for the query-construction ones, so a `filter` leaves an object out of the
    /// dump silently, and an output format `Null` sends no rows at all. The dump resets them for its own queries.
    const Settings default_settings;
    for (const auto * name : {"limit", "offset", "page", "select", "filter", "order", "sort", "additional_result_filter",
             "additional_table_filters", "format", "output_format", "default_format"})
        internal_settings.set(name, default_settings.get(name));
    auto dump_context = Context::createCopy(context);
    dump_context->setSettings(internal_settings);
    context = dump_context;

    std::vector<String> database_list = splitDatabaseList(databases);
    std::vector<String> exclude_list = splitDatabaseList(exclude_databases);

    /// A selector that was given but names nothing must not broaden the dump: this surface decides
    /// which schemas leave the server, so malformed input fails closed instead of meaning "all".
    if (!databases.empty() && database_list.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `--dump-schema` database list {} contains no database names", quoteString(databases));
    if (!exclude_databases.empty() && exclude_list.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `--dump-schema-exclude` database list {} contains no database names", quoteString(exclude_databases));

    if (!database_list.empty() && !exclude_list.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`--dump-schema` with an explicit database list cannot be combined with `--dump-schema-exclude`");

    /// Materialized-view target columns are required to hide inner storage and order explicit targets.
    std::vector<String> system_tables_columns = fetchStringColumn(connection, timeouts, client_info,
        "SELECT name FROM system.columns WHERE database = 'system' AND table = 'tables'", context->getSettingsRef());
    std::set<String> system_tables_column_set(system_tables_columns.begin(), system_tables_columns.end());
    if (!system_tables_column_set.contains("target_database") || !system_tables_column_set.contains("target_table"))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "`--dump-schema` requires a server whose `system.tables` has `target_database` and `target_table` "
            "(added in 26.6); this server does not have them, and a dump taken without them would not replay");

    const auto database_info = fetchDatabaseInfo(connection, timeouts, client_info, context->getSettingsRef());
    std::vector<String> all_databases;
    all_databases.reserve(database_info.size());
    for (const auto & entry : database_info)
        all_databases.push_back(entry.first);

    std::vector<String> target_databases;
    if (!database_list.empty())
    {
        String missing;
        String predefined;
        for (const auto & db : database_list)
        {
            if (std::find(all_databases.begin(), all_databases.end(), db) == all_databases.end())
            {
                if (!missing.empty())
                    missing += ", ";
                missing += backQuoteIfNeed(db);
            }
            else if (DatabaseCatalog::isPredefinedDatabase(db))
            {
                if (!predefined.empty())
                    predefined += ", ";
                predefined += backQuoteIfNeed(db);
            }
            else
                target_databases.push_back(db);
        }
        if (!missing.empty())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database(s) {} do not exist", missing);
        /// The all-databases path skips these; naming one explicitly would emit a CREATE DATABASE
        /// that fails to replay, because the database already exists on every server.
        if (!predefined.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database(s) {} are predefined and cannot be dumped", predefined);

        std::sort(target_databases.begin(), target_databases.end());
        target_databases.erase(std::unique(target_databases.begin(), target_databases.end()), target_databases.end());
    }
    else
    {
        /// A typo here would silently include the database the user meant to leave out, so an
        /// exclude name is validated the way the explicit include list is: it must exist.
        String missing_excludes;
        for (const auto & db : exclude_list)
        {
            if (std::find(all_databases.begin(), all_databases.end(), db) == all_databases.end())
            {
                if (!missing_excludes.empty())
                    missing_excludes += ", ";
                missing_excludes += backQuoteIfNeed(db);
            }
        }
        if (!missing_excludes.empty())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE,
                "Database(s) {} in `--dump-schema-exclude` do not exist", missing_excludes);

        std::set<String> exclude_set(exclude_list.begin(), exclude_list.end());
        /// `all_databases` is sorted, so filtering it keeps `target_databases` sorted too.
        for (const auto & db : all_databases)
            if (!DatabaseCatalog::isPredefinedDatabase(db) && !exclude_set.contains(db))
                target_databases.push_back(db);
    }

    std::map<String, String> create_database_query_by_db;
    for (const auto & db : target_databases)
    {
        /// Backup serializes its locator as a quoted string that its CREATE path rejects.
        if (equalsCaseInsensitive(database_info.at(db).engine, "Backup"))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Cannot dump database {} for --dump-schema: SHOW CREATE DATABASE for the Backup engine is not replayable",
                backQuoteIfNeed(db));

        std::vector<String> create_database_query = fetchStringColumn(
            connection, timeouts, client_info, "SHOW CREATE DATABASE " + backQuoteIfNeed(db), context->getSettingsRef());
        if (create_database_query.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Expected one row from SHOW CREATE DATABASE {}, got {}", backQuoteIfNeed(db), create_database_query.size());

        /// Every server is born with `default`, so its CREATE must tolerate the existing one:
        /// a bare replay would otherwise stop on DATABASE_ALREADY_EXISTS before any user object.
        if (db == "default" && create_database_query.front().starts_with("CREATE DATABASE "))
        {
            create_database_query.front() = "CREATE DATABASE IF NOT EXISTS "
                + create_database_query.front().substr(std::string_view("CREATE DATABASE ").size());
            /// The replay keeps the target's own `default`, so another engine of it is not recreated.
            /// `Overlay` is how clickhouse-local shows its own `default`.
            if (const auto & engine = database_info.at(db).engine; engine != "Atomic" && engine != "Ordinary" && engine != "Overlay")
                err << "Warning: database `default` has engine " << engine << ", but the dump creates it with IF NOT EXISTS, "
                    << "so a replay keeps the existing `default` of the target with its own engine.\n";
        }
        create_database_query_by_db.emplace(db, std::move(create_database_query.front()));
    }

    /// Database CREATEs that need another database first; the ones outside the dump are reported.
    std::map<String, std::set<String>> database_prerequisites;
    for (const auto & db : target_databases)
        for (const auto & source : overlaySourceDatabases(db, create_database_query_by_db.at(db), context))
        {
            database_prerequisites[db].insert(source);
            if (!std::binary_search(target_databases.begin(), target_databases.end(), source) && !DatabaseCatalog::isPredefinedDatabase(source))
                err << "Warning: database " << backQuoteIfNeed(db) << " is an Overlay of database " << backQuoteIfNeed(source)
                    << ", which is outside the dumped database(s) and will not be created by this dump; replaying this dump into a "
                    << "fresh instance requires it to already exist.\n";
        }
    const std::vector<String> database_create_order
        = orderDatabasesByDependencies(target_databases, {}, database_prerequisites).value_or(target_databases);

    /// Names the source server actually has and still acts on, used to filter the replay prelude below.
    std::vector<String> server_setting_names = fetchStringColumn(
        connection, timeouts, client_info, "SELECT name FROM system.settings WHERE NOT is_obsolete", context->getSettingsRef());
    std::set<String> settings_known_to_server(server_setting_names.begin(), server_setting_names.end());

    /// `EXPLAIN QUERY TREE` runs the analyzer only, so it creates nothing on the source. Callers do not ask about a query whose
    /// analysis runs a subquery, and a query whose analysis may do I/O is not asked (see `analysisStaysOnServer`). The settings
    /// go in the query text, because `LocalConnection` drops the settings argument.
    ProbeCatalog probe_catalog;
    probe_catalog.context = context;
    probe_catalog.databases = &database_info;
    probe_catalog.predefined_tables = [&, cached = std::optional<PredefinedTables>{}]() mutable
        -> const PredefinedTables &
    {
        if (cached)
            return *cached;
        cached.emplace();
        executeQuery(connection, timeouts, client_info,
            "SELECT database, name, engine, create_table_query FROM system.tables "
            "WHERE database IN ('system', 'information_schema', 'INFORMATION_SCHEMA') AND NOT is_temporary",
            [&](const Block & block)
            {
                if (block.empty())
                    return;
                const Block full = unwrapColumns(block);
                const auto & database_column = typeid_cast<const ColumnString &>(*full.getByPosition(0).column);
                const auto & name_column = typeid_cast<const ColumnString &>(*full.getByPosition(1).column);
                const auto & engine_column = typeid_cast<const ColumnString &>(*full.getByPosition(2).column);
                const auto & create_column = typeid_cast<const ColumnString &>(*full.getByPosition(3).column);
                for (size_t i = 0; i < database_column.size(); ++i)
                    cached->emplace(
                        std::pair(database_column[i].safeGet<String>(), name_column[i].safeGet<String>()),
                        std::pair(engine_column[i].safeGet<String>(), create_column[i].safeGet<String>()));
            }, context->getSettingsRef());
        return *cached;
    };
    const std::vector<String> user_defined_function_names = fetchStringColumn(connection, timeouts, client_info,
        "SELECT name FROM system.functions WHERE origin != 'System'", context->getSettingsRef());
    const std::set<String> user_defined_functions(user_defined_function_names.begin(), user_defined_function_names.end());
    /// Under `analyzer_inline_views` the analyzer replaces a view that a query reads with the view's own query, and runs
    /// the scalar subqueries in it, so every probe turns the setting off. A server that does not know it does not inline.
    const bool server_inlines_views = settings_known_to_server.contains("analyzer_inline_views");
    const AnalyzesOnSource analyzes_on_source = [&](const String & select_query, const SettingsChanges & gate_changes)
    {
        SettingsChanges changes = gate_changes;
        if (server_inlines_views)
            changes.setSetting("analyzer_inline_views", Field(false));
        ASTPtr ast;
        try
        {
            ParserSelectWithUnionQuery parser;
            ast = parseQuery(parser, select_query, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        }
        catch (const Exception &)
        {
            /// A query this process cannot parse cannot be shown to stay inside the source server.
            return false;
        }
        /// The analyzer expands a user-defined function body, which may run a scalar subquery, and a view, if a SETTINGS
        /// clause of the query itself names `analyzer_inline_views`, so such a query is not asked.
        bool expands_other_query = false;
        forEachNode(*ast, [&](const IAST & node)
        {
            if (const auto * function = node.as<ASTFunction>(); function && user_defined_functions.contains(function->name))
                expands_other_query = true;
            else if (const auto * set_query = node.as<ASTSetQuery>(); set_query && set_query->changes.tryGet("analyzer_inline_views"))
                expands_other_query = true;
        });
        if (expands_other_query || !analysisStaysOnServer(*ast, probe_catalog, context))
            return false;
        /// A stored query can end with its own SETTINGS clause, so the probe changes go into that clause.
        String query;
        ASTSelectQuery * last = nullptr;
        if (const auto * with_union = ast->as<ASTSelectWithUnionQuery>(); with_union && with_union->list_of_selects
            && !with_union->list_of_selects->children.empty())
            last = with_union->list_of_selects->children.back()->as<ASTSelectQuery>();
        if (last && last->settings())
        {
            auto & set_query = last->settings()->as<ASTSetQuery &>();
            for (const auto & change : changes)
            {
                const Field value = UInt64(change.value.safeGet<bool>() ? 1 : 0);
                if (auto * existing = set_query.changes.tryGet(change.name))
                    *existing = value;
                else
                    set_query.changes.emplace_back(change.name, value);
            }
            query = "EXPLAIN QUERY TREE " + ast->formatWithSecretsOneLine();
        }
        else
        {
            query = "EXPLAIN QUERY TREE " + select_query + " SETTINGS ";
            for (size_t i = 0; i < changes.size(); ++i)
                query += (i ? ", " : "") + changes[i].name + (changes[i].value.safeGet<bool>() ? " = 1" : " = 0");
        }
        try
        {
            fetchStringColumn(connection, timeouts, client_info, query, context->getSettingsRef());
            return true;
        }
        catch (const Exception &)
        {
            return false;
        }
    };

    /// Shared by the table scan and the prelude, which looks for archive paths in the collections.
    const NamedCollectionsReader named_collections
        = [&, cached = std::optional<NamedCollectionMap>{}]() mutable -> const NamedCollectionMap &
    {
        if (!cached)
        {
            cached.emplace();
            executeQuery(connection, timeouts, client_info,
                "SELECT name, tupleElement(kv, 1), tupleElement(kv, 2) "
                "FROM system.named_collections ARRAY JOIN collection AS kv",
                [&](const Block & block)
                {
                    if (block.empty())
                        return;
                    const Block full = unwrapColumns(block);
                    const auto & name_col = typeid_cast<const ColumnString &>(*full.getByPosition(0).column);
                    const auto & key_col = typeid_cast<const ColumnString &>(*full.getByPosition(1).column);
                    const auto & value_col = typeid_cast<const ColumnString &>(*full.getByPosition(2).column);
                    for (size_t i = 0; i < name_col.size(); ++i)
                        (*cached)[name_col[i].safeGet<String>()].emplace(
                            key_col[i].safeGet<String>(), value_col[i].safeGet<String>());
                }, context->getSettingsRef());
        }
        return *cached;
    };

    std::vector<TableInfo> tables;
    std::vector<size_t> order;
    std::map<String, bool> typing_session_values;
    if (!target_databases.empty())
    {
        /// Databases the dump leaves out but a `merge(REGEXP(...), ...)` in it can still refer to.
        std::set<String> undumped_databases(all_databases.begin(), all_databases.end());
        for (const auto & db : target_databases)
            undumped_databases.erase(db);

        std::map<String, NamedCollectionDependencies> database_named_collections;
        std::set<String> unlisted_databases;
        tables = fetchTables(
            connection,
            timeouts,
            client_info,
            context,
            named_collections,
            target_databases,
            undumped_databases,
            create_database_query_by_db,
            database_info,
            database_named_collections,
            unlisted_databases,
            probe_catalog.tables);
        probe_catalog.listed_databases.insert(target_databases.begin(), target_databases.end());
        probe_catalog.refresh_targets = refreshableViewTargets(probe_catalog.tables);
        reportDependenciesOutsideDumpSet(tables, database_named_collections, target_databases, unlisted_databases, err);
        reportMaskedSecrets(tables, create_database_query_by_db, err);
        order = orderTablesByDependencies(tables);
        markMaterializedViewsNeedingBadSelectGate(tables, context, user_defined_functions, analyzes_on_source, err);

        std::map<String, bool> typing_default_values;
        executeQuery(connection, timeouts, client_info,
            "SELECT name, value, `default` FROM system.settings "
            "WHERE name IN ('allow_lossy_numeric_supertype', 'enable_named_columns_in_function_tuple')",
            [&](const Block & block)
            {
                if (block.empty())
                    return;
                const Block full = unwrapColumns(block);
                const auto & name_column = typeid_cast<const ColumnString &>(*full.getByPosition(0).column);
                const auto & value_column = typeid_cast<const ColumnString &>(*full.getByPosition(1).column);
                const auto & default_column = typeid_cast<const ColumnString &>(*full.getByPosition(2).column);
                for (size_t i = 0; i < name_column.size(); ++i)
                {
                    typing_session_values[name_column[i].safeGet<String>()] = value_column[i].safeGet<String>() != "0";
                    typing_default_values[name_column[i].safeGet<String>()] = default_column[i].safeGet<String>() != "0";
                }
            }, context->getSettingsRef());
        markTypingSettings(
            tables, typing_session_values, typing_default_values, analyzes_on_source, probe_catalog, named_collections, err);
    }

    if (output_dir.empty())
    {
        std::vector<String> dumped_creates;
        for (const auto & db : target_databases)
            dumped_creates.push_back(create_database_query_by_db.at(db));
        for (size_t i : order)
            if (tables[i].emit)
                dumped_creates.push_back(tables[i].create_query);

        out << replaySettingsPrelude(
            settings_known_to_server,
            dumped_creates,
            std::any_of(tables.begin(), tables.end(), [](const TableInfo & table) { return table.emit && table.needs_bad_select_gate; }),
            context,
            analyzes_on_source,
            named_collections);

        for (const auto & db : database_create_order)
            out << create_database_query_by_db.at(db) << ";\n\n";

        /// Stored queries can keep names unqualified and resolve them against the session's current
        /// database, so restore that context whenever the effective database changes.
        String current_database;
        std::map<String, bool> replay_typing_values;
        for (size_t i : order)
        {
            if (!tables[i].emit)
                continue;
            if (tables[i].database != current_database)
            {
                current_database = tables[i].database;
                out << "USE " << backQuoteIfNeed(current_database) << ";\n\n";
            }
            out << typingSettingsPrefix(tables[i], typing_session_values, replay_typing_values) << tables[i].create_query + ";\n\n";
        }
        out.flush();
        if (out.fail())
            throw Exception(ErrorCodes::CANNOT_WRITE_TO_FILE, "Failed writing the schema dump to the output");
        return;
    }

    /// Each database's tables land in their own file, so the files must be replayed in order too.
    std::optional<std::vector<String>> database_order = orderDatabasesByDependencies(target_databases, tables, database_prerequisites);
    if (!database_order)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot dump to `--dump-schema-dir`: these databases have circular cross-database table "
            "dependencies, so no file order would replay correctly; use `--dump-schema` without "
            "`--dump-schema-dir` instead, which orders individual tables directly");
    bool has_cross_database_dependency = std::any_of(tables.begin(), tables.end(), [](const TableInfo & table)
    {
        if (!table.emit)
            return false;
        return std::any_of(table.dependencies.begin(), table.dependencies.end(), [&](const auto & dependency)
        {
            return dependency.first != table.database;
        });
    });

    auto file_path = [&](const String & db)
    {
        return std::filesystem::path(output_dir) / (escapeForFileName(db) + ".sql");
    };
    /// Escaped database names must remain unique on case-insensitive filesystems.
    std::map<String, String> database_by_lowercase_filename;
    for (const auto & db : target_databases)
    {
        String lowercase_filename = file_path(db).filename().string();
        std::transform(lowercase_filename.begin(), lowercase_filename.end(), lowercase_filename.begin(),
            [](unsigned char c) { return std::tolower(c); });
        if (auto [it, inserted] = database_by_lowercase_filename.emplace(lowercase_filename, db); !inserted)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot dump to `--dump-schema-dir`: databases {} and {} would be written to the same file "
                "on a case-insensitive filesystem", backQuoteIfNeed(it->second), backQuoteIfNeed(db));
    }

    std::filesystem::create_directories(output_dir);

    /// The files may be replayed in one session, in the printed order.
    std::map<String, bool> replay_typing_values;
    for (const auto & db : *database_order)
    {
        const auto path = file_path(db);
        std::ofstream file(path);
        if (!file)
            throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open {} for writing", path.string());

        std::vector<String> dumped_creates = {create_database_query_by_db.at(db)};
        for (size_t i : order)
            if (tables[i].emit && tables[i].database == db)
                dumped_creates.push_back(tables[i].create_query);

        file << replaySettingsPrelude(
            settings_known_to_server,
            dumped_creates,
            std::any_of(
                tables.begin(),
                tables.end(),
                [&](const TableInfo & table) { return table.database == db && table.emit && table.needs_bad_select_gate; }),
            context,
            analyzes_on_source,
            named_collections);
        file << create_database_query_by_db.at(db) << ";\n\nUSE " << backQuoteIfNeed(db) << ";\n\n";
        for (size_t i : order)
            if (tables[i].emit && tables[i].database == db)
                file << typingSettingsPrefix(tables[i], typing_session_values, replay_typing_values) << tables[i].create_query << ";\n\n";
        file.flush();
        if (file.fail())
            throw Exception(ErrorCodes::CANNOT_WRITE_TO_FILE, "Failed writing {}", path.string());
    }

    for (const auto & db : *database_order)
        out << "Dumped database " << backQuoteIfNeed(db) << " schema to " << file_path(db).string() << '\n';
    if (has_cross_database_dependency)
        out << "Note: some tables depend on tables in another dumped database; replay these files in the order printed above.\n";
}

}
