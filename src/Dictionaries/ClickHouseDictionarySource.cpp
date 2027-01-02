#include <Dictionaries/ClickHouseDictionarySource.h>
#include <memory>
#include <Client/ConnectionPool.h>
#include <Common/CurrentThread.h>
#include <Common/QueryScope.h>
#include <Common/DateLUTImpl.h>
#include <Common/RemoteHostFilter.h>
#include <Common/SettingsChanges.h>
#include <Processors/Sources/RemoteSource.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <IO/ConnectionTimeouts.h>
#include <Interpreters/Session.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/Context.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Common/logger_useful.h>
#include <QueryPipeline/BlockIO.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/ExternalQueryBuilder.h>
#include <Dictionaries/readInvalidateQuery.h>
#include <Dictionaries/DictionaryFactory.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Dictionaries/getDictionaryConfigurationFromAST.h>
#include <Access/AccessControl.h>
#include <Core/Settings.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <base/EnumReflection.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DICTIONARY_DEFINITION;
    extern const int LOGICAL_ERROR;
    extern const int SETTING_CONSTRAINT_VIOLATION;
    extern const int USER_EXPIRED;
}

namespace
{
    constexpr size_t MAX_CONNECTIONS = 16;

    ConnectionPoolWithFailoverPtr createPool(const ClickHouseDictionarySource::Configuration & configuration)
    {
        if (configuration.is_local)
            return nullptr;

        ConnectionPoolPtrs pools;
        pools.emplace_back(std::make_shared<ConnectionPool>(
            MAX_CONNECTIONS,
            configuration.host,
            configuration.port,
            configuration.db,
            configuration.user,
            configuration.password,
            configuration.proto_send_chunked,
            configuration.proto_recv_chunked,
            configuration.quota_key,
            "", /* cluster */
            "", /* cluster_secret */
            "ClickHouseDictionarySource",
            Protocol::Compression::Enable,
            configuration.secure ? Protocol::Secure::Enable : Protocol::Secure::Disable,
            "" /* bind_host */));

        return std::make_shared<ConnectionPoolWithFailover>(pools, LoadBalancing::RANDOM);
    }

}

ClickHouseDictionarySource::ClickHouseDictionarySource(
    const DictionaryStructure & dict_struct_,
    const Configuration & configuration_,
    const Block & sample_block_,
    ContextMutablePtr context_)
    : update_time{std::chrono::system_clock::from_time_t(0)}
    , dict_struct{dict_struct_}
    , configuration{configuration_}
    , query_builder(std::make_shared<ExternalQueryBuilder>(dict_struct, configuration.db, "", configuration.table, configuration.query, configuration.where, IdentifierQuotingStyle::Backticks))
    , sample_block{sample_block_}
    , context(context_)
    , pool{createPool(configuration)}
    , load_all_query{query_builder->composeLoadAllQuery()}
{
}

ClickHouseDictionarySource::ClickHouseDictionarySource(const ClickHouseDictionarySource & other)
    : update_time{other.update_time}
    , dict_struct{other.dict_struct}
    , configuration{other.configuration}
    , invalidate_query_response{other.invalidate_query_response}
    , query_builder(std::make_shared<ExternalQueryBuilder>(dict_struct, configuration.db, "", configuration.table, configuration.query, configuration.where, IdentifierQuotingStyle::Backticks))
    , sample_block{other.sample_block}
    , context(Context::createCopy(other.context))
    , pool{createPool(configuration)}
    , load_all_query{other.load_all_query}
{
}

std::string ClickHouseDictionarySource::getUpdateFieldAndDate()
{
    if (update_time != std::chrono::system_clock::from_time_t(0))
    {
        time_t hr_time = std::chrono::system_clock::to_time_t(update_time) - configuration.update_lag;
        /// A column that can hold text (its type name contains `String` or `Dynamic`) is compared with local wall-clock text,
        /// any other type with a Unix timestamp (the same instant in any time zone), zero-padded because a shorter number can
        /// be rejected or read as `YYYYMMDD`.
        std::string bound = fmt::format(
            "if(toTypeName({0}) LIKE '%String%' OR toTypeName({0}) LIKE '%Dynamic%', '{1}', '{2:010}')",
            configuration.update_field, DateLUT::instance().timeToString(hr_time), std::max<time_t>(hr_time, 0));
        update_time = std::chrono::system_clock::now();
        return query_builder->composeUpdateQueryWithBound(configuration.update_field, bound);
    }

    update_time = std::chrono::system_clock::now();
    return query_builder->composeLoadAllQuery();
}

BlockIO ClickHouseDictionarySource::loadAll()
{
    return createStreamForQuery(load_all_query);
}

BlockIO ClickHouseDictionarySource::loadUpdatedAll()
{
    String load_update_query = getUpdateFieldAndDate();
    return createStreamForQuery(load_update_query);
}

BlockIO ClickHouseDictionarySource::loadIds(const VectorWithMemoryTracking<UInt64> & ids)
{
    return createStreamForQuery(query_builder->composeLoadIdsQuery(ids));
}


BlockIO ClickHouseDictionarySource::loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows)
{
    String query = query_builder->composeLoadKeysQuery(key_columns, requested_rows, ExternalQueryBuilder::CLICKHOUSE_IN_WITH_TUPLES);
    return createStreamForQuery(query);
}

bool ClickHouseDictionarySource::isModified() const
{
    if (!configuration.invalidate_query.empty())
    {
        auto response = doInvalidateQuery(configuration.invalidate_query);
        LOG_TRACE(log, "Invalidate query has returned: {}", response);
        return invalidate_query_response.updateAndCheckModified(response);
    }
    return true;
}

bool ClickHouseDictionarySource::hasUpdateField() const
{
    return !configuration.update_field.empty();
}

std::string ClickHouseDictionarySource::toString() const
{
    const std::string & where = configuration.where;
    return "ClickHouse: " + configuration.db + '.' + configuration.table + (where.empty() ? "" : ", where: " + where);
}

namespace
{

struct SourceSQLSecurity
{
    std::optional<SQLSecurityType> type;
    std::optional<String> definer;
};

/// A source that reads from this server and names no credentials has no user to authenticate as.
/// Returns the SQL security its queries run with, or nothing if they run the old way: as the user of the source
/// (`default` with an empty password if it names none), who has to pass the authentication here or on another server.
///
/// A dictionary created by a query has the SQL security written in its definition (`DEFINER` or `NONE`),
/// by default when `access_control_improvements.dictionaries_without_credentials_use_sql_security` is enabled.
/// One created without it keeps the old way, so enabling the setting does not change the existing dictionaries.
/// A dictionary from a configuration file has nobody to be its definer: it is defined by whoever
/// administers the server, so with the setting enabled it reads its source without a user, like `SQL SECURITY NONE`.
SourceSQLSecurity getSQLSecurityOfSource(
    const Poco::Util::AbstractConfiguration & config,
    const std::string & source_config_prefix,
    const ContextPtr & global_context,
    bool created_from_ddl,
    const ClickHouseDictionarySourceEndpoint & endpoint)
{
    if (!created_from_ddl)
    {
        if (endpoint.readsFromThisServerWithoutCredentials()
            && global_context->getAccessControl().doDictionariesWithoutCredentialsUseSQLSecurity())
            return {.type = SQLSecurityType::NONE, .definer = std::nullopt};
        return {};
    }

    /// `source_config_prefix` is the `source` element of the dictionary, see `DictionaryFactory::create`.
    static constexpr std::string_view source_suffix = ".source";
    if (!source_config_prefix.ends_with(source_suffix))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected configuration prefix of a dictionary source: {}", source_config_prefix);
    const auto dictionary_config_prefix = source_config_prefix.substr(0, source_config_prefix.size() - source_suffix.size());

    const auto type_key = dictionary_config_prefix + '.' + dictionary_sql_security_type_key;
    if (!config.has(type_key))
        return {};

    /// The definition says who runs the queries of the source, so nobody else may: neither a user that the source
    /// authenticates, nor the one that another server runs them as. `CREATE DICTIONARY` refuses such a definition,
    /// but the source can be this server on one replica and not on another, a host can start to resolve
    /// to another address, and the named collection of the source can get credentials later.
    if (endpoint.has_credentials)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The dictionary has SQL SECURITY, which sets the user who runs the queries of its ClickHouse source "
            "on this server, but the source has `user` or `password`");
    if (!endpoint.is_local)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The dictionary has SQL SECURITY, which sets the user who runs the queries of its ClickHouse source "
            "on this server, but the source is another server ({}:{})", endpoint.host, endpoint.port);

    const auto type = magic_enum::enum_cast<SQLSecurityType>(config.getString(type_key));
    if (!type || *type == SQLSecurityType::INVOKER)
        throw Exception(ErrorCodes::INCORRECT_DICTIONARY_DEFINITION,
            "Unsupported SQL SECURITY of a dictionary: {}", config.getString(type_key));

    if (*type == SQLSecurityType::NONE)
        return {.type = type, .definer = std::nullopt};

    const auto definer_key = dictionary_config_prefix + '.' + dictionary_sql_security_definer_key;
    if (!config.has(definer_key))
        throw Exception(ErrorCodes::INCORRECT_DICTIONARY_DEFINITION, "A dictionary with SQL SECURITY DEFINER has no definer");

    return {.type = type, .definer = config.getString(definer_key)};
}

}

ContextMutablePtr ClickHouseDictionarySource::createQueryContext() const
{
    if (configuration.sql_security_type)
    {
        /// Like the refresh of a materialized view: nobody authenticated, and the SQL security of the dictionary
        /// says who runs the query. The context is built anew for every query, so the roles, the grants and
        /// the settings profiles that the definer has now apply, as in a new session of the definer.
        /// The changed settings of `context`, which are the ones of the dictionary, are applied on top
        /// within the constraints of the definer.
        StorageInMemoryMetadata sql_security;
        sql_security.sql_security_type = configuration.sql_security_type;
        sql_security.definer = configuration.definer;

        auto query_context = sql_security.getSQLSecurityOverriddenContext(context);

        /// `getSQLSecurityOverriddenContext` drops these as settings of an invoker, but here they are the dictionary's own,
        /// a part of its definition like the `WHERE` of its source. A definer who is not allowed to change one makes the
        /// query fail: clamping it away would load other rows than the dictionary defines.
        const auto & settings_of_dictionary = context->getSettingsRef();
        for (const auto * name : {"additional_table_filters", "additional_result_filter", "url_base", "s3_base"})
        {
            if (!settings_of_dictionary.isChanged(name))
                continue;
            const SettingChange change{name, settings_of_dictionary.get(name)};
            if (configuration.sql_security_type == SQLSecurityType::DEFINER)
                query_context->checkSettingsConstraints(change, SettingSource::QUERY);
            query_context->applySettingChange(change);
        }

        query_context->setQueryKind(ClientInfo::QueryKind::INITIAL_QUERY);
        query_context->setInitiatorVersionIfUnset();
        /// The source query is stored in the dictionary definition: its table names are read as written.
        query_context->setAllowCompoundTableIdentifierQualification(false);
        if (query_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
            query_context->setSetting("enable_case_insensitive_syntax", false);
        return query_context;
    }

    /// The user of `context` is authenticated once, when the source is created, so the expiry of the authentication
    /// method is checked before every query, as in a session. It is 0 if no user is authenticated here.
    if (const time_t valid_until = context->getAuthenticationValidUntil())
    {
        const time_t now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
        if (now > valid_until)
            throw Exception(ErrorCodes::USER_EXPIRED, "Authentication method used by the ClickHouse dictionary source has expired");
    }

    /// Copy context because results of scalar subqueries potentially could be cached
    auto context_copy = Context::createCopy(context);
    context_copy->makeQueryContext();

    /// `context` keeps the roles the user had when the source was created; use the current default roles, like a new session.
    if (configuration.is_local)
        context_copy->setCurrentRolesDefault();

    return context_copy;
}

BlockIO ClickHouseDictionarySource::createStreamForQuery(const String & query)
{
    BlockIO io;

    /// Sample block should not contain first row default values
    auto empty_sample_block = std::make_shared<const Block>(sample_block.cloneEmpty());

    auto context_copy = createQueryContext();

    checkDictionaryQueryIsSelect(query, "Query for ClickHouse dictionary", "Only SELECT query can be used as a dictionary source");

    if (configuration.is_local)
    {
        context_copy->setCurrentQueryId({});

        QueryScope query_scope;
        if (!CurrentThread::getGroup())
            query_scope = QueryScope::create(context_copy);

        io = executeQuery(query, context_copy, QueryFlags{ .internal = true }).second;
        io.query_scope = std::move(query_scope);

        io.pipeline.convertStructureTo(empty_sample_block->getColumnsWithTypeAndName(), context_copy);
    }
    else
    {
        io.pipeline = QueryPipeline(std::make_shared<RemoteSource>(
            std::make_shared<RemoteQueryExecutor>(pool, query, empty_sample_block, std::move(context_copy)), false, false, false));
    }

    return io;
}

std::string ClickHouseDictionarySource::doInvalidateQuery(const std::string & request) const
{
    LOG_TRACE(log, "Performing invalidate query");

    checkDictionaryQueryIsSelect(request, "Invalidate query for ClickHouse dictionary", "Only SELECT query can be used as a dictionary invalidate query");

    auto context_copy = createQueryContext();
    context_copy->setCurrentQueryId("");

    if (configuration.is_local)
    {
        QueryScope query_scope;
        if (!CurrentThread::getGroup())
            query_scope = QueryScope::create(context_copy);

        BlockIO io = executeQuery(request, context_copy, QueryFlags{ .internal = true }).second;
        std::string result;
        io.executeWithCallbacks([&]()
        {
            result = readInvalidateQuery(io.pipeline);
        });
        return result;
    }

    /// The structure of the result is not known in advance, so the executor gets no header
    /// and is read directly, not through a `RemoteSource`.
    RemoteQueryExecutor executor(pool, request, SharedHeader{}, context_copy);
    return readInvalidateQuery(executor);
}

void registerDictionarySourceClickHouse(DictionarySourceFactory & factory);
void registerDictionarySourceClickHouse(DictionarySourceFactory & factory)
{
    auto create_table_source = [=](const String & /*name*/,
                                 const DictionaryStructure & dict_struct,
                                 const Poco::Util::AbstractConfiguration & config,
                                 const std::string & config_prefix,
                                 Block & sample_block,
                                 ContextPtr global_context,
                                 const std::string & default_database,
                                 bool created_from_ddl) -> DictionarySourcePtr
    {
        using Configuration = ClickHouseDictionarySource::Configuration;
        std::optional<Configuration> configuration;

        std::string settings_config_prefix = config_prefix + ".clickhouse";
        auto named_collection = created_from_ddl ? tryGetNamedCollectionWithOverrides(config, settings_config_prefix, global_context) : nullptr;

        if (named_collection)
        {
            validateNamedCollection(
                *named_collection, {}, ValidateKeysMultiset<ExternalDatabaseEqualKeysSet>{
                    "secure", "host", "hostname", "port", "user", "username", "password", "proto_send_chunked", "proto_recv_chunked", "quota_key", "name",
                    "db", "database", "table","query", "where", "invalidate_query", "update_field", "update_lag"});
        }

        const auto endpoint = getClickHouseDictionarySourceEndpoint(config, settings_config_prefix, named_collection.get(), global_context);
        const auto sql_security = getSQLSecurityOfSource(config, config_prefix, global_context, created_from_ddl, endpoint);

        if (named_collection)
        {
            configuration.emplace(Configuration{
                .host = endpoint.host,
                .user = named_collection->getAnyOrDefault<String>({"user", "username"}, "default"),
                .password = named_collection->getOrDefault<SecretString>("password"),
                .proto_send_chunked = named_collection->getOrDefault<String>("proto_send_chunked", "notchunked"),
                .proto_recv_chunked = named_collection->getOrDefault<String>("proto_recv_chunked", "notchunked"),
                .quota_key = named_collection->getOrDefault<String>("quota_key", ""),
                .db = named_collection->getAnyOrDefault<String>({"db", "database"}, default_database),
                .table = named_collection->getOrDefault<String>("table", ""),
                .query = named_collection->getOrDefault<String>("query", ""),
                .where = named_collection->getOrDefault<String>("where", ""),
                .invalidate_query = named_collection->getOrDefault<String>("invalidate_query", ""),
                .update_field = named_collection->getOrDefault<String>("update_field", ""),
                .update_lag = named_collection->getOrDefault<UInt64>("update_lag", 1),
                .port = endpoint.port,
                .is_local = endpoint.is_local,
                .secure = endpoint.secure,
                .sql_security_type = sql_security.type,
                .definer = sql_security.definer,
            });
        }
        else
        {
            configuration.emplace(Configuration{
                .host = endpoint.host,
                .user = config.getString(settings_config_prefix + ".user", "default"),
                .password = SecretString(config.getString(settings_config_prefix + ".password", "")),
                .proto_send_chunked = config.getString(settings_config_prefix + ".proto_caps.send", "notchunked"),
                .proto_recv_chunked = config.getString(settings_config_prefix + ".proto_caps.recv", "notchunked"),
                .quota_key = config.getString(settings_config_prefix + ".quota_key", ""),
                .db = config.getString(settings_config_prefix + ".db", default_database),
                .table = config.getString(settings_config_prefix + ".table", ""),
                .query = config.getString(settings_config_prefix + ".query", ""),
                .where = config.getString(settings_config_prefix + ".where", ""),
                .invalidate_query = config.getString(settings_config_prefix + ".invalidate_query", ""),
                .update_field = config.getString(settings_config_prefix + ".update_field", ""),
                .update_lag = config.getUInt64(settings_config_prefix + ".update_lag", 1),
                .port = endpoint.port,
                .is_local = endpoint.is_local,
                .secure = endpoint.secure,
                .sql_security_type = sql_security.type,
                .definer = sql_security.definer,
            });
        }

        ContextMutablePtr context;
        if (configuration->sql_security_type)
        {
            /// Nobody authenticates: `createQueryContext` sets the user of every query as the SQL security says.
            /// It applies the changed settings of this context on top of the ones of that user, so start
            /// with no changed settings: only the settings of the dictionary are added below.
            context = Context::createCopy(global_context);
            context->setSettings(Settings{});
            context->setClientInterface(ClientInfo::Interface::LOCAL);
        }
        else if (configuration->is_local)
        {
            /// We should set user info even for the case when the dictionary is loaded in-process (without TCP communication).
            Session session(global_context, ClientInfo::Interface::LOCAL);
            session.authenticate(configuration->user, String(configuration->password), Poco::Net::SocketAddress{});
            context = session.makeQueryContext();
        }
        else
        {
            context = Context::createCopy(global_context);

            if (created_from_ddl)
                context->getRemoteHostFilter().checkHostAndPort(configuration->host, toString(configuration->port));
        }

        auto settings_changes = readSettingsFromDictionaryConfig(config, config_prefix);
        if (configuration->is_local && !configuration->sql_security_type)
        {
            /// Keep ignoring unknown names: the clamp throws on them.
            const auto & access_control = context->getAccessControl();
            std::erase_if(settings_changes, [&](const SettingChange & change)
            {
                return change.name != "profile" && !access_control.isSettingNameAllowed(change.name);
            });

            std::optional<Field> filters;
            if (const auto * value = settings_changes.tryGet("additional_table_filters"))
                filters = *value;

            context->clampToSettingsConstraintsRejectingInvalidChanges(settings_changes, SettingSource::QUERY);

            const auto * clamped_filters = settings_changes.tryGet("additional_table_filters");
            if (filters && (!clamped_filters || *clamped_filters != *filters))
            {
                context->checkSettingsConstraints(SettingChange{"additional_table_filters", *filters}, SettingSource::QUERY);
                throw Exception(ErrorCodes::SETTING_CONSTRAINT_VIOLATION,
                    "The settings before additional_table_filters in the settings of the dictionary do not allow its source user to change them");
            }
        }
        context->applySettingsChanges(settings_changes);
        /// The source query is stored in the dictionary definition: its table names are read as written.
        context->setAllowCompoundTableIdentifierQualification(false);
        if (context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
            context->setSetting("enable_case_insensitive_syntax", false);

        String dictionary_name = config.getString(".dictionary.name", "");
        String dictionary_database = config.getString(".dictionary.database", "");

        /// A dictionary must not read itself - it would recurse. That can only happen when the source is
        /// this very server, so the name comparison is meaningful only for a local source: a table on
        /// another server that merely happens to share the dictionary's database and table name is a
        /// different object, and reading it is exactly what the dictionary is for.
        if (configuration->is_local && dictionary_name == configuration->table && dictionary_database == configuration->db)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "ClickHouseDictionarySource table cannot be dictionary table");

        return std::make_unique<ClickHouseDictionarySource>(dict_struct, *configuration, sample_block, context);
    };

    /// `secure` chooses the default port when the collection stores no `port`.
    factory.registerSource("clickhouse", create_table_source, SecretArgumentsSpec{.secret_keys = {"password"}, .destination_keys = {"host", "port", "secure"}, .data_keys = {"db", "database", "table", "query", "where"}, .applies_dictionary_settings = true}, Documentation{
        .description = R"DOCS_MD(
# ClickHouse dictionary source

Example of settings:

<Tabs>
<Tab title="DDL">

```sql
SOURCE(CLICKHOUSE(
    host 'example01-01-1'
    port 9000
    user 'dict_reader'
    password 'dict_reader_password'
    db 'default'
    table 'ids'
    where 'id=10'
    secure 1
    query 'SELECT id, value_1, value_2 FROM default.ids'
));
```

</Tab>
<Tab title="Configuration file">

```xml
<source>
    <clickhouse>
        <host>example01-01-1</host>
        <port>9000</port>
        <user>dict_reader</user>
        <password>dict_reader_password</password>
        <db>default</db>
        <table>ids</table>
        <where>id=10</where>
        <secure>1</secure>
        <query>SELECT id, value_1, value_2 FROM default.ids</query>
    </clickhouse>
</source>
```

</Tab>
</Tabs>
<br/>

Setting fields:

| Setting | Description |
|---------|-------------|
| `host` | The ClickHouse host. If it is a local host, the query is processed without any network activity. To improve fault tolerance, you can create a [Distributed](/reference/engines/table-engines/special/distributed) table and enter it in subsequent configurations. Optional, `localhost` by default. |
| `port` | The port on the ClickHouse server. Optional, the port of this server by default. |
| `user` | Name of the ClickHouse user. Optional, see [below](#sql-security). |
| `password` | Password of the ClickHouse user. Optional, see [below](#sql-security). |
| `db` | Name of the database. |
| `table` | Name of the table. |
| `where` | The selection criteria. Optional. |
| `invalidate_query` | Query for checking the dictionary status. Optional. Read more in the section [Refreshing dictionary data using LIFETIME](/reference/statements/create/dictionary/lifetime). |
| `secure` | Use SSL for connection. |
| `query` | The custom query. Optional. Its columns are matched to the dictionary by name, so name each one after the attribute it fills. See [column order of a custom query](/reference/statements/create/dictionary/sources/overview#custom-query-column-order). |

<Note>
The `table` or `where` fields cannot be used together with the `query` field. And either one of the `table` or `query` fields must be declared.
</Note>

<Note>
In ClickHouse Cloud, when a user other than `default` creates the dictionary, the source must specify both `user` and `password`, and `user` cannot be `default`. Otherwise `CREATE DICTIONARY` fails with a `BAD_ARGUMENTS` error. Use a dedicated user that has `SELECT` on the source table.
</Note>

## Reading from the same server without credentials {#sql-security}

When the source is the server that owns the dictionary (`host` is omitted or is a local address, and `port` is omitted or is the port of the server), the queries of the source are run inside the server, without a network connection.

If `user` or `password` is specified, the server still authenticates this user, and the queries run with the privileges of the user. The `SETTINGS` of the dictionary apply within the constraints of this user: a value that the user is not allowed to set is adjusted to the nearest allowed one, or ignored. The exception is `additional_table_filters`: if the user is not allowed to change this setting, the dictionary fails to load instead of loading the rows that its filters exclude.

If neither is specified, the queries run as the `SQL SECURITY` of the dictionary says, like the queries of a [refreshable materialized view](/reference/statements/create/view#refreshable-materialized-view):

```sql
CREATE DICTIONARY ids_dict (id UInt64, value String)
PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 'ids'))
LAYOUT(HASHED())
LIFETIME(60)
DEFINER = dict_reader SQL SECURITY DEFINER;
```

| Clause | The queries of the source run |
|--------|-------------------------------|
| `DEFINER = user SQL SECURITY DEFINER` | With the privileges, the default roles, and the settings of `user`, as they are at the time of each query. The user needs `SELECT` on the source table. Specifying a user other than yourself requires the `SET DEFINER` privilege for that user. Since version 27.1, a session limited by the `GRANTS` clause of its credential needs it for its own user too. As with a view, the user cannot be dropped while the dictionary exists if the dictionary is in a database whose tables have UUIDs (`Atomic`, `Replicated`); in other databases the definer is not tracked, and the dictionary fails to load after the user is dropped. |
| `DEFINER = CURRENT_USER`, or `SQL SECURITY DEFINER` alone | The same, with the user who creates the dictionary as the definer. |
| `SQL SECURITY NONE` | Without a user, with no privilege checks. Requires the `ALLOW SQL SECURITY NONE` privilege. |

`SQL SECURITY INVOKER` is not supported: the data of a dictionary is loaded once and is shared by all its readers. Use `CREATE OR REPLACE DICTIONARY` to change the clause.

The `SETTINGS` of the dictionary apply on top of the settings of the definer, within the constraints of the definer: a value that the definer is not allowed to set is adjusted to the nearest allowed one, or ignored. The exceptions are `additional_table_filters`, `additional_result_filter`, `url_base` and `s3_base`. If the definer is not allowed to change one of them, the dictionary fails to load. Otherwise it would load rows that its filters exclude, or read a source other than the one its definition names.

If the clause is omitted, the result depends on the [`dictionaries_without_credentials_use_sql_security`](/reference/settings/server-settings/settings/access-control#access_control_improvements) setting in the `access_control_improvements` section of the server configuration:

- Enabled: the clause `DEFINER = CURRENT_USER SQL SECURITY DEFINER` is written to the definition of the dictionary, so the dictionary reads the source with the privileges of the user who created it. A dictionary defined in a configuration file has no creator, and reads the source without a user, like `SQL SECURITY NONE`.
- Disabled (default): the source authenticates as the `default` user with an empty password, so the dictionary can be loaded only if such a user exists. Its `SETTINGS` apply within the constraints of `default`, as for a specified user.

A dictionary that was created without the clause keeps reading as the `default` user after the setting is enabled, until it is created again. `RESTORE` creates a dictionary again: with the setting enabled, the user who runs it becomes the definer of a dictionary that has no clause in the backup. Since version 27.1, a session limited by the `GRANTS` clause of its credential needs `SET DEFINER` on its own user to become the definer this way. When the hosts of `RESTORE ... ON CLUSTER` run as the initiator, it needs it for every dictionary without the clause in the backup whose definition names no `user` or `password`, as each host decides for itself, with the named collections it has after the restore, whether the source is local and needs no credentials. If the dictionary exists already, `RESTORE` accepts it with this clause, but not with another definer or with `SQL SECURITY NONE`, unless `allow_different_table_def` is set.

The exception is `RESTORE ... ON CLUSTER`. Its hosts run the query without that user, unless `ON CLUSTER` queries are executed as their initiator (the `distributed_ddl_use_initial_user_and_roles` server setting; before version 27.1, also `distributed_ddl_entry_format_version` 8 or higher), so they restore such a dictionary as it is in the backup: without the clause, reading as the `default` user.

The clause can be specified only for a ClickHouse source that reads from the same server and has no `user` and `password`, neither in the definition nor in its named collection. Otherwise `CREATE DICTIONARY` fails with a `BAD_ARGUMENTS` error, and the setting does not add the clause: such a source authenticates as before.

A dictionary with the clause never reads its source as anybody else. If its source turns out to be another server (for example, on a replica where the `host` of the definition is not a local address), or the named collection of the source gets `user` or `password` later, the dictionary fails to load.

With `ON CLUSTER`, the initiator checks the clause and resolves the definer before the query is sent to the hosts. As for a view, the definer must exist on every host: a host where it does not exist fails the query with an `UNKNOWN_USER` error. This includes the persistent copy `<user>:definer` of a definer from the `memory` user directory, which is created on the initiator. Since version 27.1, when the hosts run the query as the initiator, a session limited by the `GRANTS` clause of its credential also needs `SET DEFINER` on its own user to create a dictionary without the clause whose definition names no `user` or `password`: a host where the source is local and needs no credentials makes that user the definer.

A server version that does not support the clause cannot parse the definition of a dictionary that has it. Use the clause, and enable the setting, after all the servers of a cluster are upgraded, and create such dictionaries again without the clause before a downgrade.
)DOCS_MD",
        .syntax = "SOURCE(CLICKHOUSE(host 'host' port 9000 user 'user' password 'password' db 'db' table 'table'))",
        .related = {"mysql", "postgresql"}});
}

}
