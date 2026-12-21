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
#include <Common/DNSResolver.h>
#include <Common/isLocalAddress.h>
#include <Common/logger_useful.h>
#include <QueryPipeline/BlockIO.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionaryStructure.h>
#include <Dictionaries/ExternalQueryBuilder.h>
#include <Dictionaries/readInvalidateQuery.h>
#include <Dictionaries/DictionaryFactory.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Access/AccessControl.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SETTING_CONSTRAINT_VIOLATION;
}

namespace
{
    constexpr size_t MAX_CONNECTIONS = 16;

    inline UInt16 getPortFromContext(ContextPtr context, bool secure)
    {
        return secure ? context->getTCPPortSecure().value_or(0) : context->getTCPPort();
    }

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
    String query = query_builder->composeLoadKeysQuery(key_columns, requested_rows, ExternalQueryBuilder::IN_WITH_TUPLES);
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

ContextMutablePtr ClickHouseDictionarySource::createQueryContext() const
{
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

        if (!CurrentThread::getGroup())
            io.query_scope = QueryScope::create(context_copy);

        io = executeQuery(query, context_copy, QueryFlags{ .internal = true }).second;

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

    /// The structure of the result is not known in advance, so the executor gets an empty header
    /// and is read directly, not through a `RemoteSource`.
    RemoteQueryExecutor executor(pool, request, std::make_shared<const Block>(Block{}), context_copy);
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

            const auto secure = named_collection->getOrDefault("secure", false);
            const auto default_port = getPortFromContext(global_context, secure);
            const auto host = named_collection->getAnyOrDefault<String>({"host", "hostname"}, "localhost");
            const auto port = static_cast<UInt16>(named_collection->getOrDefault<UInt64>("port", default_port));

            configuration.emplace(Configuration{
                .host = host,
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
                .port = port,
                .is_local = isLocalAddress(DNSResolver::instance().resolveAddress(host, port), default_port),
                .secure = secure,
            });
        }
        else
        {
            const auto secure = config.getBool(settings_config_prefix + ".secure", false);
            const auto default_port = getPortFromContext(global_context, secure);
            const auto host = config.getString(settings_config_prefix + ".host", "localhost");
            const auto port = static_cast<UInt16>(config.getUInt(settings_config_prefix + ".port", default_port));

            configuration.emplace(Configuration{
                .host = host,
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
                .port = port,
                .is_local = isLocalAddress(DNSResolver::instance().resolveAddress(host, port), default_port),
                .secure = secure,
            });
        }

        ContextMutablePtr context;
        if (configuration->is_local)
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
        if (configuration->is_local)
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
| `host` | The ClickHouse host. If it is a local host, the query is processed without any network activity. To improve fault tolerance, you can create a [Distributed](/reference/engines/table-engines/special/distributed) table and enter it in subsequent configurations. |
| `port` | The port on the ClickHouse server. |
| `user` | Name of the ClickHouse user. |
| `password` | Password of the ClickHouse user. |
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
)DOCS_MD",
        .syntax = "SOURCE(CLICKHOUSE(host 'host' port 9000 user 'user' password 'password' db 'db' table 'table'))",
        .related = {"mysql", "postgresql"}});
}

}
