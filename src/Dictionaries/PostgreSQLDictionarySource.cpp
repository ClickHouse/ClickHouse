#include <Dictionaries/PostgreSQLDictionarySource.h>

#include <Poco/Util/AbstractConfiguration.h>
#include <Core/QualifiedTableName.h>
#include <Core/Settings.h>
#include <Dictionaries/DictionarySourceFactory.h>
#include <Dictionaries/DictionarySourceHelpers.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Dictionaries/registerDictionaries.h>

#if USE_LIBPQXX
#include <Columns/ColumnString.h>
#include <Common/DateLUTImpl.h>
#include <Common/NameResolutionFilter.h>
#include <Common/RemoteHostFilter.h>
#include <Common/quoteString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <DataTypes/DataTypeString.h>
#include <Processors/Sources/PostgreSQLSource.h>
#include <Dictionaries/readInvalidateQuery.h>
#include <Interpreters/Context.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/StoragePostgreSQL.h>
#include <Common/logger_useful.h>
#endif


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 postgresql_connection_attempt_timeout;
    extern const SettingsBool postgresql_connection_pool_auto_close_connection;
    extern const SettingsUInt64 postgresql_connection_pool_retries;
    extern const SettingsUInt64 postgresql_connection_pool_size;
    extern const SettingsUInt64 postgresql_connection_pool_wait_timeout;
    extern const SettingsBool postgresql_decode_bytea;
}

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int BAD_ARGUMENTS;
}

[[clang::no_destroy]] static const ValidateKeysMultiset<ExternalDatabaseEqualKeysSet> dictionary_allowed_keys = {
    "host", "port", "user", "password", "db", "database", "table", "schema", "background_reconnect",
    "update_field", "update_lag", "invalidate_query", "query", "where", "name", "priority",
    "sslmode", "sslrootcert", "sslcert", "sslkey", "sslrootcert_pem", "sslcert_pem", "sslkey_pem"};

#if USE_LIBPQXX
/// The source configuration of a dictionary created with a DDL query comes from the query itself, so
/// it may not name files for the server to open: the server reads them with its own privileges, and a
/// user who cannot read a certificate and key must not be able to authenticate with them. The
/// contents can be passed in `sslrootcert_pem`, `sslcert_pem` and `sslkey_pem` instead.
/// Dictionaries defined in server configuration files are written by an operator and keep using paths.
static void checkNoSSLPaths(const Poco::Util::AbstractConfiguration & config, const std::string & prefix)
{
    static const std::initializer_list<std::pair<std::string_view, std::string_view>> keys
        = {{"sslrootcert", "sslrootcert_pem"}, {"sslcert", "sslcert_pem"}, {"sslkey", "sslkey_pem"}};

    for (const auto & [key, contents_key] : keys)
    {
        if (config.has(prefix + "." + std::string(key)))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`{}` cannot be specified in a dictionary created with a DDL query. "
                "Pass the contents of the file in `{}` instead",
                key, contents_key);
    }
}
#endif

#if USE_LIBPQXX

static const UInt64 max_block_size = 8192;

namespace
{
    ExternalQueryBuilder makeExternalQueryBuilder(const DictionaryStructure & dict_struct, const String & schema, const String & table, const String & query, const String & where)
    {
        QualifiedTableName qualified_name{schema, table};

        if (qualified_name.database.empty() && !qualified_name.table.empty())
            qualified_name = QualifiedTableName::parseFromString(qualified_name.table);

        /// Do not need db because it is already in a connection string.
        return {dict_struct, "", qualified_name.database, qualified_name.table, query, where, IdentifierQuotingStyle::DoubleQuotesPostgreSQL};
    }
}


PostgreSQLDictionarySource::PostgreSQLDictionarySource(
    const DictionaryStructure & dict_struct_,
    const Configuration & configuration_,
    postgres::PoolWithFailoverPtr pool_,
    SharedHeader sample_block_)
    : dict_struct(dict_struct_)
    , configuration(configuration_)
    , pool(std::move(pool_))
    , sample_block(std::move(sample_block_))
    , log(getLogger("PostgreSQLDictionarySource"))
    , query_builder(makeExternalQueryBuilder(dict_struct, configuration.schema, configuration.table, configuration.query, configuration.where))
    , load_all_query(query_builder.composeLoadAllQuery())
{
    if (configuration.check_queries_are_select)
    {
        checkExternalDictionaryQueryConditionPlaceholder(configuration.query, "PostgreSQL");
        checkExternalDictionaryLoadQueryIsSelect(load_all_query, "PostgreSQL");
    }
}


/// copy-constructor is provided in order to support cloneability
PostgreSQLDictionarySource::PostgreSQLDictionarySource(const PostgreSQLDictionarySource & other)
    : dict_struct(other.dict_struct)
    , configuration(other.configuration)
    , pool(other.pool)
    , sample_block(other.sample_block)
    , log(getLogger("PostgreSQLDictionarySource"))
    , query_builder(makeExternalQueryBuilder(dict_struct, configuration.schema, configuration.table, configuration.query, configuration.where))
    , load_all_query(query_builder.composeLoadAllQuery())
    , update_time(other.update_time)
    , invalidate_query_response(other.invalidate_query_response)
{
}


BlockIO PostgreSQLDictionarySource::loadAll()
{
    LOG_TRACE(log, fmt::runtime(load_all_query));
    BlockIO io;
    io.pipeline = loadBase(load_all_query);
    return io;
}


BlockIO PostgreSQLDictionarySource::loadUpdatedAll()
{
    auto load_update_query = getUpdateFieldAndDate();
    if (configuration.check_queries_are_select)
        checkExternalDictionaryQueryIsSelect(load_update_query, "Update query for PostgreSQL dictionary", "Only SELECT query can be used as a dictionary source");
    LOG_TRACE(log, fmt::runtime(load_update_query));
    BlockIO io;
    io.pipeline = loadBase(load_update_query);
    return io;
}

BlockIO PostgreSQLDictionarySource::loadIds(const VectorWithMemoryTracking<UInt64> & ids)
{
    const auto query = query_builder.composeLoadIdsQuery(ids);
    BlockIO io;
    io.pipeline = loadBase(query);
    return io;
}


BlockIO PostgreSQLDictionarySource::loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows)
{
    const auto query = query_builder.composeLoadKeysQuery(key_columns, requested_rows, ExternalQueryBuilder::AND_OR_CHAIN);

    /// The types of the key columns are only known once the source is connected.
    /// The query to describe has no keys, because the bytes of a `bytea` key can make the whole query invalid.
    PostgreSQLByteaOptions bytea_options;
    bytea_options.describe_query = load_all_query;
    bytea_options.rewrite_query = [builder = query_builder, key_columns, requested_rows](const NameSet & bytea_columns) mutable
    {
        builder.bytea_key_columns = bytea_columns;
        return builder.composeLoadKeysQuery(key_columns, requested_rows, ExternalQueryBuilder::AND_OR_CHAIN);
    };

    BlockIO io;
    io.pipeline = loadBase(query, std::move(bytea_options));
    return io;
}


String PostgreSQLDictionarySource::getCustomQueryStructureHint() const
{
    if (configuration.query.empty())
        return {};

    /// The columns of a custom query are taken by position, so name the order that is expected.
    WriteBufferFromOwnString out;
    out << "the columns of a dictionary QUERY are taken by position, so it must return them in this order:";

    for (size_t i = 0; i < sample_block->columns(); ++i)
        out << (i ? ", " : " ") << backQuote(sample_block->getByPosition(i).name);

    if (dict_struct.range_min && dict_struct.range_max)
        out << " (the key column(s) first, then the RANGE MIN and RANGE MAX columns, then the remaining attributes)";

    return out.str();
}


QueryPipeline PostgreSQLDictionarySource::loadBase(const String & query, PostgreSQLByteaOptions bytea_options)
{
    bytea_options.decode = configuration.decode_bytea;
    return QueryPipeline(std::make_shared<PostgreSQLSource<>>(
        pool->get(), query, sample_block, max_block_size, getCustomQueryStructureHint(), std::move(bytea_options)));
}


bool PostgreSQLDictionarySource::isModified() const
{
    if (!configuration.invalidate_query.empty())
    {
        auto response = doInvalidateQuery(configuration.invalidate_query);
        return invalidate_query_response.updateAndCheckModified(response);
    }
    return true;
}


std::string PostgreSQLDictionarySource::doInvalidateQuery(const std::string & request) const
{
    if (configuration.check_queries_are_select)
        checkExternalDictionaryQueryIsSelect(request, "Invalidate query for PostgreSQL dictionary", "Only SELECT query can be used as a dictionary invalidate query");

    Block invalidate_sample_block;
    ColumnPtr column(ColumnString::create());
    invalidate_sample_block.insert(ColumnWithTypeAndName(column, make_intrusive<DataTypeString>(), "Sample Block"));

    QueryPipeline pipeline(std::make_unique<PostgreSQLSource<>>(pool->get(), request, std::make_shared<const Block>(std::move(invalidate_sample_block)), 1));
    return readInvalidateQuery(pipeline);
}


bool PostgreSQLDictionarySource::hasUpdateField() const
{
    return !configuration.update_field.empty();
}


std::string PostgreSQLDictionarySource::getUpdateFieldAndDate()
{
    if (update_time != std::chrono::system_clock::from_time_t(0))
    {
        time_t hr_time = std::chrono::system_clock::to_time_t(update_time) - configuration.update_lag;
        std::string str_time = DateLUT::instance().timeToString(hr_time);
        update_time = std::chrono::system_clock::now();
        return query_builder.composeUpdateQuery(configuration.update_field, str_time);
    }

    update_time = std::chrono::system_clock::now();
    return query_builder.composeLoadAllQuery();
}


bool PostgreSQLDictionarySource::supportsSelectiveLoad() const
{
    return true;
}


DictionarySourcePtr PostgreSQLDictionarySource::clone() const
{
    return std::make_shared<PostgreSQLDictionarySource>(*this);
}


std::string PostgreSQLDictionarySource::toString() const
{
    const auto & where = configuration.where;
    return "PostgreSQL: " + configuration.db + '.' + configuration.table + (where.empty() ? "" : ", where: " + where);
}

static void validateConfigKeys(
    const Poco::Util::AbstractConfiguration & dict_config, const String & config_prefix)
{
    Poco::Util::AbstractConfiguration::Keys config_keys;
    dict_config.keys(config_prefix, config_keys);
    for (const auto & config_key : config_keys)
    {
        if (dictionary_allowed_keys.contains(config_key) || startsWith(config_key, "replica"))
            continue;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected key `{}` in dictionary source configuration", config_key);
    }
}

#endif

void registerDictionarySourcePostgreSQL(DictionarySourceFactory & factory);
void registerDictionarySourcePostgreSQL(DictionarySourceFactory & factory)
{
    auto create_table_source = [=](const String & /*name*/,
                                 const DictionaryStructure & dict_struct,
                                 const Poco::Util::AbstractConfiguration & config,
                                 const std::string & config_prefix,
                                 Block & sample_block,
                                 ContextPtr context,
                                 const std::string & /* default_database */,
                                 bool created_from_ddl) -> DictionarySourcePtr
    {
#if USE_LIBPQXX
        const auto settings_config_prefix = config_prefix + ".postgresql";
        const auto & settings = context->getSettingsRef();

        std::optional<PostgreSQLDictionarySource::Configuration> dictionary_configuration;
        postgres::PoolWithFailover::ReplicasConfigurationByPriority replicas_by_priority;

        bool bg_reconnect = false;

        /// Every key here comes from the `CREATE DICTIONARY` query, including the keys that override a
        /// named collection, so this covers both of the branches below.
        if (created_from_ddl)
            checkNoSSLPaths(config, settings_config_prefix);

        auto named_collection = created_from_ddl ? tryGetNamedCollectionWithOverrides(config, settings_config_prefix, context) : nullptr;
        if (named_collection)
        {
            validateNamedCollection<ValidateKeysMultiset<ExternalDatabaseEqualKeysSet>>(*named_collection, {}, dictionary_allowed_keys);

            StoragePostgreSQL::Configuration common_configuration;
            common_configuration.host = named_collection->getOrDefault<String>("host", "");
            common_configuration.port = static_cast<UInt16>(named_collection->getOrDefault<UInt64>("port", 0));
            common_configuration.username = named_collection->getOrDefault<String>("user", "");
            common_configuration.password = named_collection->getOrDefault<String>("password", "");
            common_configuration.database = named_collection->getAnyOrDefault<String>({"database", "db"}, "");
            common_configuration.schema = named_collection->getOrDefault<String>("schema", "");
            common_configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::TABLE, named_collection->getOrDefault<String>("table", ""));
            common_configuration.ssl = StoragePostgreSQL::getSSLParams(*named_collection);

            dictionary_configuration.emplace(PostgreSQLDictionarySource::Configuration{
                .db = common_configuration.database,
                .schema = common_configuration.schema,
                .table = common_configuration.table_or_query.getTableName(),
                .query = named_collection->getOrDefault<String>("query", ""),
                .where = named_collection->getOrDefault<String>("where", ""),
                .invalidate_query = named_collection->getOrDefault<String>("invalidate_query", ""),
                .update_field = named_collection->getOrDefault<String>("update_field", ""),
                .update_lag = named_collection->getOrDefault<UInt64>("update_lag", 1),
                .check_queries_are_select = shouldCheckExternalDictionaryQueries(context, created_from_ddl),
                .decode_bytea = settings[Setting::postgresql_decode_bytea],
            });

            bg_reconnect = named_collection->getOrDefault<bool>("background_reconnect", false);

            replicas_by_priority[0].emplace_back(common_configuration);
        }
        else
        {
            validateConfigKeys(config, settings_config_prefix);

            StoragePostgreSQL::Configuration common_configuration;
            common_configuration.host = config.getString(settings_config_prefix + ".host", "");
            common_configuration.port = static_cast<UInt16>(config.getUInt(settings_config_prefix + ".port", 0));
            common_configuration.username = config.getString(settings_config_prefix + ".user", "");
            common_configuration.password = config.getString(settings_config_prefix + ".password", "");
            common_configuration.database = config.getString(fmt::format("{}.database", settings_config_prefix), config.getString(fmt::format("{}.db", settings_config_prefix), ""));
            common_configuration.schema = config.getString(fmt::format("{}.schema", settings_config_prefix), "");
            common_configuration.table_or_query = TableNameOrQuery(TableNameOrQuery::Type::TABLE, config.getString(fmt::format("{}.table", settings_config_prefix), ""));
            common_configuration.ssl.ssl_mode = config.getString(fmt::format("{}.sslmode", settings_config_prefix), "");
            common_configuration.ssl.ssl_root_cert = config.getString(fmt::format("{}.sslrootcert", settings_config_prefix), "");
            common_configuration.ssl.ssl_cert = config.getString(fmt::format("{}.sslcert", settings_config_prefix), "");
            common_configuration.ssl.ssl_key = config.getString(fmt::format("{}.sslkey", settings_config_prefix), "");
            common_configuration.ssl.ssl_root_cert_pem = config.getString(fmt::format("{}.sslrootcert_pem", settings_config_prefix), "");
            common_configuration.ssl.ssl_cert_pem = config.getString(fmt::format("{}.sslcert_pem", settings_config_prefix), "");
            common_configuration.ssl.ssl_key_pem = config.getString(fmt::format("{}.sslkey_pem", settings_config_prefix), "");

            dictionary_configuration.emplace(PostgreSQLDictionarySource::Configuration
            {
                .db = common_configuration.database,
                .schema = common_configuration.schema,
                .table = common_configuration.table_or_query.getTableName(),
                .query = config.getString(fmt::format("{}.query", settings_config_prefix), ""),
                .where = config.getString(fmt::format("{}.where", settings_config_prefix), ""),
                .invalidate_query = config.getString(fmt::format("{}.invalidate_query", settings_config_prefix), ""),
                .update_field = config.getString(fmt::format("{}.update_field", settings_config_prefix), ""),
                .update_lag = config.getUInt64(fmt::format("{}.update_lag", settings_config_prefix), 1),
                .check_queries_are_select = shouldCheckExternalDictionaryQueries(context, created_from_ddl),
                .decode_bytea = settings[Setting::postgresql_decode_bytea],
            });

            bg_reconnect = config.getBool(fmt::format("{}.background_reconnect", settings_config_prefix), false);

            if (config.has(settings_config_prefix + ".replica"))
            {
                Poco::Util::AbstractConfiguration::Keys config_keys;
                config.keys(settings_config_prefix, config_keys);

                for (const auto & config_key : config_keys)
                {
                    if (config_key.starts_with("replica"))
                    {
                        String replica_name = settings_config_prefix + "." + config_key;
                        StoragePostgreSQL::Configuration replica_configuration{common_configuration};

                        size_t priority = config.getInt(replica_name + ".priority", 0);
                        replica_configuration.host = config.getString(replica_name + ".host", common_configuration.host);
                        replica_configuration.port = static_cast<UInt16>(config.getUInt(replica_name + ".port", common_configuration.port));
                        replica_configuration.username = config.getString(replica_name + ".user", common_configuration.username);
                        replica_configuration.password = config.getString(replica_name + ".password", common_configuration.password);

                        if (replica_configuration.host.empty() || replica_configuration.port == 0
                            || replica_configuration.username.empty() || replica_configuration.password.empty())
                        {
                            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                            "Named collection of connection parameters is missing some "
                                            "of the parameters and no other dictionary parameters are added");
                        }

                        replicas_by_priority[priority].emplace_back(replica_configuration);
                    }
                }
            }
            else
            {
                replicas_by_priority[0].emplace_back(common_configuration);
            }
        }
        for (const auto & [_, replicas] : replicas_by_priority)
        {
            for (const auto & replica : replicas)
            {
                if (created_from_ddl)
                    context->getRemoteHostFilter().checkHostAndPort(replica.host, toString(replica.port));
                else
                    /// The source is defined by the administrator of the server, as a cluster is: it is not subject to
                    /// `remote_url_allow_hosts`, also when the filter applies to name resolutions. `libpq` resolves
                    /// the host in `getaddrinfo` together with the port.
                    NameResolutionFilter::addInternalEndpoint(replica.host, replica.port);
            }
        }


        auto pool = std::make_shared<postgres::PoolWithFailover>(
            replicas_by_priority,
            settings[Setting::postgresql_connection_pool_size],
            settings[Setting::postgresql_connection_pool_wait_timeout],
            settings[Setting::postgresql_connection_pool_retries],
            settings[Setting::postgresql_connection_pool_auto_close_connection],
            settings[Setting::postgresql_connection_attempt_timeout],
            bg_reconnect);


        return std::make_unique<PostgreSQLDictionarySource>(dict_struct, dictionary_configuration.value(), pool, std::make_shared<const Block>(sample_block));
#else
        UNUSED(dict_struct, config, config_prefix, sample_block, context, created_from_ddl);
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Dictionary source of type `postgresql` is disabled because ClickHouse was built without postgresql support.");
#endif
    };

    factory.registerSource("postgresql", create_table_source, SecretArgumentsSpec{.secret_keys = {"password", "sslrootcert_pem", "sslcert_pem", "sslkey_pem"}, .destination_keys = {"host", "port"}, .data_keys = {"db", "database", "schema", "table", "query", "where"}}, Documentation{
        .description = R"DOCS_MD(
# PostgreSQL dictionary source

Example of settings:

<Tabs>
<Tab title="DDL">

```sql
SOURCE(POSTGRESQL(
    port 5432
    host 'postgresql-hostname'
    user 'postgres_user'
    password 'postgres_password'
    db 'db_name'
    table 'table_name'
    replica(host 'example01-1' port 5432 priority 1)
    replica(host 'example01-2' port 5432 priority 2)
    where 'id=10'
    invalidate_query 'SQL_QUERY'
    query 'SELECT id, value_1, value_2 FROM db_name.table_name'
))
```

</Tab>
<Tab title="Configuration file">

```xml
<source>
  <postgresql>
      <host>postgresql-hostname</host>
      <port>5432</port>
      <user>clickhouse</user>
      <password>qwerty</password>
      <db>db_name</db>
      <table>table_name</table>
      <where>id=10</where>
      <invalidate_query>SQL_QUERY</invalidate_query>
      <query>SELECT id, value_1, value_2 FROM db_name.table_name</query>
  </postgresql>
</source>
```

</Tab>
</Tabs>
<br/>

Setting fields:

| Setting | Description |
|---------|-------------|
| `host` | The host on the PostgreSQL server. You can specify it for all replicas, or for each one individually (inside `<replica>`). |
| `port` | The port on the PostgreSQL server. You can specify it for all replicas, or for each one individually (inside `<replica>`). |
| `user` | Name of the PostgreSQL user. You can specify it for all replicas, or for each one individually (inside `<replica>`). |
| `password` | Password of the PostgreSQL user. You can specify it for all replicas, or for each one individually (inside `<replica>`). |
| `replica` | Section of replica configurations. There can be multiple sections. |
| `replica/host` | The PostgreSQL host. |
| `replica/port` | The PostgreSQL port. |
| `replica/priority` | The replica priority. When attempting to connect, ClickHouse traverses the replicas in order of priority. The lower the number, the higher the priority. |
| `db` | Name of the database. |
| `table` | Name of the table. |
| `where` | The selection criteria. The syntax for conditions is the same as for `WHERE` clause in PostgreSQL. For example, `id > 10 AND id < 20`. Optional. |
| `invalidate_query` | Query for checking the dictionary status. Optional. Read more in the section [Refreshing dictionary data using LIFETIME](/reference/statements/create/dictionary/lifetime). |
| `background_reconnect` | Reconnect to replica in background if connection fails. Optional. |
| `query` | The custom query. Optional. Its columns are taken by position, so it must return them in the [order the dictionary expects](/reference/statements/create/dictionary/sources/overview#custom-query-column-order). |
| `sslmode` | TLS/SSL mode passed to `libpq`: `disable`, `allow`, `prefer`, `require`, `verify-ca` or `verify-full`. When unset, the `libpq` default of `prefer` applies. Optional. |
| `sslrootcert_pem` | Contents of the CA certificate that the PostgreSQL server certificate is verified against. Optional. |
| `sslcert_pem` | Contents of the client certificate, for certificate-based authentication. Optional. |
| `sslkey_pem` | Contents of the private key belonging to `sslcert_pem`. Optional. |
| `sslrootcert`, `sslcert`, `sslkey` | The same credentials as paths to files on the server. Only allowed for a dictionary defined in a server configuration file, or through a named collection defined there, see below. Optional. Unless both a client certificate and a client key are configured, ClickHouse sends `sslcertmode=disable`, so `libpq` does not use the service account's ambient default certificate or key (`~/.postgresql/postgresql.{crt,key}`). |

<Note>
The `table` or `where` fields cannot be used together with the `query` field. And either one of the `table` or `query` fields must be declared.
</Note>

<Note>
`sslrootcert`, `sslcert` and `sslkey` name files that the server opens with its own privileges, so they are only accepted for a dictionary defined in a server configuration file, or through a named collection defined there. A dictionary created with a `CREATE DICTIONARY` query must pass the contents instead, in `sslrootcert_pem`, `sslcert_pem` and `sslkey_pem`. Those values are masked in logs and in `SHOW` queries, the same way passwords are.
</Note>
)DOCS_MD"
#if !USE_LIBPQXX
            "\n\nCurrently unavailable, because this ClickHouse build does not include PostgreSQL support."
#endif
        ,
        .syntax = "SOURCE(POSTGRESQL(host 'host' port 5432 user 'user' password '' db 'db' table 'table'))",
        .related = {"mysql", "clickhouse"}});
}

}
