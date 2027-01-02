#include "config.h"

#include <Dictionaries/DictionarySourceFactory.h>
#include <Common/Exception.h>
#include <Common/maskURIPassword.h>

#if USE_MONGODB
#include <Dictionaries/MongoDBDictionarySource.h>
#include <Dictionaries/DictionaryStructure.h>

#include <Columns/IColumn.h>
#include <Common/logger_useful.h>
#include <Interpreters/Context.h>
#include <Processors/Sources/MongoDBSource.h>
#include <Storages/NamedCollectionsHelpers.h>

#include <Poco/URI.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    #if USE_MONGODB
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    #else
    extern const int SUPPORT_IS_DISABLED;
    #endif
}

/// A connection string or option list given as an SQL string literal in a dictionary `SOURCE`, keeping its quotes.
static bool maskQuotedMongoDBConnectionString(String & literal)
{
    String value = literal.substr(1, literal.size() - 2);
    if (!maskMongoDBConnectionString(value))
        return false;
    literal = "'" + value + "'";
    return true;
}

void registerDictionarySourceMongoDB(DictionarySourceFactory & factory);
void registerDictionarySourceMongoDB(DictionarySourceFactory & factory)
{
    #if USE_MONGODB
    auto create_dictionary_source = [](const String & /*name*/,
        const DictionaryStructure & dict_struct,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & root_config_prefix,
        Block & sample_block,
        ContextPtr context,
        const std::string & /* default_database */,
        bool created_from_ddl)
    {
        const auto config_prefix = root_config_prefix + ".mongodb";
        auto configuration = std::make_shared<MongoDBConfiguration>();
        if (auto named_collection = tryGetNamedCollectionWithOverrides(config, config_prefix, context))
        {
            if (named_collection->has("uri"))
            {
                if (named_collection->has("options"))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'options' key should not be set when using 'uri', as connection options are already part of the URI");
                validateNamedCollection(*named_collection, {"uri", "collection"}, {});
                configuration->uri = std::make_shared<MongoDB::URI>(named_collection->get<String>("uri"));
            }
            else
            {
                validateNamedCollection(*named_collection, {"host", "db", "collection"}, {"port", "user", "password", "options"});
                String user = named_collection->get<String>("user");
                String auth_string;
                String escaped_user;
                String escaped_password;
                Poco::URI::encode(user, "!?#/'\",;:$&()[]*+=@", escaped_user);
                Poco::URI::encode(named_collection->get<String>("password"), "!?#/'\",;:$&()[]*+=@", escaped_password);
                if (!user.empty())
                    auth_string = fmt::format("{}:{}@", escaped_user, escaped_password);
                configuration->uri = std::make_shared<MongoDB::URI>(fmt::format("mongodb://{}{}:{}/{}?{}",
                                                                                 auth_string,
                                                                                 named_collection->get<String>("host"),
                                                                                 named_collection->getOrDefault<UInt64>("port", 27017),
                                                                                 named_collection->get<String>("db"),
                                                                                 named_collection->getOrDefault<String>("options", "")));
            }
            configuration->collection = named_collection->get<String>("collection");
        }
        else
        {
            configuration->collection = config.getString(config_prefix + ".collection");
            auto uri_str = config.getString(config_prefix + ".uri", "");
            if (!uri_str.empty())
                configuration->uri = std::make_shared<MongoDB::URI>(uri_str);
            else
            {
                String user = config.getString(config_prefix + ".user", "");
                String auth_string;
                String escaped_password;
                Poco::URI::encode(config.getString(config_prefix + ".password", ""), "!?#/'\",;:$&()[]*+=@", escaped_password);
                if (!user.empty())
                    auth_string = fmt::format("{}:{}@", user, escaped_password);
                configuration->uri = std::make_shared<MongoDB::URI>(fmt::format("mongodb://{}{}:{}/{}?{}",
                                                                                 auth_string,
                                                                                 config.getString(config_prefix + ".host"),
                                                                                 config.getString(config_prefix + ".port", "27017"),
                                                                                 config.getString(config_prefix + ".db"),
                                                                                 config.getString(config_prefix + ".options", "")));
            }
        }

        configuration->checkHosts(context);
        configuration->checkCollection();

        /// A DDL dictionary is loaded by the server with the global context, so no session setting can permit server credentials here.
        if (created_from_ddl && context->getApplicationType() != Context::ApplicationType::LOCAL)
            configuration->checkServerCredentialsForDictionary();

        /// The remote host filter lives as long as the server, so the source can keep a pointer to it.
        return std::make_unique<MongoDBDictionarySource>(
            dict_struct, std::move(configuration), std::make_shared<const Block>(sample_block), &context->getRemoteHostFilter());
    };
    #else
    auto create_dictionary_source = [](const String & /*name*/,
        const DictionaryStructure & /* dict_struct */,
        const Poco::Util::AbstractConfiguration & /* config */,
        const std::string & /* root_config_prefix */,
        Block & /* sample_block */,
        ContextPtr /* context */,
        const std::string & /* default_database */,
        bool /* created_from_ddl */) -> DictionarySourcePtr
    {
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "Dictionary source of type `mongodb` is disabled because ClickHouse was built without mongodb support.");
    };
    #endif

    factory.registerSource("mongodb", create_dictionary_source,
        SecretArgumentsSpec{
            .secret_keys = {"password"},
            .partial = {{"uri", maskQuotedMongoDBConnectionString}, {"options", maskQuotedMongoDBConnectionString}},
            .destination_keys = {"uri", "host", "port"}},
        Documentation{
        .description = R"DOCS_MD(
# MongoDB dictionary source

Example of settings:

<Tabs>
<Tab title="DDL">

```sql
SOURCE(MONGODB(
    host 'localhost'
    port 27017
    user ''
    password ''
    db 'test'
    collection 'dictionary_source'
    options 'ssl=true'
))
```

Or using a URI:

```sql
SOURCE(MONGODB(
    uri 'mongodb://localhost:27017/clickhouse'
    collection 'dictionary_source'
))
```

</Tab>
<Tab title="Configuration file">

```xml
<source>
    <mongodb>
        <host>localhost</host>
        <port>27017</port>
        <user></user>
        <password></password>
        <db>test</db>
        <collection>dictionary_source</collection>
        <options>ssl=true</options>
    </mongodb>
</source>
```

Or using a URI:

```xml
<source>
    <mongodb>
        <uri>mongodb://localhost:27017/test?ssl=true</uri>
        <collection>dictionary_source</collection>
    </mongodb>
</source>
```

</Tab>
</Tabs>
<br/>

Setting fields:

| Setting | Description |
|---------|-------------|
| `host` | The MongoDB host. |
| `port` | The port on the MongoDB server. |
| `user` | Name of the MongoDB user. |
| `password` | Password of the MongoDB user. |
| `db` | Name of the database. |
| `collection` | Name of the collection. |
| `options` | MongoDB connection string options. Optional. |
| `uri` | URI for establishing the connection (alternative to individual host/port/db fields). |

[More information about the engine](/reference/engines/table-engines/integrations/mongodb)
)DOCS_MD"
#if !USE_MONGODB
            "\n\nCurrently unavailable, because this ClickHouse build does not include MongoDB support."
#endif
        ,
        .syntax = "SOURCE(MONGODB(host 'host' port 27017 user '' password '' db 'db' collection 'collection'))",
        .related = {}});
}

#if USE_MONGODB
static const UInt64 max_block_size = 8192;


MongoDBDictionarySource::MongoDBDictionarySource(
    const DictionaryStructure & dict_struct_,
    std::shared_ptr<MongoDBConfiguration> configuration_,
    SharedHeader sample_block_,
    const RemoteHostFilter * remote_host_filter_)
    : dict_struct{dict_struct_}
    , configuration{configuration_}
    , sample_block{std::move(sample_block_)}
    , remote_host_filter{remote_host_filter_}
{
}

MongoDBDictionarySource::MongoDBDictionarySource(const MongoDBDictionarySource & other)
    : MongoDBDictionarySource{other.dict_struct, other.configuration, other.sample_block, other.remote_host_filter}
{
}

MongoDBDictionarySource::~MongoDBDictionarySource() = default;

BlockIO MongoDBDictionarySource::load(BSON::Document query)
{
    BlockIO io;
    io.pipeline = QueryPipeline(std::make_shared<MongoDBSource>(
        configuration->uri, configuration->collection, std::move(query), MongoDB::FindOptions(), sample_block, max_block_size, remote_host_filter));
    return io;
}

BlockIO MongoDBDictionarySource::loadAll()
{
    return load({});
}

BlockIO MongoDBDictionarySource::loadIds(const VectorWithMemoryTracking<UInt64> & ids)
{
    if (!dict_struct.id)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "'id' is required for selective loading");

    BSON::ArrayBuilder ids_array;
    for (const auto & id : ids)
        ids_array.addInt64(static_cast<Int64>(id));

    /// `{id: {$in: [...]}}`
    return load(BSON::DocumentBuilder()
        .addDocument(dict_struct.id->name, BSON::DocumentBuilder().addArray("$in", ids_array.build()).build())
        .build());
}


BlockIO MongoDBDictionarySource::loadKeys(const Columns & key_columns, const VectorWithMemoryTracking<size_t> & requested_rows)
{
    if (!dict_struct.key)
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "'key' is required for selective loading");

    if (key_columns.size() != dict_struct.key->size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The size of key_columns does not equal to the size of dictionary key");

    /// `{$or: [{$and: [{key1: value1}, {key2: value2}]}, ...]}`
    BSON::ArrayBuilder keys;
    for (const auto & row : requested_rows)
    {
        BSON::ArrayBuilder key;
        for (size_t i = 0; i < key_columns.size(); i++)
        {
            const auto & dict_key = dict_struct.key->at(i);
            WhichDataType type(dict_key.type);

            BSON::DocumentBuilder key_part;
            if (isBool(dict_key.type))
                key_part.addBool(dict_key.name, key_columns[i]->getBool(row));
            else if (type.isUInt())
                key_part.addInt64(dict_key.name, static_cast<Int64>(key_columns[i]->getUInt(row)));
            else if (type.isFloat64())
                key_part.addDouble(dict_key.name, key_columns[i]->getFloat64(row));
            else if (type.isInt())
                key_part.addInt64(dict_key.name, key_columns[i]->getInt(row));
            else if (type.isString())
                key_part.addString(dict_key.name, key_columns[i]->getDataAt(row));
            else
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "MongoDB dictionary does not support key '{}' of type '{}' for selective loading",
                    dict_key.name,
                    dict_key.type->getName());
            key.addDocument(key_part.build());
        }
        keys.addDocument(BSON::DocumentBuilder().addArray("$and", key.build()).build());
    }

    return load(BSON::DocumentBuilder().addArray("$or", keys.build()).build());
}

std::string MongoDBDictionarySource::toString() const
{
    /// Shown in `system.dictionaries` and in the logs.
    String uri = configuration->uri->connection_string;
    maskMongoDBConnectionString(uri);
    return fmt::format("MongoDB: {}", uri);
}
#endif

}
